from functools import partialmethod
import json
from types import SimpleNamespace
from typing import Any, cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from fastapi import BackgroundTasks, FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlalchemy.dialects import mysql
from sqlmodel import Session
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.config import settings
    from app.database import FavouriteBeatmapset, Room, Team, TeamMember, User, UserModel, UserStatistics
    from app.database.room import RoomModel
    from app.database.statistics import get_rank
    from app.models.error import RequestError
    from app.models.score import GameMode, SoloScoreSubmissionInfo
    from app.models.user import BeatmapsetType
    from app.router.private.team import get_team
    from app.router.v1 import user as v1_user
    from app.router.v2 import user as v2_user
    from app.router.v2.tags import check_user_can_vote
    from app.router.v2.user import get_user_beatmapsets
    from app.service.user_cache_service import UserCacheService

    with (
        patch.object(settings, "secret_key", "test-only"),
        patch.object(settings, "osu_web_client_secret", "test-only"),
        patch("app.version.version_check"),
        patch("app.log.add_file_logger"),
    ):
        from main import validation_exception_handler


class TestUserRuntime(IsolatedAsyncioTestCase):
    async def test_validation_errors_are_json_even_for_invalid_rulesets_and_mods(self):
        app = FastAPI()
        app.add_exception_handler(RequestValidationError, cast(Any, validation_exception_handler))

        @app.post("/submit")
        async def submit(info: SoloScoreSubmissionInfo):
            return info

        payload = {
            "rank": "A",
            "total_score": 1,
            "total_score_without_mods": 1,
            "accuracy": 1.0,
            "mods": [{"acronym": "HD"}],
        }
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            for fields, expected_field in (
                ({}, "ruleset_id"),
                ({"ruleset_id": "bad"}, "ruleset_id"),
                ({"ruleset_id": 99}, "mods"),
                ({"ruleset_id": 0}, "mods"),
            ):
                with (
                    self.subTest(fields=fields),
                    patch.object(settings, "disable_submission_mods", ["HD"] if fields.get("ruleset_id") == 0 else []),
                ):
                    resp = await client.post("/submit", json=payload | fields)
                    assert resp.status_code == 422
                    error = resp.json()
                    assert error["msg_key"] == "fields_invalid"
                    assert error["args"] == expected_field
                    assert expected_field in error["error"]

    async def test_preload_recovers_from_a_failed_flush(self):
        session = AsyncMock(spec=AsyncSession)
        session.get.side_effect = [User(id=10), User(id=20)]
        session.commit.side_effect = [RuntimeError("failed flush"), None]
        redis = AsyncMock()
        service = UserCacheService(redis)
        with patch.object(service, "_build_user_profile", side_effect=[{"id": 10}, {"id": 20}]):
            await service.preload_user_cache(session, [10, 20, 20])
        session.rollback.assert_awaited_once()
        assert session.commit.await_count == 2
        redis.setex.assert_awaited_once()
        assert redis.setex.await_args.args[0] == "user:20"

    async def test_profile_keeps_team_fields_after_commit(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        Team.metadata.tables["teams"].create(engine)
        with Session(engine) as db:
            team = Team(id=1, name="Full", short_name="F", leader_id=10)
            db.add(team)
            db.flush()
            session = AsyncMock(spec=AsyncSession)
            session.get.return_value = User(id=10)
            session.commit.side_effect = db.commit
            redis = AsyncMock()
            service = UserCacheService(redis)
            with patch.object(UserModel, "transform", return_value={"id": 10, "team": team}):
                await service.preload_user_cache(session, [10])
            assert json.loads(redis.setex.await_args.args[2])["team"]["name"] == "Full"

    async def test_missing_rank_history_uses_mysql_upsert(self):
        session = AsyncMock(spec=AsyncSession)
        session.get_bind.return_value.dialect = mysql.dialect()
        session.exec.side_effect = [Mock(first=lambda: 2), Mock(first=lambda: None), None]
        assert await get_rank(session, UserStatistics(user_id=10, mode=GameMode.OSU)) == 2
        statement = session.exec.await_args.args[0]
        assert "ON DUPLICATE KEY UPDATE" in str(statement.compile(dialect=mysql.dialect()))
        session.add.assert_not_called()

    async def test_room_score_is_scoped_to_the_viewer(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with Session(engine) as db:
            db.connection().exec_driver_sql("CREATE TABLE item_attempts_count (room_id INTEGER, user_id INTEGER)")
            db.connection().exec_driver_sql("INSERT INTO item_attempts_count VALUES (1, 10), (1, 20), (2, 30)")
            session = AsyncMock(spec=AsyncSession)
            session.exec.side_effect = lambda query: db.exec(query.with_only_columns(query.selected_columns.user_id))
            room = Room(id=1)
            assert await RoomModel.current_user_score(session, room) is None
            session.exec.assert_not_awaited()
            with patch("app.database.room.ItemAttemptsCountModel.transform", side_effect=lambda uid, **_kw: uid):
                for uid, expected in ((10, 10), (20, 20), (30, None)):
                    assert await RoomModel.current_user_score(session, room, user_id=uid) == expected

    async def test_team_detail_counts_members_without_lazy_loading(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with Session(engine) as db:
            db.connection().exec_driver_sql("CREATE TABLE team_members (team_id INTEGER, user_id INTEGER)")
            db.connection().exec_driver_sql("INSERT INTO team_members VALUES (1, 10), (1, 20)")
            session = AsyncMock(spec=AsyncSession)
            session.get.side_effect = [
                Team(id=1, name="Full", short_name="F", leader_id=10),
                Team(id=2, name="Empty", short_name="E", leader_id=10),
                None,
            ]

            def execute(query):
                if query.column_descriptions[0]["expr"] is TeamMember:
                    return SimpleNamespace(all=lambda: [])
                return db.exec(query)

            session.exec.side_effect = execute
            with patch("app.database.team.TeamStatistics.compute_statistics") as stats:
                stats.return_value.rank = 1
                stats.return_value.performance = 1.0
                stats.return_value.play_count = stats.return_value.ranked_score = 1
                for team_id, count in ((1, 2), (2, 0)):
                    response = await get_team(session, team_id)
                    assert response["team"].member_count == count
                with self.assertRaises(RequestError) as error:  # noqa: PT027
                    await get_team(session, 3)
                assert error.exception.status_code == 404

    async def test_tag_vote_needs_a_qualifying_score(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with Session(engine) as db:
            db.connection().exec_driver_sql("CREATE TABLE beatmaps (id INTEGER, mode TEXT)")
            db.connection().exec_driver_sql(
                "CREATE TABLE scores (user_id INTEGER, beatmap_id INTEGER, gamemode TEXT, rank TEXT)"
            )
            db.connection().exec_driver_sql("INSERT INTO beatmaps VALUES (1, 'OSU')")
            session = AsyncMock(spec=AsyncSession)
            session.exec.side_effect = db.exec
            user = User(id=10)
            for mode, rank, allowed in (
                ("OSU", "F", False),
                ("OSU", "D", False),
                ("TAIKO", "A", False),
                ("OSU", "A", True),
            ):
                db.connection().exec_driver_sql("INSERT INTO scores VALUES (10, 1, ?, ?)", (mode, rank))
                assert await check_user_can_vote(user, 1, session) is allowed

    async def test_restricted_profiles_check_visibility_before_cache_lookup(self):
        session = AsyncMock(spec=AsyncSession)
        owner = User(id=10)
        session.exec.return_value = Mock(first=lambda: owner, all=lambda: [20])
        session.get.return_value = owner
        cache = AsyncMock()
        cache.get_user_from_cache.return_value = {"id": 10}
        cache.get_users_from_cache.return_value = {10: {"id": 10}, 20: {"id": 20}}
        tasks = BackgroundTasks()
        with (
            patch.object(User, "is_restricted", return_value=True),
            patch.object(v2_user, "get_user_cache_service", return_value=cache),
            patch.object(v2_user, "get_redis"),
        ):
            for viewer in (None, User(id=20)):
                with self.assertRaises(RequestError) as error:  # noqa: PT027
                    await v2_user.get_user_info(tasks, session, Mock(), "10", viewer)
                assert error.exception.status_code == 404
                with self.assertRaises(RequestError) as error:  # noqa: PT027
                    await v2_user.get_user_info_ruleset(session, tasks, "10", GameMode.OSU, viewer)
                assert error.exception.status_code == 404
                with self.assertRaises(RequestError) as error:  # noqa: PT027
                    await v2_user.get_user_scores(session, 20270102, tasks, 10, "recent", viewer)
                assert error.exception.status_code == 404
            cache.get_user_from_cache.assert_not_awaited()
            cache.get_user_scores_from_cache.assert_not_awaited()
            assert await v2_user.get_user_info(tasks, session, Mock(), "10", owner) == {"id": 10}
            assert await v2_user.get_users(session, Mock(), tasks, [10, 20]) == {"users": [{"id": 20}]}
            cache.get_users_from_cache.assert_awaited_once_with([20])

        session.exec.return_value = Mock(first=lambda: None)
        with patch.object(v1_user, "get_user_cache_service", return_value=cache), patch.object(v1_user, "get_redis"):
            assert await v1_user.get_user(session, tasks, "10") == []
            cache.get_v1_user_from_cache.assert_not_awaited()

    async def test_restricted_favourites_check_visibility_before_cache_lookup(self):
        session = AsyncMock(spec=AsyncSession)
        session.get.return_value = User(id=10)
        session.exec.return_value = Mock(all=lambda: [1])
        cache = AsyncMock()
        cache.get_user_beatmapsets_from_cache.return_value = [{"id": 1}]
        args = (session, BackgroundTasks(), cache, 10, BeatmapsetType.FAVOURITE)
        with patch.object(User, "is_restricted", return_value=True):
            for viewer in (User(id=20), None):
                with self.assertRaises(RequestError) as error:  # noqa: PT027
                    await get_user_beatmapsets(*args, viewer)
                assert error.exception.status_code == 404
            cache.get_user_beatmapsets_from_cache.assert_not_awaited()
            assert await get_user_beatmapsets(*args, User(id=10)) == [{"id": 1, "has_favourited": True}]

    async def test_favourites_include_first_page_and_break_date_ties(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with Session(engine) as db:
            db.connection().exec_driver_sql(
                "CREATE TABLE favourite_beatmapset (user_id INTEGER, beatmapset_id INTEGER, date TEXT)"
            )
            db.connection().exec_driver_sql(
                "INSERT INTO favourite_beatmapset VALUES (10, 1, '2026-01-01'), (10, 2, '2026-01-01')"
            )
            db.connection().exec_driver_sql(
                "CREATE TABLE beatmap_playcounts (user_id INTEGER, beatmap_id INTEGER, playcount INTEGER)"
            )
            db.connection().exec_driver_sql(
                "CREATE TABLE beatmap_tags (user_id INTEGER, beatmap_id INTEGER, tag_id INTEGER)"
            )
            db.connection().exec_driver_sql("INSERT INTO beatmap_playcounts VALUES (20, 2, 7)")
            db.connection().exec_driver_sql("INSERT INTO beatmap_tags VALUES (20, 2, 3)")
            session = AsyncMock(spec=AsyncSession)
            session.get.return_value = User(id=10)

            def execute(query):
                if query.column_descriptions[0]["expr"] is not FavouriteBeatmapset:
                    return db.exec(query)
                ids = db.exec(query.with_only_columns(query.selected_columns.beatmapset_id)).all()
                return SimpleNamespace(all=lambda: [SimpleNamespace(beatmapset=bid) for bid in ids])

            session.exec.side_effect = execute
            cache = AsyncMock()
            cache.get_user_beatmapsets_from_cache.return_value = None

            def transform(value, **kwargs):
                assert "has_favourited" not in kwargs["includes"]
                assert kwargs.get("user") is None
                return {"id": value, "beatmaps": [{"id": value}]}

            with (
                patch.object(User, "is_restricted", return_value=False),
                patch("app.router.v2.user.BeatmapsetModel.transform", side_effect=transform),
            ):
                for offset, expected in enumerate(([2], [1], [])):
                    result = await get_user_beatmapsets(
                        session,
                        BackgroundTasks(),
                        cache,
                        10,
                        BeatmapsetType.FAVOURITE,
                        session.get.return_value,
                        1,
                        offset,
                    )
                    assert [entry["id"] for entry in result] == expected
                    assert all(entry["has_favourited"] for entry in result)

                tasks = BackgroundTasks()
                args = (session, tasks, cache, 10, BeatmapsetType.FAVOURITE)
                result = await get_user_beatmapsets(*args, User(id=20))
                assert not result[0]["has_favourited"]
                assert result[0]["beatmaps"][0]["current_user_playcount"] == 7
                assert result[0]["beatmaps"][0]["current_user_tag_ids"] == [3]
                await tasks()
                cached = cache.cache_user_beatmapsets.await_args.args[2]
                assert "has_favourited" not in cached[0]
                assert "current_user_playcount" not in cached[0]["beatmaps"][0]
                cache.get_user_beatmapsets_from_cache.return_value = cached
                owner = await get_user_beatmapsets(*args, User(id=10))
                assert owner[0]["has_favourited"]
                assert owner[0]["beatmaps"][0]["current_user_playcount"] == 0
                cache.get_user_beatmapsets_from_cache.return_value = owner
                anonymous = await get_user_beatmapsets(*args, None)
                assert not anonymous[0]["has_favourited"]
                assert anonymous[0]["beatmaps"][0]["current_user_playcount"] == 0
                assert anonymous[0]["beatmaps"][0]["current_user_tag_ids"] == []
