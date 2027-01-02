import asyncio
from datetime import UTC, datetime
from functools import partialmethod
import sqlite3
from typing import cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import unquote

from fastapi import BackgroundTasks
from httpx import HTTPStatusError, Response
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import Session, SQLModel, col

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database import (
        Beatmap,
        BeatmapDict,
        BeatmapModel,
        Beatmapset,
        BeatmapsetDict,
        FavouriteBeatmapset,
        Score,
        SearchBeatmapsetsResp,
        User,
    )
    from app.database.score import get_top_scores_page
    from app.fetcher._base import TokenAuthError
    from app.models.beatmap import BeatmapRankStatus, SearchQueryModel
    from app.models.error import ErrorType, RequestError
    from app.models.score import GameMode
    from app.router.v1.beatmap import get_beatmaps
    from app.router.v1.replay import download_replay
    from app.router.v2.beatmap import batch_get_beatmaps, get_beatmap, lookup_beatmap
    from app.router.v2.beatmapset import get_beatmapset, lookup_beatmapset, search_beatmapset
    from app.router.v2.score import create_solo_score, download_score_replay
    from app.service import beatmapset_update_service as updates


class TestScoreBeatmapRuntime(IsolatedAsyncioTestCase):
    async def test_cached_beatmapset_fields_belong_to_the_current_viewer(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with Session(engine) as session:
            conn = session.connection()
            conn.exec_driver_sql("CREATE TABLE favourite_beatmapset (user_id INTEGER, beatmapset_id INTEGER)")
            conn.exec_driver_sql(
                "CREATE TABLE beatmap_playcounts (user_id INTEGER, beatmap_id INTEGER, playcount INTEGER)"
            )
            conn.exec_driver_sql("CREATE TABLE beatmap_tags (user_id INTEGER, beatmap_id INTEGER, tag_id INTEGER)")
            conn.exec_driver_sql("INSERT INTO favourite_beatmapset VALUES (10, 1)")
            conn.exec_driver_sql("INSERT INTO beatmap_playcounts VALUES (10, 5, 2)")
            conn.exec_driver_sql("INSERT INTO beatmap_tags VALUES (10, 5, 3)")
            db = AsyncMock()
            db.exec.side_effect = session.exec
            cache = AsyncMock()
            for endpoint in (get_beatmapset, lookup_beatmapset):
                for viewer in (User(id=10), User(id=20), None):
                    cached = {
                        "id": 1,
                        "has_favourited": True,
                        "beatmaps": [{"id": 5, "current_user_playcount": 2, "current_user_tag_ids": [3]}],
                    }
                    cache.get_beatmap_lookup_from_cache.return_value = cached
                    cache.get_beatmapset_from_cache.return_value = cached
                    is_owner = viewer is not None and viewer.id == 10
                    result = await endpoint(db, Mock(), 1, viewer, AsyncMock(), cache)
                    assert result["has_favourited"] is is_owner
                    assert result["beatmaps"][0]["current_user_playcount"] == (2 if is_owner else 0)
                    assert result["beatmaps"][0]["current_user_tag_ids"] == ([3] if is_owner else [])

    async def test_nested_beatmapset_favourite_belongs_to_the_viewer(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        names = (
            "lazer_users",
            "beatmapsets",
            "beatmaps",
            "failtime",
            "favourite_beatmapset",
            "beatmap_tags",
            "beatmap_ratings",
        )
        SQLModel.metadata.create_all(engine, tables=[SQLModel.metadata.tables[n] for n in names])
        with engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE scores (id INTEGER,beatmap_id INTEGER,passed BOOLEAN)")
            conn.exec_driver_sql(
                "CREATE TABLE beatmap_playcounts (user_id INTEGER,beatmap_id INTEGER,playcount INTEGER)"
            )
        now = datetime(2026, 1, 1, tzinfo=UTC)
        with Session(engine) as session:
            for uid in (10, 20):
                session.add(User(id=uid, username=f"user{uid}", email=f"test{uid}@example.org", pw_bcrypt="test"))
            session.add(
                Beatmapset(
                    id=1,
                    artist="a",
                    artist_unicode="a",
                    covers=None,
                    creator="creator",
                    preview_url="",
                    title="x",
                    title_unicode="x",
                    user_id=10,
                    video=False,
                    last_updated=now,
                    submitted_date=now,
                    ranked_date=now,
                    beatmap_status=BeatmapRankStatus.RANKED,
                )
            )
            session.add(
                Beatmap(
                    id=5,
                    beatmapset_id=1,
                    user_id=10,
                    mode=GameMode.OSU,
                    total_length=100,
                    version="a",
                    url="url",
                    last_updated=now,
                    beatmap_status=BeatmapRankStatus.RANKED,
                )
            )
            session.add(FavouriteBeatmapset(user_id=10, beatmapset_id=1))
            session.commit()
            db = AsyncMock()
            db.exec.side_effect = session.exec
            db.get.side_effect = session.get
            with patch("app.database._base.async_object_session", return_value=db):
                for uid in (10, 20, None):
                    viewer = session.get(User, uid) if uid else None
                    single = await get_beatmap(db, 5, viewer, AsyncMock())
                    lookup = await lookup_beatmap(db, viewer, AsyncMock(), id=5)
                    batch = await batch_get_beatmaps(db, [5], viewer, AsyncMock())
                    for result in (single, lookup, *batch["beatmaps"]):
                        assert result["beatmapset"]["has_favourited"] is (uid == 10)

    async def test_v1_beatmaps_eagerly_load_difficulties_and_handle_null_md5(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.begin() as connection:
            Beatmapset.metadata.tables["beatmapsets"].create(connection)
            Beatmap.metadata.tables["beatmaps"].create(connection)
            connection.exec_driver_sql("CREATE TABLE failtime (beatmap_id INTEGER, exit BLOB, fail BLOB)")
            connection.exec_driver_sql("CREATE TABLE scores (id INTEGER, beatmap_id INTEGER, passed BOOLEAN)")
            connection.exec_driver_sql("CREATE TABLE beatmap_playcounts (id INTEGER, beatmap_id INTEGER)")
            connection.exec_driver_sql("CREATE TABLE favourite_beatmapset (id INTEGER, beatmapset_id INTEGER)")
        now = datetime(2026, 1, 1, tzinfo=UTC)
        with Session(engine) as session:
            for sid, ranked_date, ids in ((1, now.replace(day=2), (10, 11)), (2, now, (5, 6))):
                session.add(
                    Beatmapset(
                        id=sid,
                        artist="a",
                        artist_unicode="a",
                        covers=None,
                        creator="creator",
                        preview_url="",
                        title="x",
                        title_unicode="x",
                        user_id=5,
                        video=False,
                        last_updated=now,
                        submitted_date=now,
                        ranked_date=ranked_date,
                        beatmap_status=BeatmapRankStatus.RANKED,
                    )
                )
                for bid in ids:
                    session.add(
                        Beatmap(
                            id=bid,
                            beatmapset_id=sid,
                            user_id=5,
                            mode=GameMode.TAIKO,
                            total_length=100,
                            version=str(bid),
                            url="url",
                            checksum=None,
                            last_updated=now,
                            beatmap_status=BeatmapRankStatus.RANKED,
                        )
                    )
            session.commit()

        fetched = []

        def execute(query):
            # Detaching rows makes any implicit relationship query fail.
            with Session(engine) as session:
                rows = session.exec(query).all()
                if query.column_descriptions[0]["expr"] is Beatmap:
                    fetched.append(len(rows))
                return Mock(all=Mock(return_value=rows), one=Mock(return_value=rows[0]))

        db = AsyncMock()
        db.exec.side_effect = execute
        for user, since, expected in (
            ("creator", None, [10, 11, 5, 6]),
            ("5", None, [10, 11, 5, 6]),
            (None, datetime(2025, 1, 1, tzinfo=UTC), [5, 6, 10, 11]),
        ):
            for limit in (1, 3, 4):
                fetched.clear()
                result = await get_beatmaps(db, AsyncMock(), AsyncMock(), user=user, since=since, limit=limit)
                assert [row.beatmap_id for row in result] == expected[:limit]
                assert fetched == [limit]
                assert all(row.file_md5 == "" for row in result)

    async def test_failed_import_rolls_back_set_and_requested_difficulty(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        tables = Beatmap.metadata.tables
        Beatmap.metadata.create_all(engine, tables=[tables[name] for name in ("beatmapsets", "beatmaps", "failtime")])
        now = datetime(2026, 1, 1, tzinfo=UTC)
        requested = {
            "id": 10,
            "beatmapset_id": 1,
            "user_id": 5,
            "mode": GameMode.OSU,
            "total_length": 100,
            "version": "a",
            "url": "url",
            "last_updated": now,
            "ranked": 1,
        }
        sibling = dict(requested, id=11, ranked=99)
        fetcher = AsyncMock()
        fetcher.get_beatmap.return_value = requested
        fetcher.get_beatmapset.return_value = {
            "id": 1,
            "artist": "a",
            "artist_unicode": "a",
            "covers": None,
            "creator": "creator",
            "preview_url": "",
            "title": "x",
            "title_unicode": "x",
            "user_id": 5,
            "video": False,
            "last_updated": now,
            "submitted_date": now,
            "ranked": 1,
            "beatmaps": [requested, sibling],
        }
        with Session(engine) as session:
            db = AsyncMock()
            db.add = session.add
            db.get.side_effect = session.get
            db.exec.side_effect = session.exec
            db.flush.side_effect = session.flush
            db.commit.side_effect = session.commit
            db.rollback.side_effect = session.rollback
            with self.assertRaisesRegex(ValueError, "99"):  # noqa: PT027
                await Beatmap.get_or_fetch(db, fetcher, bid=10)
            db.commit.assert_not_awaited()
            assert session.get(Beatmapset, 1) is None
            assert session.get(Beatmap, 10) is None

            sibling["ranked"] = 1
            beatmap = await Beatmap.get_or_fetch(db, fetcher, bid=10)
            db.commit.assert_awaited_once()
            assert beatmap.id == 10
            assert session.get(Beatmap, 11) is not None

            # A concurrent importer wins after the initial lookup and before the upstream response.
            async def import_concurrently(_sid):
                with Session(engine) as other:
                    other.add(await Beatmapset.from_resp_no_save(cast(BeatmapsetDict, set_data)))
                    other.add(await Beatmap.from_resp_no_save(db, cast(BeatmapDict, requested)))
                    other.commit()
                return set_data

            requested = dict(requested, id=20, beatmapset_id=2)
            set_data = dict(fetcher.get_beatmapset.return_value, id=2, beatmaps=[requested])
            fetcher.get_beatmap.return_value = requested
            fetcher.get_beatmapset.side_effect = import_concurrently
            with patch.object(BeatmapModel, "transform", side_effect=lambda bm, **_kw: bm.id):
                result = await batch_get_beatmaps(db, [10, 20], None, fetcher)
            assert result == {"beatmaps": [10, 20]}
            assert fetcher.get_beatmapset.await_count == 3

    async def test_added_difficulty_is_saved_before_cache_invalidation(self):
        db = AsyncMock()
        db.__aenter__.return_value = db
        db.add = Mock()
        db.get.return_value = None
        db.exec.return_value = Mock(one=Mock(return_value=Beatmap(id=10)))
        cache = AsyncMock()
        data: updates.EnsuredBeatmap = {
            "id": 10,
            "beatmapset_id": 1,
            "ranked": 1,
            "user_id": 5,
            "mode": GameMode.TAIKO,
            "total_length": 100,
            "version": "a",
            "url": "url",
            "checksum": None,
            "last_updated": datetime(2026, 1, 1, tzinfo=UTC),
            "difficulty_rating": 5.0,
        }
        change = updates.ChangedBeatmap(10, updates.BeatmapChangeType.MAP_ADDED)
        with (
            patch.object(updates, "with_db", return_value=db),
            patch.object(updates, "get_storage_service"),
            patch.object(updates, "get_redis"),
            patch.object(updates, "get_beatmapset_cache_service", return_value=cache),
        ):
            await updates.BeatmapsetUpdateService(AsyncMock())._process_changed_beatmaps([change], [data])
        assert db.add.call_args.args[0].id == 10
        db.commit.assert_awaited_once()
        cache.invalidate_beatmap_lookup_cache.assert_awaited_once_with(10)

    def test_search_accepts_incomplete_covers_and_null_checksum(self):
        beatmap = {
            "id": 10,
            "beatmapset_id": 1,
            "difficulty_rating": 5,
            "mode": "osu",
            "total_length": 100,
            "user_id": 2,
            "version": "Hard",
            "url": "https://osu.ppy.sh/b/10",
            "checksum": None,
            "max_combo": 100,
            "last_updated": "2026-01-01T00:00:00Z",
            "ranked": 1,
            "status": "ranked",
        }
        beatmapset = {
            "id": 1,
            "artist": "artist",
            "artist_unicode": "artist",
            "covers": {"card@2x": "large.jpg", "cover": "cover.jpg"},
            "creator": "creator",
            "nsfw": False,
            "preview_url": "",
            "source": "",
            "spotlight": False,
            "title": "title",
            "title_unicode": "title",
            "track_id": None,
            "user_id": 2,
            "video": False,
            "pack_tags": [],
            "discussion_enabled": True,
            "status": "ranked",
            "ranked": 1,
            "favourite_count": 0,
            "genre_id": 1,
            "language_id": 1,
            "play_count": 0,
            "beatmaps": [beatmap],
        }
        result = SearchBeatmapsetsResp.model_validate({"beatmapsets": [beatmapset], "total": 1}).model_dump()
        entry = result["beatmapsets"][0]
        assert entry["beatmaps"][0]["checksum"] is None
        assert entry["covers"] == {
            "cover": "cover.jpg",
            "card": "large.jpg",
            "card@2x": "large.jpg",
            "list": "",
            "slimcover": "",
        }
        assert BeatmapModel.model_validate(beatmap).checksum is None

    async def test_batch_fetches_missing_ids_once_without_sharing_session_concurrently(self):
        db = AsyncMock()
        existing = {1: Beatmap(id=1)}
        db.exec.return_value = Mock(all=lambda: list(existing.values()))
        active = 0
        max_active = 0

        async def fetch(_db, _fetcher, bid):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0)
            active -= 1
            if bid == 3:
                raise HTTPStatusError("missing", request=Mock(), response=Response(404))
            if bid == 5:
                raise ValueError("invalid upstream beatmap")
            existing[bid] = Beatmap(id=bid)
            return existing[bid]

        with (
            patch.object(Beatmap, "get_or_fetch", side_effect=fetch) as get_or_fetch,
            patch.object(BeatmapModel, "transform", side_effect=lambda bm, **_kw: bm.id),
        ):
            result = await batch_get_beatmaps(db, [1, 0, 2, 3, 2, 5, 4], None, AsyncMock())
            assert await batch_get_beatmaps(db, [0], None, AsyncMock()) == {"beatmaps": []}
        assert result == {"beatmaps": [1, 2, 4]}
        assert max_active == 1
        assert get_or_fetch.await_count == 4
        db.rollback.assert_awaited_once()

    async def test_batch_returns_local_beatmaps_when_token_refresh_fails(self):
        db = AsyncMock()
        db.exec.return_value = Mock(all=Mock(return_value=[Beatmap(id=1)]), first=Mock(return_value=None))
        fetcher = AsyncMock()
        fetcher.get_beatmap.side_effect = TokenAuthError("refresh failed")
        with patch.object(BeatmapModel, "transform", side_effect=lambda bm, **_kw: bm.id):
            result = await batch_get_beatmaps(db, [1, 2, 3], None, fetcher)
        assert result == {"beatmaps": [1]}
        fetcher.get_beatmap.assert_awaited_once_with(2, None)
        assert db.exec.await_count == 3

    async def test_zero_beatmap_id_is_not_fetched(self):
        db = AsyncMock()
        fetcher = AsyncMock()
        cache = AsyncMock()
        results = await asyncio.gather(
            lookup_beatmap(db, None, fetcher, id=0),
            get_beatmap(db, 0, None, fetcher),
            lookup_beatmapset(db, Mock(), 0, None, fetcher, cache),
            get_beatmapset(db, Mock(), 0, None, fetcher, cache),
            return_exceptions=True,
        )
        assert all(isinstance(result, RequestError) and result.status_code == 404 for result in results)
        db.exec.assert_not_awaited()
        fetcher.get_beatmap.assert_not_awaited()

    async def test_score_token_rejects_unknown_hash(self):
        db = AsyncMock()
        verification = AsyncMock()
        verification.validate_client_version.return_value = Mock(version="2026")
        missing = HTTPStatusError("missing", request=Mock(), response=Response(404))
        with (
            patch.object(Beatmap, "get_or_fetch", side_effect=missing),
            self.assertRaises(RequestError) as error,  # noqa: PT027
        ):
            await create_solo_score(BackgroundTasks(), db, AsyncMock(), verification, 1, "hash", 0, Mock(id=2))
        assert error.exception.msg_key == ErrorType.INVALID_OR_MISSING_BEATMAP_HASH.value.message
        assert error.exception.status_code == 422
        db.add.assert_not_called()

    async def test_invalid_upstream_search_query(self):
        fetcher = AsyncMock()
        fetcher.search_beatmapset.side_effect = HTTPStatusError("invalid", request=Mock(), response=Response(422))
        cache = AsyncMock()
        cache.get_search_from_cache.return_value = None
        request = Mock(url=Mock(query="q=test&cursor[id]=42&cursor[approved_date]=1.5&cursor[pp]=2.5&cursor[key]=a"))
        query = SearchQueryModel.model_validate({"q": "test", "sort": "ranked_desc"})
        with self.assertRaises(RequestError) as error:  # noqa: PT027
            await search_beatmapset(query, request, BackgroundTasks(), None, fetcher, AsyncMock(), cache)
        assert error.exception.status_code == 422
        assert fetcher.search_beatmapset.await_args.args[1] == {"id": 42, "approved_date": "1.5", "pp": 2.5, "key": "a"}

    async def test_replay_filename_and_missing_file(self):
        score = Mock(
            id=1,
            user_id=2,
            user=Mock(id=2, username="玩家"),
            gamemode=GameMode.OSURX,
            ended_at=datetime(2026, 1, 1, tzinfo=UTC),
            beatmap_id=3,
            replay_filename="test.osr",
        )
        db = AsyncMock()
        db.exec.return_value = Mock(first=Mock(return_value=score))
        db.get.return_value = Mock(beatmapset=Mock(artist="作者", title="曲名"), version="难度")
        storage = AsyncMock()
        storage.read_file.return_value = b"replay"
        with patch("app.router.v2.score.hub.emit"):
            result = await download_score_replay(1, db, score.user, storage)
        header = result.headers["content-disposition"]
        assert header.startswith("attachment; filename*=UTF-8''")
        assert unquote(header.split("''")[1]) == "玩家 playing 作者 - 曲名 [难度] osu!relax (2026-01-01).osr"
        assert result.body == b"replay"
        storage.read_file.side_effect = FileNotFoundError
        db.get.return_value = score
        for download in (
            download_replay(db, 3, "2", storage, score_id=1),
            download_score_replay(1, db, score.user, storage),
        ):
            with self.assertRaises(RequestError) as error:  # noqa: PT027
                await download
            assert error.exception.msg_key == ErrorType.REPLAY_FILE_NOT_FOUND.value.message
        db.commit.assert_not_awaited()

    async def test_top_score_pages_with_tied_pp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            assert isinstance(raw, sqlite3.Connection)
            raw.create_function("timestampadd", 3, lambda _unit, _length, timestamp: timestamp)
            connection.exec_driver_sql("CREATE TABLE scores (id INTEGER, pp REAL, gamemode TEXT)")
            connection.exec_driver_sql("CREATE TABLE best_scores (score_id INTEGER, user_id INTEGER, gamemode TEXT)")
            connection.exec_driver_sql(
                "CREATE TABLE user_account_history (user_id INTEGER, type TEXT, permanent BOOLEAN, "
                "length INTEGER, timestamp TEXT, SECOND TEXT)"
            )
            connection.exec_driver_sql("INSERT INTO scores VALUES (?, 100, 'OSU')", [(i,) for i in range(101, 0, -1)])
            connection.exec_driver_sql("INSERT INTO best_scores SELECT id, id, gamemode FROM scores")
            db = AsyncMock()
            db.exec.side_effect = lambda query: connection.execute(query.with_only_columns(col(Score.id))).scalars()
            for page, expected in ((1, range(1, 51)), (2, range(51, 101)), (3, [101]), (4, [])):
                assert await get_top_scores_page(db, GameMode.OSU, page) == list(expected)
