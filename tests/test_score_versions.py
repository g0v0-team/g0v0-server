from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partialmethod
from itertools import permutations
import json
import sqlite3
from typing import cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, call, patch

from pydantic import ValidationError
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.config import settings
    from app.database import Beatmap, Playlist, Score, ScoreToken, TotalScoreBestScore, User, UserStatistics
    from app.database.score import (
        build_best_scores,
        calculate_total_score,
        get_leaderboard,
        process_score,
        rebuild_score_statistics,
    )
    from app.models.beatmap import BeatmapRankStatus
    from app.models.error import RequestError
    from app.models.mods import (
        APIMod,
        get_available_mods,
        get_mod_multiplier_calculator,
        get_speed_rate,
        init_mods,
        mods_can_get_pp,
        performance,
    )
    from app.models.playlist import WinCondition
    from app.models.score import GameMode, HitResult, Rank, ScoreVersion, SoloScoreSubmissionInfo
    from app.models.scoring_mode import ScoringMode
    from app.router.v2.score import submit_playlist_score
    from app.service.beatmapset_update_service import (
        BeatmapChangeType,
        BeatmapsetUpdateService,
        ChangedBeatmap,
        EnsuredBeatmap,
    )
    from tools.recalculate import build_total_score_best_scores


def beatmap() -> Beatmap:
    return Beatmap(
        id=1,
        beatmapset_id=1,
        user_id=1,
        mode=GameMode.OSU,
        version="Hard",
        url="",
        checksum="a" * 32,
        total_length=60,
        last_updated=datetime.now(UTC),
        beatmap_status=BeatmapRankStatus.RANKED,
    )


def submission(mods: list[str], raw: int, total: int) -> SoloScoreSubmissionInfo:
    return SoloScoreSubmissionInfo(
        ruleset_id=0,
        passed=True,
        rank=Rank.S,
        accuracy=1.0,
        total_score_without_mods=raw,
        total_score=total,
        mods=[{"acronym": mod} for mod in mods],
        statistics={HitResult.GREAT: 1},
        maximum_statistics={HitResult.GREAT: 1},
    )


class TestScoreVersions(IsolatedAsyncioTestCase):
    def setUp(self):
        init_mods()
        self.beatmap = beatmap()
        self.user = User(id=1, username="test", email="test@example.org", pw_bcrypt="fixture")
        self.token = ScoreToken(user_id=1, beatmap_id=1, ruleset_id=GameMode.OSU)

    async def submit(self, info: SoloScoreSubmissionInfo) -> Score:
        return await process_score(self.user, self.beatmap, self.token, info, AsyncMock(spec=AsyncSession))

    async def test_score_v2_rounds_the_full_formula_once(self):
        # g0v0 OsuScoreProcessorTest.TestScoreV2RoundsCompleteFormula
        for raw, total in ((219338, 232499), (25667, 27207)):
            with self.subTest(raw=raw):
                score = await self.submit(submission(["SV2", "HD"], raw, total))
                assert score.total_score == total
                assert calculate_total_score(score, self.beatmap) == total
                assert score.get_display_score(ScoringMode.CLASSIC) == total
                assert not score.ranked

    async def test_multiplier_selection_and_invalid_total(self):
        for mods, expected in (
            (["NF"], 0.5),
            (["SV2", "NF"], 1.0),
            (["SV1", "NF"], 0.5),
            (["SV2", "HR", "HD"], 1.166),
            (["SV1", "HR", "HD"], 1.1236),
            (["SV1", "DT"], 1.12),
            (["SV2", "DT"], 1.2),
            (["SV2", "HT"], 0.3),
            (["SV1", "CL"], 1.0),
        ):
            with self.subTest(mods=mods):
                info = submission(mods, 300, 300)
                score = Score(gamemode=GameMode.OSU, mods=info.mods, started_at=datetime.now(UTC))
                assert get_mod_multiplier_calculator(score, self.beatmap).calculate() == expected
        score = await self.submit(submission(["SV2", "HR"], 900000, 2000000))
        assert score.total_score == 990000
        standard = await self.submit(submission(["NF"], 900000, 900000))
        assert standard.total_score == 450000
        assert standard.ranked

    async def test_score_v1_only_multiplies_the_combo_bonus(self):
        info = submission(["SV1", "NF"], 1308, 1254)
        info.statistics = info.maximum_statistics = {HitResult.GREAT: 4}
        score = await self.submit(info)
        assert score.total_score == 1254
        assert calculate_total_score(score, self.beatmap) == 1254
        assert (await self.submit(submission(["SV1", "NF"], 300, 300))).total_score == 300
        info.total_score = 2000000
        with self.assertRaises(RequestError):  # noqa: PT027
            await self.submit(info)

    async def test_deleting_retained_bests_only_changes_the_winning_grade(self):
        scores = []
        for score_id, mods, total, rank in (
            (1, [], 900000, Rank.S),
            (2, ["HD"], 950000, Rank.SH),
            (3, ["SV1"], 12000000, Rank.A),
        ):
            score = await self.submit(submission(mods, total, total))
            score.id = score_id
            score.beatmap = self.beatmap
            score.total_score = total
            score.rank = rank
            score.max_combo = 100
            score.processed = True
            score.best_score = score.to_total_best()
            scores.append(score)
        standard, hidden, legacy = scores
        stats = UserStatistics(user_id=1, mode=GameMode.OSU)
        rebuild_score_statistics(stats, scores)
        session = AsyncMock(spec=AsyncSession)
        session.get.return_value = stats
        session.exec.return_value = Mock()
        session.exec.return_value.first.return_value = None
        session.exec.return_value.one.return_value = 0
        storage = AsyncMock()
        with patch("app.database.score.get_user_best_score_in_beatmap", return_value=hidden.best_score):
            await standard.delete(session, storage)
            await legacy.delete(session, storage)
        assert stats.total_score == 950000
        assert stats.ranked_score == 950000
        assert (stats.grade_s, stats.grade_sh, stats.grade_a) == (0, 1, 0)
        with patch("app.database.score.get_user_best_score_in_beatmap", return_value=None):
            await hidden.delete(session, storage)
        assert (stats.total_score, stats.ranked_score, stats.grade_sh) == (0, 0, 0)

    def test_versions_are_exclusive_and_do_not_award_pp(self):
        for mods in (["SV1", "SV2"], ["SV2", "SV1"]):
            with self.assertRaises(ValidationError):  # noqa: PT027
                submission(mods, 300, 300)
        with patch.dict(performance.RANKED_MODS, {0: {"SV1": {}, "SV2": {}, "HD": {}}}):
            for version in ScoreVersion:
                assert not mods_can_get_pp(0, [{"acronym": version}])
            assert mods_can_get_pp(0, [{"acronym": "HD"}])

    async def test_rebuild_keeps_one_best_per_mod_set_and_standard_statistics(self):
        scores = []
        for score_id, mods, total, grade in (
            (1, [], 900000, Rank.S),
            (2, ["SV1"], 12000000, Rank.A),
            (3, ["SV2", "HD"], 954000, Rank.SH),
            (4, ["HD", "SV2"], 954000, Rank.SH),
            (5, [], 950000, Rank.S),
            (6, ["HD"], 800000, Rank.A),
            (7, [], 990000, Rank.X),
            (8, [], 999000, Rank.X),
        ):
            score = await self.submit(submission(mods, total, total))
            score.id = score_id
            score.total_score = total
            score.rank = grade
            score.beatmap = self.beatmap
            score.processed = True
            scores.append(score)
        scores[-2].map_md5 = "b" * 32
        scores[-1].processed = False
        bests = build_total_score_best_scores(list(reversed(scores)))
        assert {best.score_id for best in bests} == {2, 3, 5, 6}
        stats = UserStatistics(user_id=1, mode=GameMode.OSU)
        rebuild_score_statistics(stats, scores)
        assert stats.ranked_score == 950000
        assert stats.total_score == 3640000
        assert (stats.grade_s, stats.grade_sh, stats.grade_a, stats.grade_ss) == (1, 0, 0, 0)

    def test_no_mod_filter_matches_empty_mods_on_each_board(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            assert isinstance(raw, sqlite3.Connection)
            raw.create_function("json_length", 1, lambda value: len(json.loads(value)))
            raw.create_function(
                "json_extract", 2, lambda value, _path: json.dumps([mod["acronym"] for mod in json.loads(value)])
            )
            raw.create_function(
                "json_contains", 2, lambda value, requested: set(json.loads(requested)) <= set(json.loads(value))
            )
            connection.exec_driver_sql("CREATE TABLE scores (id INTEGER, mods TEXT)")
            for score_id, mods in enumerate(([], ["HD"], ["SV1"], ["SV1", "HD"], ["SV2"]), 1):
                connection.exec_driver_sql(
                    "INSERT INTO scores VALUES (?, ?)", (score_id, json.dumps([{"acronym": mod} for mod in mods]))
                )
            for mods, including, version, expected in (
                (None, False, None, [1, 2]),
                (["NM"], False, None, [1]),
                (["SV1", "NM"], False, None, [3]),
                (["NM"], False, ScoreVersion.SV2, [5]),
                (["SV1"], False, None, [3, 4]),
                (["SV1", "NM"], True, None, [3, 4]),
            ):
                with self.subTest(mods=mods, version=version, including=including):
                    scores = (
                        connection.execute(
                            select(Score.id)
                            .where(Score.leaderboard_mods_query(mods, including, version))
                            .order_by(col(Score.id))
                        )
                        .scalars()
                        .all()
                    )
                    assert list(scores) == expected

    async def test_downgrade_rebuild_honours_legacy_ranked_mod_policy(self):
        scores = []
        for score_id, mods, pp in ((1, [], 100.0), (2, ["SV2", "CL"], 200.0)):
            score = await self.submit(submission([], 300, 300))
            score.id = score_id
            score.mods = [{"acronym": mod} for mod in mods]
            score.pp = pp
            score.beatmap = self.beatmap
            score.processed = True
            scores.append(score)
        with patch.dict(performance.RANKED_MODS, {0: {"SV2": {}, "CL": {}}}):
            assert [best.score_id for best in build_best_scores(1, GameMode.OSU, scores)] == [1]
            assert [best.score_id for best in build_best_scores(1, GameMode.OSU, scores, legacy=True)] == [2]
        with patch.dict(performance.RANKED_MODS, {0: {"CL": {}}}):
            assert [best.score_id for best in build_best_scores(1, GameMode.OSU, scores, legacy=True)] == [1]

    def test_default_optional_mods_do_not_change_the_playlist_score_version(self):
        for required in ([], ["SV1"], ["SV2"]):
            with self.subTest(required=required):
                mods = {mod["acronym"] for mod in get_available_mods(0, [{"acronym": acronym} for acronym in required])}
                assert "SV1" not in mods
                assert "SV2" not in mods
                assert "HD" in mods

    async def test_playlist_score_version_must_match_required_version_for_score_rankings(self):
        user = AsyncMock()
        user.is_restricted.return_value = False
        session = AsyncMock(spec=AsyncSession)
        session.exec.return_value = Mock()
        for required, submitted, condition, accepted in (
            ([], ["SV1"], None, False),
            ([], ["SV2"], WinCondition.SCORE, False),
            ([], ["HD"], WinCondition.SCORE, True),
            (["SV1"], ["SV1", "HD"], WinCondition.SCORE, True),
            (["SV2"], ["SV2"], WinCondition.SCORE, True),
            (["SV1"], [], WinCondition.SCORE, False),
            ([], ["SV1"], WinCondition.ACCURACY, True),
        ):
            with self.subTest(required=required, submitted=submitted, condition=condition):
                session.exec.return_value.first.return_value = Playlist(
                    id=1,
                    room_id=1,
                    beatmap_id=1,
                    owner_id=1,
                    ruleset_id=0,
                    required_mods=[{"acronym": mod} for mod in required],
                    win_condition=condition,
                )
                with patch("app.router.v2.score.submit_score", new_callable=AsyncMock) as submit:
                    args = (Mock(), session, 1, 1, 42, submission(submitted, 300, 300), user, AsyncMock())
                    if accepted:
                        await submit_playlist_score(*args)
                        submit.assert_awaited_once()
                        assert submit.await_args is not None
                        assert submit.await_args.kwargs["win_condition"] == condition
                    else:
                        with self.assertRaises(RequestError):  # noqa: PT027
                            await submit_playlist_score(*args)
                        submit.assert_not_awaited()

    async def test_delete_can_defer_replay_removal_until_commit(self):
        for delete_replay in (True, False):
            with self.subTest(delete_replay=delete_replay):
                score = await self.submit(submission([], 300, 300))
                score.id = 1
                score.beatmap = self.beatmap
                score.processed = False
                score.best_score = None
                score.ranked_score = None
                score.playlist_item_score = None
                storage = AsyncMock()
                session = AsyncMock(spec=AsyncSession)
                await score.delete(session, storage, delete_replay=delete_replay)
                session.delete.assert_awaited_once_with(score)
                if delete_replay:
                    storage.delete_file.assert_awaited_once_with(score.replay_filename)
                else:
                    storage.delete_file.assert_not_awaited()

    async def test_custom_rate_version_multiplier_is_independent_of_mod_order(self):
        mods: list[APIMod] = [
            {"acronym": "SV2"},
            {"acronym": "HD"},
            {"acronym": "HR"},
            {"acronym": "DT", "settings": {"speed_change": 1.0625}},
        ]
        for ordering in permutations(mods):
            with self.subTest(order=[mod["acronym"] for mod in ordering]):
                info = submission([], 1000000, 1195150)
                info = SoloScoreSubmissionInfo.model_validate({**info.model_dump(), "mods": list(ordering)})
                score = await self.submit(info)
                assert get_mod_multiplier_calculator(score, self.beatmap).calculate() == 1.1952
                assert score.total_score == 1195200

    async def test_version_ramp_rates_accept_numeric_strings(self):
        for version, acronym in (("SV1", "WU"), ("SV1", "WD"), ("SV2", "WU"), ("SV2", "WD")):
            with self.subTest(version=version, acronym=acronym):
                expected = None
                for initial, final in ((1.0, 1.5), ("1.0", 1.5), (1.0, "1.5"), ("1.0", "1.5")):
                    info = submission([], 1000000, 1000000)
                    info = SoloScoreSubmissionInfo.model_validate(
                        {
                            **info.model_dump(),
                            "mods": [
                                {"acronym": version},
                                {"acronym": acronym, "settings": {"initial_rate": initial, "final_rate": final}},
                            ],
                        }
                    )
                    score = Score(gamemode=GameMode.OSU, mods=info.mods, started_at=datetime.now(UTC))
                    factor = get_mod_multiplier_calculator(score, self.beatmap).calculate()
                    if expected is None:
                        expected = factor
                    assert factor == expected
                    if version == "SV2":
                        info.total_score = round(1000000 * factor)
                        submitted = await self.submit(info)
                        assert submitted.total_score == info.total_score

    async def test_leaderboard_deduplicates_players_and_returns_viewer_beyond_limit(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.connect() as connection:
            raw = connection.connection.driver_connection
            assert isinstance(raw, sqlite3.Connection)
            raw.create_function("json_length", 1, lambda value: len(json.loads(value)))
            raw.create_function(
                "json_extract", 2, lambda value, _path: json.dumps([mod["acronym"] for mod in json.loads(value)])
            )
            raw.create_function(
                "json_contains", 2, lambda value, requested: set(json.loads(requested)) <= set(json.loads(value))
            )
            raw.create_function("timestampadd", 3, lambda _unit, _length, timestamp: timestamp)
            connection.exec_driver_sql("CREATE TABLE scores (id INTEGER, user_id INTEGER, mods TEXT)")
            connection.exec_driver_sql(
                "CREATE TABLE total_score_best_scores "
                "(score_id INTEGER, user_id INTEGER, beatmap_id INTEGER, gamemode TEXT, total_score INTEGER)"
            )
            connection.exec_driver_sql(
                "CREATE TABLE user_account_history "
                "(user_id INTEGER, type TEXT, permanent BOOLEAN, length INTEGER, timestamp TEXT, SECOND TEXT)"
            )

            def bind_value(column, value):
                processor = column.type.bind_processor(engine.dialect)
                return processor(value) if processor else value

            mode = bind_value(col(Score.gamemode), GameMode.OSU)
            for score_id, user_id, mods, total in (
                (10, 1, [], 900),
                (12, 1, ["HD"], 1000),
                (11, 2, [], 1000),
                (13, 3, [], 700),
                (14, 3, ["SV1"], 2000),
            ):
                connection.exec_driver_sql(
                    "INSERT INTO scores VALUES (?, ?, ?)",
                    (score_id, user_id, json.dumps([{"acronym": mod} for mod in mods])),
                )
                connection.exec_driver_sql(
                    "INSERT INTO total_score_best_scores VALUES (?, ?, 1, ?, ?)",
                    (score_id, user_id, mode, total),
                )

            async def execute(query):
                rows = connection.execute(
                    query.with_only_columns(
                        col(Score.id),
                        col(Score.user_id),
                        query.selected_columns.position,
                        query.selected_columns.score_count,
                    )
                )
                return [
                    (Score(id=row["id"], user_id=row["user_id"]), row["position"], row["score_count"])
                    for row in rows.mappings()
                ]

            session = AsyncMock(spec=AsyncSession)
            session.exec.side_effect = execute
            viewer = User(id=3)
            top, personal, position, count = await get_leaderboard(session, 1, GameMode.OSU, user=viewer, limit=2)
            assert [score.id for score in top] == [11, 12]
            assert personal is not None
            assert personal.id == 13
            assert (position, count) == (3, 3)
            top, personal, position, count = await get_leaderboard(session, 1, GameMode.OSU, user=viewer, limit=4)
            assert [score.id for score in top] == [11, 12, 13]
            assert personal is not None
            assert personal.id == 13
            assert (position, count) == (3, 3)

    async def test_status_change_reconciles_ranked_stats_and_preserves_plays(self):
        other_map = beatmap()
        other_map.id = 2
        scores = []
        for score_id, mods, total, grade, combo, map_ in (
            (1, [], 900000, Rank.S, 100, self.beatmap),
            (2, ["HD"], 950000, Rank.SH, 90, self.beatmap),
            (3, ["SV1"], 12000000, Rank.X, 200, self.beatmap),
            (4, [], 200000, Rank.A, 50, other_map),
            (5, [], 990000, Rank.X, 130, self.beatmap),
        ):
            score = await self.submit(submission(mods, total, total))
            score.id = score_id
            score.total_score = total
            score.rank = grade
            score.max_combo = combo
            score.beatmap_id = map_.id
            score.beatmap = map_
            score.processed = True
            scores.append(score)
        normal, hidden, versioned, other, later = scores
        statistics = UserStatistics(user_id=1, mode=GameMode.OSU, pp=100)
        rebuild_score_statistics(statistics, scores[:-1])
        assert statistics.ranked_score == 1150000
        session = AsyncMock(spec=AsyncSession)
        storage = AsyncMock()
        cache = AsyncMock()
        trace = Mock()
        trace.attach_mock(session.merge, "merge")
        trace.attach_mock(session.flush, "flush")
        trace.attach_mock(session.commit, "commit")
        session.get.return_value = statistics

        @asynccontextmanager
        async def fake_db():
            yield session

        async def merge(updated):
            self.beatmap.beatmap_status = updated.beatmap_status
            return self.beatmap

        session.merge.side_effect = merge

        def rows(values):
            result = Mock()
            result.all.return_value = values
            return result

        best_rows = [score.to_total_best() for score in (normal, hidden, versioned)]
        with (
            patch("app.service.beatmapset_update_service.with_db", fake_db),
            patch(
                "app.service.beatmapset_update_service._lock_beatmap_for_score_cleanup", return_value=self.beatmap
            ) as lock,
            patch("app.service.beatmapset_update_service.get_storage_service", return_value=storage),
            patch("app.service.beatmapset_update_service.get_beatmapset_cache_service", return_value=cache),
            patch.object(settings, "enable_all_beatmap_pp", False),
            patch.object(settings, "enable_all_beatmap_leaderboard", False),
            patch.object(Beatmap, "from_resp_no_save") as convert,
        ):
            trace.attach_mock(lock, "lock")
            service = BeatmapsetUpdateService(Mock())
            for new_status, current, existing, eligible in (
                (BeatmapRankStatus.PENDING, [normal, hidden, versioned], best_rows, [other]),
                (BeatmapRankStatus.RANKED, [normal, hidden, versioned, later], [], [normal, hidden, other, later]),
            ):
                updated = beatmap()
                updated.beatmap_status = new_status
                convert.return_value = updated
                session.exec.side_effect = [rows(current), rows(existing), rows(eligible)]
                session.delete.reset_mock()
                session.add_all.reset_mock()
                await service._process_changed_beatmaps(
                    [ChangedBeatmap(1, BeatmapChangeType.STATUS_CHANGED)],
                    [cast(EnsuredBeatmap, {"id": 1, "beatmapset_id": 1})],
                )
                if new_status == BeatmapRankStatus.PENDING:
                    assert statistics.ranked_score == 200000
                    assert statistics.maximum_combo == 50
                    assert (statistics.grade_s, statistics.grade_sh, statistics.grade_ss, statistics.grade_a) == (
                        0,
                        0,
                        0,
                        1,
                    )
                    assert [c.args[0] for c in session.delete.await_args_list] == best_rows
                    session.add_all.assert_called_once_with([])
                else:
                    assert statistics.ranked_score == 1190000
                    assert statistics.maximum_combo == 130
                    assert (statistics.grade_s, statistics.grade_sh, statistics.grade_ss, statistics.grade_a) == (
                        0,
                        0,
                        1,
                        1,
                    )
                    session.delete.assert_not_awaited()
                    added = session.add_all.call_args.args[0]
                    assert all(isinstance(row, TotalScoreBestScore) for row in added)
                    assert {row.score_id for row in added} == {2, 3, 5}
                assert statistics.pp == 100
                assert statistics.total_score == sum(
                    score.get_profile_score()
                    for score in (
                        [normal, hidden, other]
                        if new_status == BeatmapRankStatus.PENDING
                        else [normal, hidden, other, later]
                    )
                )
                if new_status == BeatmapRankStatus.PENDING:
                    # Simulate a later play's total contribution while the map is unranked.
                    statistics.total_score += later.get_profile_score()

        assert lock.await_args_list == [call(session, 1), call(session, 1)]
        assert session.flush.await_count == session.commit.await_count == 2
        assert [event[0] for event in trace.mock_calls] == ["lock", "merge", "flush", "commit"] * 2
        storage.delete_file.assert_not_awaited()
        assert cache.invalidate_beatmap_lookup_cache.await_count == 2

    async def test_fixed_rate_submission_normalizes_numeric_strings_for_all_consumers(self):
        for acronym, speed in (("DT", 1.5), ("NC", 1.5), ("HT", 0.75), ("DC", 0.75)):
            for version in ("SV1", "SV2"):
                with self.subTest(acronym=acronym, version=version):
                    factors = []
                    for value in (speed, str(speed)):
                        info = submission([], 1000000, 1000000)
                        info = SoloScoreSubmissionInfo.model_validate(
                            {
                                **info.model_dump(),
                                "mods": [
                                    {"acronym": version},
                                    {"acronym": acronym, "settings": {"speed_change": value}},
                                ],
                            }
                        )
                        assert isinstance(info.mods[1].get("settings", {}).get("speed_change"), (int, float))
                        assert get_speed_rate(info.mods) == speed
                        score = Score(gamemode=GameMode.OSU, mods=info.mods, started_at=datetime.now(UTC))
                        factors.append(get_mod_multiplier_calculator(score, self.beatmap).calculate())
                        if version == "SV2":
                            info.total_score = round(1000000 * factors[-1])
                            result = await self.submit(info)
                            assert result.total_score == info.total_score
                    assert factors[0] == factors[1]

    def test_fixed_rate_submission_rejects_incompatible_settings(self):
        for acronym in ("DT", "NC", "HT", "DC"):
            for value in ("invalid", True, 0, -1, "NaN", "Infinity"):
                with self.subTest(acronym=acronym, value=value):
                    info = submission([], 1000000, 1000000)
                    with self.assertRaises(ValidationError):  # noqa: PT027
                        SoloScoreSubmissionInfo.model_validate(
                            {
                                **info.model_dump(),
                                "mods": [{"acronym": "SV2"}, {"acronym": acronym, "settings": {"speed_change": value}}],
                            }
                        )

    async def test_playlist_required_fixed_rate_matches_legacy_numeric_string(self):
        user = AsyncMock()
        user.is_restricted.return_value = False
        session = AsyncMock(spec=AsyncSession)
        session.exec.return_value = Mock()
        item = Playlist(
            id=1,
            room_id=1,
            beatmap_id=1,
            owner_id=1,
            ruleset_id=0,
            required_mods=[{"acronym": "SV2"}, {"acronym": "DT", "settings": {"speed_change": "1.5"}}],
            win_condition=WinCondition.SCORE,
        )
        session.exec.return_value.first.return_value = item
        for rate, accepted in ((1.5, True), ("1.5", True), (1.2, False)):
            with self.subTest(rate=rate):
                info = submission([], 1000000, 1000000)
                info = SoloScoreSubmissionInfo.model_validate(
                    {
                        **info.model_dump(),
                        "mods": [{"acronym": "SV2"}, {"acronym": "DT", "settings": {"speed_change": rate}}],
                    }
                )
                with patch("app.router.v2.score.submit_score", new_callable=AsyncMock) as submit:
                    args = (Mock(), session, 1, 1, 42, info, user, AsyncMock())
                    if accepted:
                        await submit_playlist_score(*args)
                        submit.assert_awaited_once()
                    else:
                        with self.assertRaises(RequestError):  # noqa: PT027
                            await submit_playlist_score(*args)
                        submit.assert_not_awaited()
        assert item.required_mods[1].get("settings", {}).get("speed_change") == "1.5"
