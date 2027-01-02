import asyncio
from datetime import UTC, datetime, timedelta
from functools import partialmethod
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from tests import mock_redis

from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import Session, SQLModel, select

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.calculating import CalculateError
    from app.config import settings
    from app.database import Beatmap, BestScore, RankHistory, Score, ScoreProcessingJob, User, UserStatistics
    from app.database.item_attempts_count import ItemAttemptsCount
    from app.database.playlist_best_score import PlaylistBestScore
    from app.database.rank_history import RankTop
    from app.models.beatmap import BeatmapRankStatus
    from app.models.score import GameMode, Rank
    from app.service import score_processing
    from app.service.ranking_cache_service import RankingCacheService
    from app.service.user_cache_service import UserCacheService
    from app.tasks import calculate_all_user_rank, daily_challenge, recalculate_failed_score


class TestJobRuntime(IsolatedAsyncioTestCase):
    async def test_daily_challenge_schedules_retry_on_invalid_payload(self):
        redis = AsyncMock()
        redis.hget.side_effect = ["99", "0", "{", "[]"]
        session = AsyncMock()
        session.exec.return_value = Mock(first=Mock(return_value=None))
        with (
            patch.object(daily_challenge, "with_db") as with_db,
            patch.object(daily_challenge, "get_redis", return_value=redis),
            patch.object(daily_challenge, "get_scheduler") as scheduler,
        ):
            with_db.return_value.__aenter__.return_value = session
            await daily_challenge.daily_challenge_job()
        scheduler.return_value.add_job.assert_called_once()

    async def test_recalculation_retries_failed_score_and_commits_rest(self):
        redis = mock_redis({})
        redis.lpop.side_effect = [["11", "invalid", "12"], []]
        session = AsyncMock()
        score = Mock(user_id=10, gamemode=GameMode.OSU, room_id=None)
        session.get.side_effect = lambda _model, score_id, **_kwargs: score if score_id == 12 else Mock()
        session.exec.return_value = Mock(first=Mock(return_value=None))

        def calculate(score_to_retry, *_args, **_kwargs):
            if score_to_retry is score:
                return 25.0, True
            raise CalculateError("unavailable")

        with (
            patch.object(recalculate_failed_score, "with_db") as with_db,
            patch.object(recalculate_failed_score, "get_redis", return_value=redis),
            patch.object(recalculate_failed_score, "get_fetcher", new=AsyncMock()),
            patch.object(recalculate_failed_score, "lock_user"),
            patch.object(recalculate_failed_score, "get_user_cache_service", return_value=UserCacheService(redis)),
            patch.object(
                recalculate_failed_score, "get_ranking_cache_service", return_value=RankingCacheService(redis)
            ),
            patch.object(recalculate_failed_score, "rebuild_beatmap_best_pp"),
            patch.object(recalculate_failed_score, "pre_fetch_and_calculate_pp", new=AsyncMock(side_effect=calculate)),
        ):
            with_db.return_value.__aenter__.return_value = session
            await recalculate_failed_score.recalculate_failed_score()
        assert score.pp == 25.0
        session.commit.assert_awaited_once()
        redis.rpush.assert_awaited_once_with("score:need_recalculate", 11)

    async def test_recalculation_leaves_initial_pp_to_score_processing(self):
        session = AsyncMock()
        score = Mock(processed=False, pp=0)
        session.get.return_value = score
        with patch.object(recalculate_failed_score, "pre_fetch_and_calculate_pp") as calculate:
            result, _ = await recalculate_failed_score._calculate_batch(session, AsyncMock(), AsyncMock(), {1})
        calculate.assert_not_awaited()
        assert not result
        assert score.pp == 0

    async def test_recalculation_updates_best_and_aggregate_together(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        tables = SQLModel.metadata.tables
        names = (
            "lazer_users",
            "lazer_user_statistics",
            "beatmapsets",
            "beatmaps",
            "failtime",
            "scores",
            "best_scores",
            "item_attempts_count",
            "playlist_best_scores",
        )
        SQLModel.metadata.create_all(engine, tables=[tables[name] for name in names])
        mode = GameMode.OSU
        now = datetime(2027, 1, 2, tzinfo=UTC)
        with Session(engine) as db:
            db.connection().exec_driver_sql("CREATE TABLE rooms (id INTEGER PRIMARY KEY, category TEXT)")
            db.connection().exec_driver_sql("INSERT INTO rooms VALUES (12, 'NORMAL')")
            db.add(User(id=10, username="example", email="test@example.org", pw_bcrypt="test"))
            db.add(UserStatistics(user_id=10, mode=mode, pp=99.5))
            db.add(
                Beatmap(
                    id=5,
                    beatmapset_id=1,
                    user_id=10,
                    mode=mode,
                    total_length=10,
                    version="test",
                    url="test",
                    last_updated=now,
                    beatmap_status=BeatmapRankStatus.RANKED,
                    checksum="current",
                )
            )
            for sid, pp, checksum, passed in (
                (1, 99.5, "current", True),
                (2, 80, "current", True),
                (3, 300, "old", True),
                (4, 400, "current", False),
            ):
                db.add(
                    Score(
                        id=sid,
                        room_id=12 if sid == 1 else None,
                        playlist_item_id=2 if sid == 1 else None,
                        user_id=10,
                        beatmap_id=5,
                        gamemode=mode,
                        map_md5=checksum,
                        ranked=sid != 2,
                        processed=True,
                        passed=passed,
                        pp=pp,
                        rank=Rank.A,
                        type="lazer",
                        accuracy=0.95,
                        ended_at=now,
                        started_at=now,
                        has_replay=False,
                        max_combo=1,
                        mods=[],
                        n300=1,
                        n100=0,
                        n50=0,
                        nmiss=0,
                        ngeki=0,
                        nkatu=0,
                    )
                )
            db.add(BestScore(user_id=10, score_id=1, beatmap_id=5, gamemode=mode, pp=99.5, acc=0.95))
            db.add(PlaylistBestScore(user_id=10, score_id=1, room_id=12, playlist_id=2, attempts=1))
            db.add(ItemAttemptsCount(user_id=10, room_id=12, pp=99.5, attempts=1))
            db.commit()
            session = AsyncMock()
            session.get.side_effect = db.get
            session.exec.side_effect = db.exec
            session.add = db.add
            session.delete.side_effect = db.delete
            session.flush.side_effect = db.flush
            session.rollback.side_effect = db.rollback
            session.commit.side_effect = db.commit
            storage: dict[str, str] = {}
            redis = mock_redis(storage)
            with (
                patch.object(recalculate_failed_score, "with_db") as with_db,
                patch.object(recalculate_failed_score, "get_user_cache_service", return_value=UserCacheService(redis)),
                patch.object(
                    recalculate_failed_score, "get_ranking_cache_service", return_value=RankingCacheService(redis)
                ),
                patch.object(recalculate_failed_score, "get_redis", return_value=redis),
                patch.object(recalculate_failed_score, "get_fetcher", new=AsyncMock()),
                patch.object(recalculate_failed_score, "pre_fetch_and_calculate_pp") as calculate,
            ):
                with_db.return_value.__aenter__.return_value = session
                for pp, expected_id, expected_pp in ((250, 1, 250), (50, 2, 80), (120, 1, 120)):
                    unaffected = {
                        "user:100": "other",
                        "v1_user:100": "other",
                        "ranking:taiko:performance:page:1": "other",
                        "ranking:stats:taiko:score:JP": "other",
                    }
                    storage.update(unaffected)
                    for key in (
                        "user:10",
                        "user:10:card",
                        "user:10:ruleset:osu",
                        "v1_user:10:ruleset:osu",
                        "user:10:scores:best:limit:100",
                        "ranking:osu:performance:page:1",
                        "ranking:stats:osu:performance:JP",
                        "ranking:osu:score:page:1",
                        "ranking:osu:score:JP:page:2",
                        "ranking:stats:osu:score",
                        "ranking:stats:osu:score:JP",
                        "country_ranking:stats:osu",
                        "team_ranking:osu:page:1",
                        "country_ranking:osu:performance:page:1",
                        "country_ranking:osu:score:page:1",
                        "team_ranking:osu:performance:page:1",
                        "team_ranking:osu:score:page:1",
                        "top_scores:osu:page:1",
                    ):
                        storage[key] = "stale"
                    redis.lpop.side_effect = [["1"], []]
                    calculate.return_value = (pp, True)
                    await recalculate_failed_score.recalculate_failed_score()
                    assert storage == unaffected
                    best = db.exec(select(BestScore)).one()
                    assert (best.score_id, best.pp) == (expected_id, expected_pp)
                    assert db.exec(select(UserStatistics)).one().pp == expected_pp
                    assert db.exec(select(ItemAttemptsCount)).one().pp == pp
                    assert db.exec(select(Score).where(Score.id == 1)).one().pp == pp

    async def test_recalculation_requeues_batch_on_transaction_error(self):
        redis = AsyncMock()
        redis.lpop.return_value = ["11", "12"]
        session = AsyncMock()
        session.get.side_effect = RuntimeError("unavailable")
        with (
            patch.object(recalculate_failed_score, "with_db") as with_db,
            patch.object(recalculate_failed_score, "get_redis", return_value=redis),
            patch.object(recalculate_failed_score, "get_fetcher", new=AsyncMock()),
        ):
            with_db.return_value.__aenter__.return_value = session
            result = await asyncio.gather(recalculate_failed_score.recalculate_failed_score(), return_exceptions=True)
        assert isinstance(result[0], RuntimeError)
        redis.rpush.assert_awaited_once()
        assert set(redis.rpush.await_args.args[1:]) == {11, 12}

    async def test_score_job_handles_database_timestamps_on_processing_and_retry(self):
        now = datetime(2027, 1, 2, tzinfo=UTC)
        for stage, delay, attempts in (("achievements", 5, 0), ("statistics", 2, 1)):
            with self.subTest(stage=stage):
                job = ScoreProcessingJob(score_id=20, stage=stage, available_at=now.replace(tzinfo=None))
                session = AsyncMock()
                session.exec.return_value = Mock(first=Mock(return_value=10))
                session.add = Mock()
                score = Mock(user_id=10, processed=False, gamemode=GameMode.OSU)
                user = Mock(last_visit=None)
                session.get.side_effect = [job, score, user, None, job]
                with (
                    patch.object(score_processing, "with_db") as with_db,
                    patch.object(score_processing, "score_job_now", return_value=now),
                    patch.object(score_processing, "lock_user", new=AsyncMock()),
                    patch.object(score_processing, "get_redis"),
                    patch.object(score_processing, "logger"),
                ):
                    with_db.return_value.__aenter__.return_value = session
                    await score_processing.process_score_job(20, stage)
                assert job.available_at == now + timedelta(seconds=delay)
                assert job.attempts == attempts
                session.commit.assert_awaited_once()

    async def test_daily_rank_keeps_today_and_yesterday_distinct(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        tables = SQLModel.metadata.tables
        SQLModel.metadata.create_all(engine, tables=[tables["rank_history"], tables["rank_top"]])
        now = datetime(2026, 1, 1, tzinfo=UTC)
        today = now.date()
        yesterday = today - timedelta(days=1)
        with Session(engine) as db:
            db.add(RankHistory(user_id=10, mode=GameMode.OSU, rank=4, date=today))
            db.add(RankTop(id=1, user_id=10, mode=GameMode.OSU, rank=4, date=today))
            db.commit()
            session = AsyncMock()

            def execute(query):
                if query.column_descriptions[0]["expr"] is UserStatistics:
                    return [UserStatistics(user_id=10, mode=GameMode.OSU)]
                return db.exec(query)

            session.exec.side_effect = execute
            session.execute.side_effect = db.execute
            session.add = db.add
            session.commit.side_effect = db.commit
            with (
                patch.object(calculate_all_user_rank, "with_db") as with_db,
                patch.object(calculate_all_user_rank, "utcnow", return_value=now),
                patch.object(calculate_all_user_rank, "GameMode", [GameMode.OSU]),
            ):
                with_db.return_value.__aenter__.return_value = session
                await calculate_all_user_rank.calculate_user_rank()
                await calculate_all_user_rank.calculate_user_rank()
            history = db.exec(select(RankHistory)).all()
            assert {row.date: row.rank for row in history} == {today: 4, yesterday: 1}
            assert db.exec(select(RankTop)).one().date == yesterday

    async def test_full_cache_refresh_runs_each_query_sequentially(self):
        redis = mock_redis({})
        session = AsyncMock()
        cache = RankingCacheService(redis)
        active = False
        overlap = False
        regional_snapshots = []
        refresh_country = cache.refresh_country_ranking_cache

        async def check_snapshot(db, mode):
            regional_snapshots.append(db.rollback.await_count)
            await refresh_country(db, mode)

        async def execute(query):
            nonlocal active, overlap
            overlap |= active
            active = True
            await asyncio.sleep(0)
            active = False
            if len(query.column_descriptions) == 2:
                return Mock(all=Mock(return_value=[("US", 1)]))
            return Mock(one=Mock(return_value=0), all=Mock(return_value=[]))

        session.exec.side_effect = execute
        with (
            patch.object(settings, "ranking_cache_max_pages", 1),
            patch.object(settings, "top_score_cache_max_pages", 1),
            patch.object(cache, "refresh_country_ranking_cache", side_effect=check_snapshot),
        ):
            await cache.refresh_all_rankings(session)
        assert regional_snapshots == [1, 2, 3, 4, 5]
        keys = {call.args[0] for call in redis.set.await_args_list}
        for mode in (GameMode.OSU, GameMode.TAIKO, GameMode.FRUITS, GameMode.MANIA, GameMode.OSURX):
            for sort in ("performance", "score"):
                assert f"ranking:stats:{mode}:{sort}" in keys
                assert f"ranking:stats:{mode}:{sort}:US" in keys
            assert f"country_ranking:stats:{mode}" in keys
            assert f"top_scores:{mode}:page:1" in keys
        assert not overlap
