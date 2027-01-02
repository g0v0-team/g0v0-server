from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partialmethod
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import col
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database import Beatmap, Playlist, PlaylistBestScore, Room, Score, ScoreProcessingJob, User
    from app.database.playlist_best_score import process_playlist_best_score, refresh_pp_playlist_best_score
    from app.models.beatmap import BeatmapRankStatus
    from app.models.playlist import WinCondition
    from app.models.room import RoomCategory
    from app.models.score import GameMode, Rank
    from app.router.v2.score import process_score_job


def score_fixture(
    score_id: int,
    total: int,
    accuracy: float,
    combo: int,
    *,
    passed: bool = True,
    versioned: bool = False,
    pp: float = 0,
    processed: bool = False,
) -> Score:
    return Score(
        id=score_id,
        user_id=1,
        room_id=2,
        playlist_item_id=3,
        beatmap_id=4,
        gamemode=GameMode.OSU,
        mods=[{"acronym": "SV1"}] if versioned else [],
        rank=Rank.A if passed else Rank.F,
        passed=passed,
        total_score=total,
        accuracy=accuracy,
        max_combo=combo,
        pp=pp,
        processed=processed,
        started_at=datetime.now(UTC),
        ended_at=datetime.now(UTC),
    )


def best_fixture(score: Score) -> PlaylistBestScore:
    best = PlaylistBestScore(
        room_id=2,
        playlist_id=3,
        user_id=1,
        score_id=score.id,
        total_score=score.total_score,
        attempts=1,
    )
    best.score = score
    return best


class TestPlaylistBestScores(IsolatedAsyncioTestCase):
    async def test_mixed_versions_select_the_item_metric_not_raw_total(self):
        for condition in (WinCondition.ACCURACY, WinCondition.COMBO):
            with self.subTest(condition=condition):
                standard = score_fixture(2, 1000000, 0.99, 500)
                versioned = score_fixture(3, 12000000, 0.80, 400, versioned=True)
                better = score_fixture(4, 900000, 1.0, 600)
                previous = best_fixture(standard)
                session = AsyncMock(spec=AsyncSession)
                session.exec.return_value = Mock()
                session.exec.return_value.first.return_value = previous
                await process_playlist_best_score(2, 3, 1, versioned, True, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (2, 1000000, 2)
                await process_playlist_best_score(2, 3, 1, better, True, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (4, 900000, 3)
                previous.score = better
                # A tied result ranks by the lower score ID, never raw total.
                tied = score_fixture(1, 800000, 1.0, 600)
                await process_playlist_best_score(2, 3, 1, tied, True, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (1, 800000, 4)
                previous.score = tied
                failed = score_fixture(5, 13000000, 1.0, 700, passed=False)
                await process_playlist_best_score(2, 3, 1, failed, True, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (1, 800000, 5)

    async def test_pass_replaces_failed_and_score_mode_retains_realtime_rule(self):
        for condition in (None, WinCondition.SCORE, WinCondition.ACCURACY, WinCondition.COMBO, WinCondition.PP):
            with self.subTest(condition=condition):
                failed = score_fixture(1, 1000000, 0.99, 600, passed=False)
                passed = score_fixture(2, 800000, 0.9, 500)
                previous = best_fixture(failed)
                session = AsyncMock(spec=AsyncSession)
                session.exec.return_value = Mock()
                session.exec.return_value.first.return_value = previous
                await process_playlist_best_score(2, 3, 1, passed, True, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (2, 800000, 2)
                previous.score = passed
                await process_playlist_best_score(2, 3, 1, failed, False, session, win_condition=condition)
                assert (previous.score_id, previous.total_score, previous.attempts) == (2, 800000, 3)
                if condition in (None, WinCondition.SCORE):
                    await process_playlist_best_score(2, 3, 1, failed, True, session, win_condition=condition)
                    assert (previous.score_id, previous.total_score, previous.attempts) == (1, 1000000, 4)

    async def test_pp_uses_finalized_scoped_scores_without_recounting_attempts(self):
        earlier = score_fixture(1, 800000, 0.99, 500)
        later = score_fixture(2, 1000000, 0.85, 400)
        failed = score_fixture(3, 1100000, 0.92, 550, passed=False)
        previous = best_fixture(earlier)
        session = AsyncMock(spec=AsyncSession)
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        with engine.connect() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE scores (id INTEGER, user_id INTEGER, room_id INTEGER, playlist_item_id INTEGER, "
                "processed BOOLEAN, passed BOOLEAN, pp REAL)"
            )
            scores = {s.id: s for s in (earlier, later, failed)}
            for s in scores.values():
                connection.exec_driver_sql(
                    "INSERT INTO scores VALUES (?, 1, 2, 3, ?, ?, ?)", (s.id, s.processed, s.passed, s.pp)
                )
            connection.exec_driver_sql(
                "INSERT INTO scores VALUES (4, 9, 2, 3, 1, 1, 900), (5, 1, 9, 3, 1, 1, 900), (6, 1, 2, 9, 1, 1, 900)"
            )

            async def execute(query):
                result = Mock()
                if query.column_descriptions[0]["entity"] is PlaylistBestScore:
                    previous.score = scores[previous.score_id]
                    result.first.return_value = previous
                else:
                    selected = connection.execute(query.with_only_columns(col(Score.id))).scalar_one_or_none()
                    result.first.return_value = scores.get(selected) if selected is not None else None
                return result

            session.exec.side_effect = execute
            await process_playlist_best_score(2, 3, 1, later, True, session, win_condition=WinCondition.PP)
            await process_playlist_best_score(2, 3, 1, failed, True, session, win_condition=WinCondition.PP)
            assert (previous.score_id, previous.attempts) == (1, 3)
            # A later play can finish its PP job before an earlier one.
            later.processed, later.pp = True, 0
            connection.exec_driver_sql("UPDATE scores SET processed=1, pp=0 WHERE id=2")
            await refresh_pp_playlist_best_score(2, 3, 1, True, session)
            assert (previous.score_id, previous.total_score, previous.attempts) == (2, 1000000, 3)
            later.pp = 120
            connection.exec_driver_sql("UPDATE scores SET pp=120 WHERE id=2")
            earlier.processed, earlier.pp = True, 120
            connection.exec_driver_sql("UPDATE scores SET processed=1, pp=120 WHERE id=1")
            await refresh_pp_playlist_best_score(2, 3, 1, True, session)
            assert (previous.score_id, previous.total_score, previous.attempts) == (1, 800000, 3)
            later.pp = 150
            connection.exec_driver_sql("UPDATE scores SET pp=150 WHERE id=2")
            failed.processed, failed.pp = True, 200
            connection.exec_driver_sql("UPDATE scores SET processed=1, pp=200 WHERE id=3")
            for _ in range(2):
                await refresh_pp_playlist_best_score(2, 3, 1, True, session)
                assert (previous.score_id, previous.total_score, previous.attempts) == (2, 1000000, 3)
            session.add.assert_not_called()

    async def test_statistics_job_refreshes_pp_best_before_room_aggregates(self):
        score = score_fixture(1, 800000, 0.99, 500)
        user = User(id=1)
        room = Room(id=2, category=RoomCategory.REALTIME)
        item = Playlist(id=3, room_id=2, win_condition=WinCondition.PP)
        beatmap = Beatmap(id=4, total_length=60, beatmap_status=BeatmapRankStatus.RANKED)
        job = ScoreProcessingJob(score_id=score.id, stage="statistics")
        session = AsyncMock(spec=AsyncSession)
        session.exec.return_value = Mock()
        session.exec.return_value.first.return_value = 1
        objects = {Score: score, ScoreProcessingJob: job, User: user, Room: room, Playlist: item, Beatmap: beatmap}
        session.get.side_effect = lambda model, *_args, **_kwargs: objects[model]
        events = []

        @asynccontextmanager
        async def fake_db():
            yield session

        async def process(*_args):
            score.processed, score.pp = True, 120
            events.append("processed")

        async def refresh(*_args):
            assert score.processed
            assert score.pp == 120
            events.append("pp_best")

        async def aggregate(*_args, **_kwargs):
            events.append("room_aggregate")

        with (
            patch("app.service.score_processing.with_db", fake_db),
            patch("app.service.score_processing.lock_user", new_callable=AsyncMock),
            patch("app.service.score_processing.get_redis", return_value=Mock()),
            patch("app.service.score_processing.get_fetcher", new_callable=AsyncMock),
            patch("app.service.score_processing.process_user", side_effect=process),
            patch("app.service.score_processing.refresh_pp_playlist_best_score", side_effect=refresh) as best,
            patch("app.service.score_processing.ItemAttemptsCount.get_or_create", side_effect=aggregate),
            patch("app.service.score_processing.bg_tasks.add_task"),
        ):
            await process_score_job(score.id, "statistics")
        best.assert_awaited_once_with(2, 3, 1, True, session)
        assert events == ["processed", "pp_best", "room_aggregate"]
        session.delete.assert_awaited_once_with(job)
        session.commit.assert_awaited_once_with()
