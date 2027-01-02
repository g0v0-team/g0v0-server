"""Exercise score accounting against committed ORM rows in a disposable database."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partialmethod
import json
from typing import cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from pydantic_settings import BaseSettings
from sqlalchemy import event
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.schema import CreateTable
from sqlmodel import SQLModel, select
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.config import OldScoreProcessingMode, settings
    from app.database import (
        Beatmap,
        Beatmapset,
        ItemAttemptsCount,
        PlaylistBestScore,
        Room,
        Score,
        TotalScoreBestScore,
        User,
        UserStatistics,
    )
    from app.database.playlist_best_score import process_playlist_best_score, refresh_pp_playlist_best_score
    from app.database.score import rebuild_score_statistics
    from app.models.beatmap import BeatmapRankStatus
    from app.models.playlist import WinCondition
    from app.models.room import MatchType, QueueMode, RoomCategory, RoomStatus
    from app.models.score import GameMode, Rank
    from app.service.beatmapset_update_service import (
        BeatmapChangeType,
        BeatmapsetUpdateService,
        ChangedBeatmap,
        EnsuredBeatmap,
    )
    from tests.test_score_versions import beatmap


class TestScoreAccountingDatabase(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = create_async_engine("sqlite+aiosqlite://")
        self.addAsyncCleanup(self.engine.dispose)

        @event.listens_for(self.engine.sync_engine, "connect")
        def configure(connection, _record):
            # SQLite has JSON support but not MySQL's wildcard path or JSON_CONTAINS.
            connection.create_function(
                "json_extract", 2, lambda value, _path: json.dumps([mod["acronym"] for mod in json.loads(value)])
            )
            connection.create_function(
                "json_contains", 2, lambda value, requested: set(json.loads(requested)) <= set(json.loads(value))
            )
            connection.create_function("json_length", 1, lambda value: len(json.loads(value)))
            connection.execute("PRAGMA foreign_keys=ON")

        async with self.engine.begin() as connection:
            # Create the actual ORM tables, excluding MySQL-only expression indexes.
            for table in SQLModel.metadata.sorted_tables:
                await connection.execute(CreateTable(table))
        self.session = AsyncSession(self.engine, expire_on_commit=False)
        self.addAsyncCleanup(self.session.close)
        self.map = beatmap()
        self.session.add_all(
            [
                User(id=1, username="test", email="test@example.org", pw_bcrypt="fixture"),
                Beatmapset(
                    id=1,
                    artist="artist",
                    artist_unicode="artist",
                    covers=None,
                    creator="test",
                    preview_url="",
                    title="map",
                    title_unicode="map",
                    user_id=1,
                    video=False,
                    last_updated=datetime.now(UTC),
                    submitted_date=datetime.now(UTC),
                ),
            ]
        )
        await self.session.flush()
        self.session.add(self.map)
        await self.session.commit()
        self.storage = AsyncMock()
        self.cache = AsyncMock()

    def play(
        self,
        score_id: int,
        total: int,
        rank: Rank,
        *,
        mods: list[str] | None = None,
        processed: bool = True,
        room_id: int | None = None,
        checksum: str = "a" * 32,
    ) -> Score:
        return Score(
            id=score_id,
            user_id=1,
            beatmap_id=self.map.id,
            gamemode=GameMode.OSU,
            mods=[{"acronym": m} for m in (mods or [])],
            rank=rank,
            passed=True,
            total_score=total,
            accuracy=0.99,
            max_combo=100,
            started_at=datetime.now(UTC),
            ended_at=datetime.now(UTC),
            type="solo_score",
            has_replay=True,
            n300=1,
            n100=0,
            n50=0,
            nmiss=0,
            ngeki=0,
            nkatu=0,
            map_md5=checksum,
            processed=processed,
            room_id=room_id,
            playlist_item_id=3 if room_id is not None else None,
        )

    async def seed(self, scores: list[Score], bests: list[Score]):
        self.session.add_all(scores)
        await self.session.flush()
        for score in scores:
            await score.awaitable_attrs.beatmap
        statistics = UserStatistics(user_id=1, mode=GameMode.OSU)
        rebuild_score_statistics(statistics, scores)
        self.session.add(statistics)
        self.session.add_all([score.to_total_best() for score in bests])
        await self.session.commit()
        self.session.expunge_all()

    async def assert_accounting(self, *, total: int, ranked: int, grades: tuple[int, int, int], ids: set[int]):
        self.session.expunge_all()
        stats = await self.session.get(UserStatistics, (1, GameMode.OSU))
        assert stats is not None
        assert (stats.total_score, stats.ranked_score) == (total, ranked)
        assert (stats.grade_s, stats.grade_sh, stats.grade_a) == grades
        assert {row.score_id for row in (await self.session.exec(select(TotalScoreBestScore))).all()} == ids

    async def test_deleting_retained_bests_only_changes_the_winning_grade(self):
        standard = self.play(1, 900000, Rank.S)
        replacement = self.play(2, 800000, Rank.A)
        hidden = self.play(3, 950000, Rank.SH, mods=["HD"])
        legacy = self.play(4, 12000000, Rank.A, mods=["SV1"])
        await self.seed([standard, replacement, hidden, legacy], [standard, hidden, legacy])
        for score_id, total, ranked, grades, best_ids in (
            (1, 1750000, 950000, (0, 1, 0), {2, 3, 4}),
            (4, 1750000, 950000, (0, 1, 0), {2, 3}),
            (3, 800000, 800000, (0, 0, 1), {2}),
            (2, 0, 0, (0, 0, 0), set()),
        ):
            score = await self.session.get(Score, score_id)
            assert score is not None
            await score.delete(self.session, self.storage)
            await self.session.commit()
            await self.assert_accounting(total=total, ranked=ranked, grades=grades, ids=best_ids)
            assert await self.session.get(Score, score_id) is None
        assert self.storage.delete_file.await_count == 4

    async def test_checksum_revert_rebuilds_current_revision_without_double_subtraction(self):
        self.map.beatmap_status = BeatmapRankStatus.PENDING
        score = self.play(1, 900000, Rank.S)
        with (
            patch.object(settings, "enable_all_beatmap_pp", True),
            patch.object(settings, "enable_all_beatmap_leaderboard", True),
            patch.object(settings, "old_score_processing_mode", OldScoreProcessingMode.NORMAL),
        ):
            await self.seed([score], [score])

            @asynccontextmanager
            async def database():
                yield self.session

            with (
                patch("app.service.beatmapset_update_service.with_db", database),
                patch("app.service.beatmapset_update_service.get_storage_service", return_value=self.storage),
                patch("app.service.beatmapset_update_service.get_beatmapset_cache_service", return_value=self.cache),
                patch("app.service.beatmapset_update_service.get_redis", return_value=Mock()),
                patch.object(Beatmap, "from_resp_no_save") as convert,
            ):
                for checksum, ranked, grades, ids in (
                    ("b" * 32, 0, (0, 0, 0), set()),
                    ("a" * 32, 900000, (1, 0, 0), {1}),
                    ("c" * 32, 0, (0, 0, 0), set()),
                ):
                    updated = beatmap()
                    updated.beatmap_status = BeatmapRankStatus.PENDING
                    updated.checksum = checksum
                    convert.return_value = updated
                    await BeatmapsetUpdateService(Mock())._process_changed_beatmaps(
                        [ChangedBeatmap(1, BeatmapChangeType.MAP_UPDATED)],
                        [cast(EnsuredBeatmap, {"id": 1, "beatmapset_id": 1})],
                    )
                    await self.assert_accounting(total=900000, ranked=ranked, grades=grades, ids=ids)
                    assert await self.session.get(Score, 1) is not None
                    stats = await self.session.get(UserStatistics, (1, GameMode.OSU))
                    assert stats is not None
                    assert stats.maximum_combo == (100 if ranked else 0)
        self.storage.delete_file.assert_not_awaited()

    async def test_strict_revision_cleanup_removes_old_scores_and_preserves_new_revision(self):
        old = self.play(1, 900000, Rank.S)
        current = self.play(2, 800000, Rank.A, checksum="b" * 32)
        await self.seed([old, current], [old])

        @asynccontextmanager
        async def database():
            yield self.session

        updated = beatmap()
        updated.checksum = "b" * 32
        with (
            patch.object(settings, "old_score_processing_mode", OldScoreProcessingMode.STRICT),
            patch("app.service.beatmapset_update_service.with_db", database),
            patch("app.service.beatmapset_update_service.get_storage_service", return_value=self.storage),
            patch("app.service.beatmapset_update_service.get_beatmapset_cache_service", return_value=self.cache),
            patch("app.service.beatmapset_update_service.get_redis", return_value=Mock()),
            patch.object(Beatmap, "from_resp_no_save", return_value=updated),
        ):
            await BeatmapsetUpdateService(Mock())._process_changed_beatmaps(
                [ChangedBeatmap(1, BeatmapChangeType.MAP_UPDATED)],
                [cast(EnsuredBeatmap, {"id": 1, "beatmapset_id": 1})],
            )
        await self.assert_accounting(total=800000, ranked=800000, grades=(0, 0, 1), ids={2})
        assert await self.session.get(Score, 1) is None
        assert await self.session.get(Score, 2) is not None
        self.storage.delete_file.assert_awaited_once_with(old.replay_filename)

    async def test_pp_best_is_recreated_from_surviving_attempts_after_deletion(self):
        self.session.add(
            Room(
                id=2,
                name="test",
                category=RoomCategory.REALTIME,
                status=RoomStatus.IDLE,
                type=MatchType.HEAD_TO_HEAD,
                queue_mode=QueueMode.HOST_ONLY,
                auto_skip=False,
                auto_start_duration=0,
                host_id=1,
            )
        )
        await self.session.flush()
        first = self.play(1, 800000, Rank.S, processed=False, room_id=2)
        later = self.play(2, 1000000, Rank.S, processed=False, room_id=2)
        pending = self.play(3, 900000, Rank.S, processed=False, room_id=2)
        self.session.add_all([first, later, pending])
        await self.session.flush()
        for score in (first, later, pending):
            await process_playlist_best_score(2, 3, 1, score, True, self.session, win_condition=WinCondition.PP)
        await self.session.commit()
        self.session.expunge_all()
        first = await self.session.get(Score, 1)
        assert first is not None
        await first.delete(self.session, self.storage)
        await self.session.commit()
        assert not (await self.session.exec(select(PlaylistBestScore))).all()
        later = await self.session.get(Score, 2)
        assert later is not None
        later.processed, later.pp = True, 120
        await refresh_pp_playlist_best_score(2, 3, 1, True, self.session)
        await ItemAttemptsCount.get_or_create(2, 1, self.session, include_failed=True)
        await self.session.commit()
        self.session.expunge_all()
        best = (await self.session.exec(select(PlaylistBestScore))).one()
        aggregate = (await self.session.exec(select(ItemAttemptsCount))).one()
        assert (best.score_id, best.attempts, best.total_score) == (2, 2, 1000000)
        assert (aggregate.attempts, aggregate.completed, aggregate.pp, aggregate.total_score) == (2, 1, 120, 1000000)
        pending = await self.session.get(Score, 3)
        assert pending is not None
        pending.processed, pending.pp = True, 150
        await refresh_pp_playlist_best_score(2, 3, 1, True, self.session)
        await ItemAttemptsCount.get_or_create(2, 1, self.session, include_failed=True)
        await self.session.commit()
        self.session.expunge_all()
        best = (await self.session.exec(select(PlaylistBestScore))).one()
        aggregate = (await self.session.exec(select(ItemAttemptsCount))).one()
        assert (best.score_id, best.attempts, best.total_score) == (3, 2, 900000)
        assert (aggregate.attempts, aggregate.completed, aggregate.pp, aggregate.total_score) == (2, 1, 150, 900000)
