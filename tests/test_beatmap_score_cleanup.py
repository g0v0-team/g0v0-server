from contextlib import asynccontextmanager
from functools import partialmethod
from typing import cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, call, patch

from pydantic_settings import BaseSettings
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.config import OldScoreProcessingMode, settings
    from app.database import Beatmap
    from app.models.beatmap import BeatmapRankStatus
    from app.service.beatmapset_update_service import (
        BeatmapChangeType,
        BeatmapsetUpdateService,
        ChangedBeatmap,
        EnsuredBeatmap,
        _lock_beatmap_for_score_cleanup,
    )


class TestBeatmapScoreCleanup(IsolatedAsyncioTestCase):
    async def test_cleanup_restarts_in_user_order_if_score_owner_arrives(self):
        session = AsyncMock(spec=AsyncSession)
        beatmap = Mock(spec=Beatmap)
        session.get.return_value = beatmap
        results = [Mock(), Mock(), Mock()]
        results[0].all.return_value = [3, 1]
        results[1].all.return_value = [1, 2, 3]
        results[2].all.return_value = [1, 2, 3]
        session.exec.side_effect = results
        trace = Mock()
        trace.attach_mock(session.rollback, "rollback")
        trace.attach_mock(session.get, "map_lock")

        with patch("app.service.beatmapset_update_service.lock_user", new_callable=AsyncMock) as lock:
            trace.attach_mock(lock, "user_lock")
            assert await _lock_beatmap_for_score_cleanup(session, 7) is beatmap
            assert lock.await_args_list == [
                call(session, 1),
                call(session, 3),
                call(session, 1),
                call(session, 2),
                call(session, 3),
            ]

        assert session.rollback.await_args_list == [call(), call()]
        assert session.get.await_args_list == [
            call(Beatmap, 7, with_for_update=True, populate_existing=True),
            call(Beatmap, 7, with_for_update=True, populate_existing=True),
        ]
        assert session.exec.await_count == 3
        assert trace.mock_calls == [
            call.rollback(),
            call.user_lock(session, 1),
            call.user_lock(session, 3),
            call.map_lock(Beatmap, 7, with_for_update=True, populate_existing=True),
            call.rollback(),
            call.user_lock(session, 1),
            call.user_lock(session, 2),
            call.user_lock(session, 3),
            call.map_lock(Beatmap, 7, with_for_update=True, populate_existing=True),
        ]

    async def test_replay_storage_failure_does_not_prevent_commit_or_other_cleanup(self):
        session = AsyncMock(spec=AsyncSession)
        storage = AsyncMock()
        cache = AsyncMock()
        beatmap = Mock(spec=Beatmap)
        beatmap.checksum = "old"
        beatmap.deleted_at = None
        beatmap.beatmap_status = BeatmapRankStatus.PENDING
        beatmap.id = 1
        existing_scores = [
            Mock(replay_filename="old-a.osr", delete=AsyncMock()),
            Mock(replay_filename="old-b.osr", delete=AsyncMock()),
        ]
        session.exec.return_value = Mock()
        session.exec.return_value.all.return_value = existing_scores
        trace = Mock()
        trace.attach_mock(session.flush, "flush")
        trace.attach_mock(session.commit, "commit")
        trace.attach_mock(existing_scores[0].delete, "delete_a")
        trace.attach_mock(existing_scores[1].delete, "delete_b")
        trace.attach_mock(storage.delete_file, "delete_file")
        executed: list[str] = []

        def record_execution(name: str):
            async def execute(*_args, **_kwargs):
                executed.append(name)

            return execute

        async def delete_file(filename: str):
            executed.append(filename)
            if filename == "old-a.osr":
                raise OSError("unavailable")

        session.flush.side_effect = record_execution("flush")
        existing_scores[0].delete.side_effect = record_execution("delete_a")
        existing_scores[1].delete.side_effect = record_execution("delete_b")
        session.commit.side_effect = record_execution("commit")
        storage.delete_file.side_effect = delete_file

        @asynccontextmanager
        async def fake_db():
            yield session

        with (
            patch("app.service.beatmapset_update_service.with_db", fake_db),
            patch("app.service.beatmapset_update_service._lock_beatmap_for_score_cleanup", return_value=beatmap),
            patch("app.service.beatmapset_update_service.get_storage_service", return_value=storage),
            patch(
                "app.service.beatmapset_update_service._reconcile_status_change", new_callable=AsyncMock
            ) as reconcile,
            patch("app.service.beatmapset_update_service.get_beatmapset_cache_service", return_value=cache),
            patch.object(settings, "enable_all_beatmap_pp", False),
            patch.object(settings, "old_score_processing_mode", OldScoreProcessingMode.STRICT),
            patch.object(Beatmap, "from_resp_no_save", return_value=beatmap),
        ):
            service = BeatmapsetUpdateService(Mock())
            await service._process_changed_beatmaps(
                [ChangedBeatmap(1, BeatmapChangeType.MAP_UPDATED)],
                [cast(EnsuredBeatmap, {"id": 1, "beatmapset_id": 2})],
            )

        assert trace.mock_calls == [
            call.flush(),
            call.delete_a(session, storage, delete_replay=False),
            call.delete_b(session, storage, delete_replay=False),
            call.flush(),
            call.commit(),
            call.delete_file("old-a.osr"),
            call.delete_file("old-b.osr"),
        ]
        assert session.flush.await_args_list == [call(), call()]
        reconcile.assert_awaited_once()
        existing_scores[0].delete.assert_awaited_once_with(session, storage, delete_replay=False)
        existing_scores[1].delete.assert_awaited_once_with(session, storage, delete_replay=False)
        session.commit.assert_awaited_once_with()
        assert storage.delete_file.await_args_list == [call("old-a.osr"), call("old-b.osr")]
        assert executed == ["flush", "delete_a", "delete_b", "flush", "commit", "old-a.osr", "old-b.osr"]
        cache.invalidate_beatmap_lookup_cache.assert_awaited_once_with(1)
