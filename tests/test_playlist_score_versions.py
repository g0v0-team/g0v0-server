from functools import partialmethod
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from pydantic_settings import BaseSettings
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database import Playlist
    from app.database.room import APIUploadedRoom
    from app.models.error import RequestError
    from app.models.mods import API_MODS, init_mods
    from app.models.playlist import PlaylistItem, WinCondition
    from app.models.room import MatchType, QueueMode, RoomCategory, RoomStatus
    from app.router.lio import _coerce_playlist_item, _validate_playlist_items
    from app.service.room import add_playlists_to_room, create_playlist_room, create_playlist_room_from_api


class TestPlaylistScoreVersions(IsolatedAsyncioTestCase):
    def setUp(self):
        init_mods()

    def test_scoring_versions_are_not_advertised_as_free_mods(self):
        for version in ("SV1", "SV2"):
            with self.subTest(version=version):
                mod = API_MODS[0][version]
                assert mod["UserPlayable"]
                assert mod["ValidForMultiplayer"]
                assert not mod["ValidForMultiplayerAsFreeMod"]

    async def test_room_item_creation_and_update_reject_mixed_scoring_versions(self):
        for required, allowed, condition, valid in (
            ([], ["SV1"], None, False),
            ([], ["SV2"], WinCondition.SCORE, False),
            (["SV1"], ["SV2"], WinCondition.SCORE, False),
            (["SV1"], ["HD"], WinCondition.SCORE, True),
            (["SV2"], ["HD"], WinCondition.SCORE, True),
            ([], ["HD"], WinCondition.SCORE, True),
            ([], ["SV1"], WinCondition.ACCURACY, True),
        ):
            with self.subTest(required=required, allowed=allowed, condition=condition):
                item = PlaylistItem(
                    id=1,
                    owner_id=1,
                    beatmap_id=2,
                    ruleset_id=0,
                    required_mods=[{"acronym": mod} for mod in required],
                    allowed_mods=[{"acronym": mod} for mod in allowed],
                    win_condition=condition,
                )
                if valid:
                    db_item = await Playlist.from_model(item, 1)
                    assert db_item.required_mods == item.required_mods
                    assert db_item.allowed_mods == item.allowed_mods
                    _validate_playlist_items([_coerce_playlist_item(item.model_dump(), 0, 1)])
                    session = AsyncMock(spec=AsyncSession)
                    session.exec.return_value = Mock()
                    session.exec.return_value.first.return_value = db_item
                    await Playlist.update(item, 1, session)
                    session.commit.assert_awaited_once()
                else:
                    session = AsyncMock(spec=AsyncSession)
                    with self.assertRaises(RequestError):  # noqa: PT027
                        await Playlist.from_model(item, 1)
                    with self.assertRaises(RequestError):  # noqa: PT027
                        await Playlist.update(item, 1, session)
                    session.exec.assert_not_awaited()
                    with self.assertRaises(RequestError):  # noqa: PT027
                        _validate_playlist_items([_coerce_playlist_item(item.model_dump(), 0, 1)])

    async def test_playlist_room_rejects_bad_config_before_creating_room_or_importing_map(self):
        # Playlist rooms force the win condition to score (None), so validate that effective value.
        invalid = Playlist(
            room_id=0,
            owner_id=1,
            ruleset_id=0,
            beatmap_id=2,
            allowed_mods=[{"acronym": "SV1"}],
            win_condition=WinCondition.ACCURACY,
        )
        room = APIUploadedRoom(
            name="test",
            status=RoomStatus.IDLE,
            type=MatchType.PLAYLISTS,
            category=RoomCategory.NORMAL,
            queue_mode=QueueMode.HOST_ONLY,
            auto_skip=False,
            auto_start_duration=0,
            playlist=[invalid],
        )
        session = AsyncMock(spec=AsyncSession)
        for action in (
            lambda: create_playlist_room_from_api(session, room, 1),
            lambda: create_playlist_room(session, "test", 1, playlist=[invalid]),
            lambda: add_playlists_to_room(session, 1, [invalid], 1),
        ):
            with self.assertRaises(RequestError):  # noqa: PT027
                await action()
        session.exec.assert_not_awaited()
        session.commit.assert_not_awaited()
        session.add.assert_not_called()

    def test_lio_validates_numeric_string_win_condition_before_writing_items(self):
        item = {
            "beatmap_id": 2,
            "ruleset_id": 0,
            "freestyle": False,
            "required_mods": [],
            "allowed_mods": [{"acronym": "SV1"}],
            "win_condition": "0",
        }
        with self.assertRaises(RequestError):  # noqa: PT027
            _validate_playlist_items([_coerce_playlist_item(item, 0, 1)])
        item["win_condition"] = "1"
        _validate_playlist_items([_coerce_playlist_item(item, 0, 1)])
