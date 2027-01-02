"""Multiplayer room service.

Provides functionality for creating and managing playlist rooms.
"""

from datetime import timedelta

from app.database.beatmap import Beatmap
from app.database.chat import ChannelType, ChatChannel
from app.database.playlists import Playlist
from app.database.room import APIUploadedRoom, Room
from app.dependencies.fetcher import get_fetcher
from app.helpers import utcnow
from app.models.error import ErrorType, RequestError
from app.models.playlist import validate_playlist_score_versions
from app.models.room import MatchType, QueueMode, RoomCategory, RoomSource, RoomStatus

from sqlalchemy import exists
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession


def _validate_playlist_room_versions(playlist: list[Playlist]) -> None:
    # Playlist rooms store no explicit win condition, i.e. score-based ranking.
    for item in playlist:
        validate_playlist_score_versions(item.required_mods, item.allowed_mods, None)


async def create_playlist_room_from_api(session: AsyncSession, room: APIUploadedRoom, host_id: int) -> Room:
    """Create a playlist room from API-uploaded room data.

    Args:
        session: Database session.
        room: API-uploaded room data.
        host_id: Host user ID.

    Returns:
        The created Room object.
    """
    if room.category != RoomCategory.NORMAL or room.type != MatchType.PLAYLISTS:
        raise RequestError(ErrorType.INVALID_REQUEST)
    _validate_playlist_room_versions(room.playlist)
    db_room = Room.model_validate({"host_id": host_id, **room.model_dump(exclude={"playlist", "channel_id"})})
    db_room.participant_count = 0
    db_room.source = RoomSource.LAZER
    db_room.starts_at = utcnow()
    db_room.ends_at = db_room.starts_at + timedelta(minutes=db_room.duration if db_room.duration is not None else 0)
    session.add(db_room)
    await session.commit()
    await session.refresh(db_room)

    channel = ChatChannel(
        channel_name=f"room_{db_room.id}",
        description="Playlist room",
        type=ChannelType.MULTIPLAYER,
    )
    session.add(channel)
    await session.commit()
    await session.refresh(channel)
    await session.refresh(db_room)
    db_room.channel_id = channel.channel_id

    await add_playlists_to_room(session, db_room.id, room.playlist, host_id)
    await session.refresh(db_room)
    return db_room


async def create_playlist_room(
    session: AsyncSession,
    name: str,
    host_id: int,
    category: RoomCategory = RoomCategory.NORMAL,
    duration: int = 30,
    max_attempts: int | None = None,
    playlist: list[Playlist] | None = None,
) -> Room:
    """Create a new playlist room.

    Args:
        session: Database session.
        name: Room name.
        host_id: Host user ID.
        category: Room category.
        duration: Room duration in minutes.
        max_attempts: Maximum attempts allowed.
        playlist: List of playlist items.

    Returns:
        The created Room object.
    """
    playlist = playlist or []
    _validate_playlist_room_versions(playlist)
    # An import can commit internally; resolve it before writing the room.
    await _ensure_playlist_beatmaps(session, playlist)
    starts_at = utcnow()
    db_room = Room(
        source=RoomSource.LAZER,
        name=name,
        category=category,
        duration=duration,
        starts_at=starts_at,
        ends_at=starts_at + timedelta(minutes=duration),
        participant_count=0,
        max_attempts=max_attempts,
        type=MatchType.PLAYLISTS,
        queue_mode=QueueMode.HOST_ONLY,
        auto_skip=False,
        auto_start_duration=0,
        status=RoomStatus.IDLE,
        host_id=host_id,
    )
    session.add(db_room)
    await session.flush()

    channel = ChatChannel(
        channel_name=f"room_{db_room.id}",
        description="Playlist room",
        type=ChannelType.MULTIPLAYER,
    )
    session.add(channel)
    await session.flush()
    db_room.channel_id = channel.channel_id

    await add_playlists_to_room(session, db_room.id, playlist, host_id, ensure_beatmaps=False)
    await session.refresh(db_room)
    return db_room


async def _ensure_playlist_beatmaps(session: AsyncSession, playlist: list[Playlist]) -> None:
    for beatmap_id in dict.fromkeys(item.beatmap_id for item in playlist):
        if not (await session.exec(select(exists().where(col(Beatmap.id) == beatmap_id)))).first():
            await Beatmap.get_or_fetch(session, await get_fetcher(), beatmap_id)


async def add_playlists_to_room(
    session: AsyncSession, room_id: int, playlist: list[Playlist], owner_id: int, *, ensure_beatmaps: bool = True
):
    """Add playlist items to a room.

    Args:
        session: Database session.
        room_id: Room ID.
        playlist: List of playlist items.
        owner_id: Owner user ID.
        ensure_beatmaps: Whether the beatmap metadata may still need importing.
    """
    _validate_playlist_room_versions(playlist)
    if ensure_beatmaps:
        await _ensure_playlist_beatmaps(session, playlist)
    for item in playlist:
        item.room_id = room_id
        item.owner_id = owner_id
        # Playlist room should not have win conditions.
        item.win_condition = None
        session.add(item)
    await session.commit()
