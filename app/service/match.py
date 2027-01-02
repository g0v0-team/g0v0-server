"""Multiplayer match query and transformation service for osu! API v2.

Bridges the unified multiplayer persistence schema (shared by both osu!stable
and osu!(lazer) realtime servers via ``rooms``, ``room_playlists``,
``room_participated_users``, ``multiplayer_events``, and ``scores``) to the
official osu! API v2 ``/api/v2/matches`` response format.
"""

import base64
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
import json
from typing import Any

from app.const import NEW_SCORE_FORMAT_VER
from app.database.beatmap import Beatmap, BeatmapDict, BeatmapModel
from app.database.multiplayer_event import MultiplayerEvent
from app.database.playlists import Playlist
from app.database.room import Room
from app.database.room_participated_user import RoomParticipatedUser
from app.database.score import Score, ScoreModel
from app.database.user import User, UserModel
from app.helpers import as_utc, utcnow
from app.models.error import ErrorType, RequestError
from app.models.match import (
    MatchesListingResp,
    MatchEvent,
    MatchEventDetail,
    MatchEventType,
    MatchGame,
    MatchInfo,
    MatchListParams,
    MatchResp,
    MatchScoreInfo,
    MatchScoringType,
    MatchSort,
    MatchTeamColor,
    MatchTeamType,
)
from app.models.playlist import WinCondition
from app.models.room import MatchType, RoomCategory, RoomSource, RoomStatus
from app.models.score import GameMode

from sqlalchemy.orm import noload, selectinload
from sqlalchemy.sql.elements import ColumnElement
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

DEFAULT_MATCHES_LIMIT = 50
MAX_MATCHES_LIMIT = 50

DEFAULT_EVENTS_LIMIT = 100
MAX_EVENTS_LIMIT = 101

_TERMINAL_GAME_EVENTS: tuple[str, ...] = ("game_completed", "game_aborted")

_EVENT_TYPE_MAP: dict[str, MatchEventType] = {
    "room_created": MatchEventType.MATCH_CREATED,
    "match-created": MatchEventType.MATCH_CREATED,
    "room_disbanded": MatchEventType.MATCH_DISBANDED,
    "match-disbanded": MatchEventType.MATCH_DISBANDED,
    "player_joined": MatchEventType.PLAYER_JOINED,
    "player-joined": MatchEventType.PLAYER_JOINED,
    "player_left": MatchEventType.PLAYER_LEFT,
    "player-left": MatchEventType.PLAYER_LEFT,
    "player_kicked": MatchEventType.PLAYER_KICKED,
    "player-kicked": MatchEventType.PLAYER_KICKED,
    "host_changed": MatchEventType.HOST_CHANGED,
    "host-changed": MatchEventType.HOST_CHANGED,
}


@dataclass(slots=True)
class _SyntheticEvent:
    """In-memory event descriptor used when a room has no ``multiplayer_events`` rows."""

    timestamp: datetime
    priority: int
    tie_key: int
    event_type: MatchEventType
    user_id: int | None = None
    playlist: Playlist | None = None
    next_game_start: datetime | None = None


def encode_match_cursor(match_id: int) -> tuple[dict[str, int], str]:
    """Encode a match ID into osu-web's ``cursor`` and ``cursor_string`` representation.

    Args:
        match_id: Last match ID of the current page.

    Returns:
        tuple[dict[str, int], str]: Cursor dictionary and URL-safe unpadded base64 cursor string.
    """
    cursor = {"match_id": match_id}
    raw = json.dumps(cursor, separators=(",", ":")).encode("utf-8")
    cursor_string = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return cursor, cursor_string


def decode_match_cursor(cursor_string: str | None, cursor_values: dict[str, str]) -> int | None:
    """Decode ``match_id`` from ``cursor_string`` or ``cursor[match_id]`` query parameters.

    Args:
        cursor_string: URL-safe base64 encoded JSON cursor, if supplied.
        cursor_values: Split ``cursor[...]`` query parameters, if supplied.

    Returns:
        int | None: Parsed match ID cursor, or ``None`` if absent or malformed.
    """
    if cursor_string:
        padded = f"{cursor_string}{'=' * (-len(cursor_string) % 4)}"
        try:
            decoded = json.loads(base64.urlsafe_b64decode(padded))
        except (ValueError, UnicodeDecodeError):
            decoded = None
        if isinstance(decoded, dict):
            raw_id = decoded.get("match_id")
            if raw_id is not None and not isinstance(raw_id, bool):
                try:
                    return int(raw_id)
                except (TypeError, ValueError):
                    return None

    raw_param = cursor_values.get("match_id")
    if raw_param is not None:
        try:
            return int(raw_param)
        except ValueError:
            return None

    return None


def _ensure_utc(value: datetime | None, fallback: datetime | None = None) -> datetime:
    """Normalize a timestamp to a timezone-aware UTC datetime."""
    if value is not None:
        return as_utc(value)
    if fallback is not None:
        return as_utc(fallback)
    return datetime.fromtimestamp(0, tz=UTC)


def _effective_room_end_time(room: Room, now: datetime) -> datetime | None:
    """Return the room's end time only when it has actually elapsed.

    Stable tournament rooms set ``ends_at`` in the future during their empty-room
    retention window while remaining active and joinable.
    """
    if room.ends_at is None:
        return None
    ended_at = as_utc(room.ends_at)
    return ended_at if ended_at <= now else None


def _room_to_match_info(room: Room, now: datetime) -> MatchInfo:
    """Convert a ``Room`` entity into an osu! API v2 ``MatchInfo``."""
    return MatchInfo(
        id=room.id,
        start_time=_ensure_utc(room.starts_at),
        end_time=_effective_room_end_time(room, now),
        name=room.name,
    )


def _resolve_ruleset_mode(ruleset_id: int) -> tuple[GameMode, int]:
    """Map a stored ruleset ID to a standard osu! API ``(mode, mode_int)`` pair."""
    try:
        mode = GameMode.from_int_extra(ruleset_id).to_base_ruleset()
        return mode, int(mode)
    except KeyError:
        return GameMode.OSU, 0


def _extract_mod_acronyms(mods: list[Any] | None, *, strip_stable_synthetic: bool = False) -> tuple[list[str], bool]:
    """Extract mod acronyms from stored JSON ``APIMod`` entries.

    Args:
        mods: Stored list of ``APIMod`` dictionaries or strings.
        strip_stable_synthetic: Whether to strip synthetic ``CL``/``SV2`` mods injected
            by ``g0v0.Server.Stable`` when persisting legacy playlist items.

    Returns:
        tuple[list[str], bool]: Cleaned list of mod acronyms and whether ScoreV2 was present.
    """
    acronyms: list[str] = []
    has_score_v2 = False
    for mod in mods or []:
        acronym: str | None = None
        if isinstance(mod, dict):
            raw = mod.get("acronym")
            if isinstance(raw, str):
                acronym = raw
        elif isinstance(mod, str):
            acronym = mod
        if not acronym:
            continue
        if acronym in {"SV2", "V2"}:
            has_score_v2 = True
            if strip_stable_synthetic:
                continue
        if strip_stable_synthetic and acronym == "CL":
            continue
        acronyms.append(acronym)
    return acronyms, has_score_v2


def _resolve_scoring_type(win_condition: WinCondition | int | None, *, has_score_v2: bool) -> MatchScoringType:
    """Resolve ``MatchScoringType`` from a playlist item's win condition and mods."""
    if has_score_v2:
        return MatchScoringType.SCOREV2
    if win_condition == WinCondition.ACCURACY:
        return MatchScoringType.ACCURACY
    if win_condition == WinCondition.COMBO:
        return MatchScoringType.COMBO
    return MatchScoringType.SCORE


def _resolve_team_type(room: Room, event_detail: dict[str, Any] | None) -> MatchTeamType:
    """Resolve ``MatchTeamType`` from a ``game_started`` event payload or room type."""
    raw_type = event_detail.get("room_type") if isinstance(event_detail, dict) else None
    value = str(raw_type or room.type.value).lower()
    if value in {"team_versus", "team-vs"}:
        return MatchTeamType.TEAM_VS
    if value in {"tag_team_vs", "tag-team-vs"}:
        return MatchTeamType.TAG_TEAM_VS
    if value in {"tag_coop", "tag-coop"}:
        return MatchTeamType.TAG_COOP
    return MatchTeamType.HEAD_TO_HEAD


def _resolve_player_team(
    user_id: int,
    team_type: MatchTeamType,
    event_detail: dict[str, Any] | None,
) -> MatchTeamColor:
    """Resolve a player's team color for a match game score."""
    if team_type not in {MatchTeamType.TEAM_VS, MatchTeamType.TAG_TEAM_VS}:
        return MatchTeamColor.NONE
    teams = event_detail.get("teams") if isinstance(event_detail, dict) else None
    if isinstance(teams, dict):
        raw_team = str(teams.get(str(user_id), "")).lower()
        if raw_team == "red":
            return MatchTeamColor.RED
        if raw_team == "blue":
            return MatchTeamColor.BLUE
    return MatchTeamColor.NONE


async def _format_match_score(
    session: AsyncSession,
    score: Score,
    *,
    api_version: int,
    slot: int,
    team: MatchTeamColor,
) -> dict[str, Any]:
    """Serialize a ``Score`` for ``MatchGame.scores`` with its ``match`` metadata."""
    match_meta = MatchScoreInfo(slot=slot, team=team, passed=bool(score.passed)).model_dump()

    if api_version >= NEW_SCORE_FORMAT_VER:
        score_dict = dict(
            await ScoreModel.transform(
                score,
                session=session,
                includes=["playlist_item_id", "room_id", "current_user_attributes"],
            )
        )
        if not score.processed:
            score_dict["pp"] = None
        score_dict["match"] = match_meta
        return score_dict

    beatmap = await score.awaitable_attrs.beatmap
    is_perfect = bool(beatmap is not None and beatmap.max_combo is not None and score.max_combo == beatmap.max_combo)
    base_mode = score.gamemode.to_base_ruleset()

    if base_mode == GameMode.FRUITS:
        count_100 = score.n100 or (score.nlarge_tick_hit or 0)
        count_50 = score.n50 or (score.nsmall_tick_hit or 0)
        count_katu = score.nkatu or (score.nsmall_tick_miss or 0)
    else:
        count_100 = score.n100
        count_50 = score.n50
        count_katu = score.nkatu or 0

    created_at = _ensure_utc(score.ended_at or score.started_at)
    return {
        "id": score.id,
        "best_id": None,
        "user_id": score.user_id,
        "accuracy": score.accuracy,
        "mods": [m["acronym"] for m in (score.mods or []) if isinstance(m, dict) and "acronym" in m],
        "score": score.total_score,
        "max_combo": score.max_combo,
        "perfect": is_perfect,
        "statistics": {
            "count_50": count_50,
            "count_100": count_100,
            "count_300": score.n300,
            "count_geki": score.ngeki or 0,
            "count_katu": count_katu,
            "count_miss": score.nmiss,
        },
        "passed": bool(score.passed),
        "pp": score.pp if score.processed else None,
        "rank": score.rank.value if hasattr(score.rank, "value") else str(score.rank),
        "created_at": created_at,
        "mode": base_mode,
        "mode_int": int(base_mode),
        "replay": bool(score.has_replay),
        "type": score.type,
        "match": match_meta,
    }


async def _build_match_game(
    session: AsyncSession,
    *,
    room: Room,
    game_id: int,
    playlist: Playlist | None,
    start_time: datetime,
    end_time: datetime | None,
    event_detail: dict[str, Any] | None,
    scores: list[Score],
    beatmap_map: dict[int, BeatmapDict],
    api_version: int,
    current_user: User | None,
) -> MatchGame:
    """Construct a ``MatchGame`` from playlist, beatmap, event detail, and round scores."""
    is_stable_room = room.source == RoomSource.STABLE.value

    if playlist is not None:
        beatmap_id = playlist.beatmap_id
        mode, mode_int = _resolve_ruleset_mode(playlist.ruleset_id)
        mod_acronyms, has_sv2 = _extract_mod_acronyms(
            playlist.required_mods,
            strip_stable_synthetic=is_stable_room,
        )
        scoring_type = _resolve_scoring_type(playlist.win_condition, has_score_v2=has_sv2)
    elif scores:
        first_score = scores[0]
        beatmap_id = first_score.beatmap_id
        base_mode = first_score.gamemode.to_base_ruleset()
        mode, mode_int = base_mode, int(base_mode)
        mod_acronyms, has_sv2 = [], False
        scoring_type = _resolve_scoring_type(None, has_score_v2=has_sv2)
    else:
        beatmap_id = 0
        mode, mode_int = GameMode.OSU, 0
        mod_acronyms = []
        scoring_type = MatchScoringType.SCORE

    team_type = _resolve_team_type(room, event_detail)
    beatmap_dict = beatmap_map.get(beatmap_id)
    if beatmap_dict is None and beatmap_id > 0:
        db_beatmap = await session.get(Beatmap, beatmap_id)
        if db_beatmap is not None:
            beatmap_dict = await BeatmapModel.transform(
                db_beatmap,
                session=session,
                user=current_user,
                includes=["beatmapset"],
            )
            beatmap_map[beatmap_id] = beatmap_dict

    formatted_scores: list[dict[str, Any]] = []
    for slot_idx, score in enumerate(scores):
        team = _resolve_player_team(score.user_id, team_type, event_detail)
        formatted_scores.append(
            await _format_match_score(
                session,
                score,
                api_version=api_version,
                slot=slot_idx,
                team=team,
            )
        )

    return MatchGame(
        beatmap_id=beatmap_id,
        id=game_id,
        start_time=start_time,
        end_time=end_time,
        match_id=room.id,
        mode=mode,
        mode_int=mode_int,
        scoring_type=scoring_type,
        team_type=team_type,
        mods=mod_acronyms,
        beatmap=dict(beatmap_dict) if beatmap_dict is not None else None,
        scores=formatted_scores,
    )


async def get_matches_listing(
    session: AsyncSession,
    *,
    limit: int = DEFAULT_MATCHES_LIMIT,
    sort: str | None = None,
    active: bool | None = None,
    cursor_match_id: int | None = None,
) -> MatchesListingResp:
    """List multiplayer matches across both Stable and Lazer Realtime rooms.

    Args:
        session: Database session.
        limit: Page size, clamped to ``1..50``.
        sort: ``id_desc`` (default) or ``id_asc``.
        active: Optional filter for active (``True``) or ended (``False``) matches.
        cursor_match_id: Decoded ``match_id`` cursor for keyset pagination.

    Returns:
        MatchesListingResp: Paginated list of matches and next-page cursor.
    """
    clamped_limit = max(1, min(limit, MAX_MATCHES_LIMIT))
    effective_sort = MatchSort.ID_ASC if sort == MatchSort.ID_ASC.value else MatchSort.ID_DESC
    now = utcnow()

    where_clauses: list[ColumnElement[bool]] = [
        col(Room.category) == RoomCategory.REALTIME,
        col(Room.type) != MatchType.MATCHMAKING,
    ]

    if active is True:
        where_clauses.append((col(Room.ends_at).is_(None)) | (col(Room.ends_at) > now))
    elif active is False:
        where_clauses.append((col(Room.ends_at).is_not(None)) & (col(Room.ends_at) <= now))

    if cursor_match_id is not None:
        if effective_sort == MatchSort.ID_DESC:
            where_clauses.append(col(Room.id) < cursor_match_id)
        else:
            where_clauses.append(col(Room.id) > cursor_match_id)

    order_col = col(Room.id).desc() if effective_sort == MatchSort.ID_DESC else col(Room.id).asc()
    stmt = (
        select(Room).options(noload(Room.playlist)).where(*where_clauses).order_by(order_col).limit(clamped_limit + 1)
    )
    rows = list((await session.exec(stmt)).all())

    has_more = len(rows) > clamped_limit
    page_rooms = rows[:clamped_limit]

    matches = [_room_to_match_info(room, now) for room in page_rooms]
    cursor: dict[str, int] | None = None
    cursor_string: str | None = None
    if has_more and page_rooms:
        cursor, cursor_string = encode_match_cursor(page_rooms[-1].id)

    return MatchesListingResp(
        matches=matches,
        params=MatchListParams(
            limit=clamped_limit,
            sort=effective_sort,
            active=active,
        ),
        cursor=cursor,
        cursor_string=cursor_string,
    )


async def _load_persisted_match_events(
    session: AsyncSession,
    *,
    room: Room,
    match_info: MatchInfo,
    first_event_id: int,
    latest_event_id: int,
    limit: int,
    after: int | None,
    before: int | None,
    api_version: int,
    current_user: User | None,
) -> tuple[list[MatchEvent], set[int], int | None]:
    """Load and transform persisted ``MultiplayerEvent`` rows for a room."""
    visible_filter = (
        col(MultiplayerEvent.room_id) == room.id,
        ~col(MultiplayerEvent.event_type).in_(_TERMINAL_GAME_EVENTS),
    )

    query = select(MultiplayerEvent).where(*visible_filter)
    reverse_order = after is None
    if after is not None:
        query = query.where(col(MultiplayerEvent.id) > after)
    if before is not None:
        query = query.where(col(MultiplayerEvent.id) < before)
    query = query.order_by(col(MultiplayerEvent.id).asc() if after is not None else col(MultiplayerEvent.id).desc())

    db_events = list((await session.exec(query.limit(limit))).all())
    if reverse_order:
        db_events.reverse()

    # Resolve current_game_id across the entire match when the match is still active.
    current_game_id: int | None = None
    if match_info.end_time is None:
        last_game_started = (
            await session.exec(
                select(MultiplayerEvent)
                .where(
                    MultiplayerEvent.room_id == room.id,
                    MultiplayerEvent.event_type == "game_started",
                )
                .order_by(col(MultiplayerEvent.id).desc())
                .limit(1)
            )
        ).first()
        if last_game_started is not None and last_game_started.playlist_item_id is not None:
            terminal_after = (
                await session.exec(
                    select(MultiplayerEvent.id)
                    .where(
                        MultiplayerEvent.room_id == room.id,
                        MultiplayerEvent.playlist_item_id == last_game_started.playlist_item_id,
                        col(MultiplayerEvent.event_type).in_(_TERMINAL_GAME_EVENTS),
                        col(MultiplayerEvent.id) > last_game_started.id,
                    )
                    .limit(1)
                )
            ).first()
            if terminal_after is None:
                current_game_id = last_game_started.playlist_item_id

    playlist_ids = {
        ev.playlist_item_id for ev in db_events if ev.playlist_item_id is not None and ev.event_type == "game_started"
    }

    playlists_by_id: dict[int, Playlist] = {}
    beatmaps_by_id: dict[int, BeatmapDict] = {}
    scores_by_playlist: dict[int, list[Score]] = defaultdict(list)
    game_lifecycle_by_playlist: dict[int, list[MultiplayerEvent]] = defaultdict(list)

    if playlist_ids:
        playlists = (
            (
                await session.exec(
                    select(Playlist).where(
                        Playlist.room_id == room.id,
                        col(Playlist.id).in_(playlist_ids),
                    )
                )
            )
            .unique()
            .all()
        )
        beatmap_ids: set[int] = set()
        for pl in playlists:
            playlists_by_id[pl.id] = pl
            beatmap_ids.add(pl.beatmap_id)

        lifecycle_events = (
            await session.exec(
                select(MultiplayerEvent)
                .where(
                    MultiplayerEvent.room_id == room.id,
                    col(MultiplayerEvent.playlist_item_id).in_(playlist_ids),
                    col(MultiplayerEvent.event_type).in_(("game_started", *_TERMINAL_GAME_EVENTS)),
                )
                .order_by(col(MultiplayerEvent.id).asc())
            )
        ).all()
        for le in lifecycle_events:
            if le.playlist_item_id is not None:
                game_lifecycle_by_playlist[le.playlist_item_id].append(le)

        scores = (
            await session.exec(
                select(Score)
                .options(selectinload(Score.beatmap))
                .where(
                    Score.room_id == room.id,
                    col(Score.playlist_item_id).in_(playlist_ids),
                )
                .order_by(col(Score.id).asc())
            )
        ).all()
        for sc in scores:
            if sc.playlist_item_id is not None:
                scores_by_playlist[sc.playlist_item_id].append(sc)
                beatmap_ids.add(sc.beatmap_id)

        if beatmap_ids:
            db_beatmaps = (await session.exec(select(Beatmap).where(col(Beatmap.id).in_(beatmap_ids)))).unique().all()
            for bm in db_beatmaps:
                beatmaps_by_id[bm.id] = await BeatmapModel.transform(
                    bm,
                    session=session,
                    user=current_user,
                    includes=["beatmapset"],
                )

    match_name_text = room.name or f"Room {room.id}"
    events_out: list[MatchEvent] = []
    user_ids: set[int] = set()

    for ev in db_events:
        timestamp = _ensure_utc(ev.created_at, match_info.start_time)
        if ev.user_id is not None:
            user_ids.add(ev.user_id)

        if ev.event_type == "game_started" and ev.playlist_item_id is not None:
            pl_id = ev.playlist_item_id
            playlist = playlists_by_id.get(pl_id)
            round_scores = scores_by_playlist.get(pl_id, [])
            for sc in round_scores:
                user_ids.add(sc.user_id)

            # Match this game_started event with its subsequent game_completed / game_aborted event.
            end_time: datetime | None = None
            for candidate in game_lifecycle_by_playlist.get(pl_id, []):
                if candidate.id <= ev.id:
                    continue
                if candidate.event_type == "game_started":
                    end_time = _ensure_utc(candidate.created_at, timestamp)
                    break
                if candidate.event_type in _TERMINAL_GAME_EVENTS:
                    end_time = _ensure_utc(candidate.created_at, timestamp)
                    break

            if end_time is None and match_info.end_time is not None:
                if round_scores:
                    latest_score_end = max(_ensure_utc(s.ended_at, timestamp) for s in round_scores)
                    end_time = max(timestamp, latest_score_end)
                else:
                    end_time = max(timestamp, match_info.end_time)

            game = await _build_match_game(
                session,
                room=room,
                game_id=pl_id,
                playlist=playlist,
                start_time=timestamp,
                end_time=end_time,
                event_detail=ev.event_detail if isinstance(ev.event_detail, dict) else None,
                scores=round_scores,
                beatmap_map=beatmaps_by_id,
                api_version=api_version,
                current_user=current_user,
            )
            events_out.append(
                MatchEvent(
                    id=ev.id,
                    detail=MatchEventDetail(type=MatchEventType.OTHER, text=match_name_text),
                    timestamp=timestamp,
                    user_id=None,
                    game=game,
                )
            )
            continue

        mapped_type = _EVENT_TYPE_MAP.get(ev.event_type)
        if mapped_type is None:
            continue

        event_user_id = ev.user_id
        if (
            mapped_type
            in {
                MatchEventType.PLAYER_JOINED,
                MatchEventType.PLAYER_LEFT,
                MatchEventType.PLAYER_KICKED,
                MatchEventType.HOST_CHANGED,
            }
            and event_user_id is None
        ):
            event_user_id = room.host_id
            if event_user_id is not None:
                user_ids.add(event_user_id)

        events_out.append(
            MatchEvent(
                id=ev.id,
                detail=MatchEventDetail(type=mapped_type),
                timestamp=timestamp,
                user_id=event_user_id,
            )
        )

    _ = (first_event_id, latest_event_id)
    return events_out, user_ids, current_game_id


async def _load_synthesized_match_events(
    session: AsyncSession,
    *,
    room: Room,
    match_info: MatchInfo,
    limit: int,
    after: int | None,
    before: int | None,
    api_version: int,
    current_user: User | None,
) -> tuple[list[MatchEvent], set[int], int, int, int | None]:
    """Synthesize a match event timeline for rooms without ``multiplayer_events`` rows.

    osu!stable rooms (``source == "Stable"``) and older ``/_lio`` rooms persist
    room metadata, ``room_participated_users``, and ``room_playlists`` (sealing
    each started round with ``played_at``) without writing ``multiplayer_events``.
    """
    playlists = list((await session.exec(select(Playlist).where(Playlist.room_id == room.id))).unique().all())
    participations = list(
        (
            await session.exec(
                select(RoomParticipatedUser)
                .where(RoomParticipatedUser.room_id == room.id)
                .order_by(col(RoomParticipatedUser.joined_at).asc(), col(RoomParticipatedUser.user_id).asc())
            )
        ).all()
    )
    all_room_scores = list(
        (
            await session.exec(
                select(Score)
                .options(selectinload(Score.beatmap))
                .where(Score.room_id == room.id)
                .order_by(col(Score.id).asc())
            )
        ).all()
    )

    scores_by_playlist: dict[int, list[Score]] = defaultdict(list)
    for sc in all_room_scores:
        if sc.playlist_item_id is not None:
            scores_by_playlist[sc.playlist_item_id].append(sc)

    raw_events: list[_SyntheticEvent] = [
        _SyntheticEvent(
            timestamp=match_info.start_time,
            priority=0,
            tie_key=0,
            event_type=MatchEventType.MATCH_CREATED,
            user_id=room.host_id,
        )
    ]

    for part in participations:
        joined_ts = max(match_info.start_time, _ensure_utc(part.joined_at, match_info.start_time))
        raw_events.append(
            _SyntheticEvent(
                timestamp=joined_ts,
                priority=1,
                tie_key=part.user_id,
                event_type=MatchEventType.PLAYER_JOINED,
                user_id=part.user_id,
            )
        )
        if part.left_at is not None:
            left_ts = _ensure_utc(part.left_at, joined_ts)
            if match_info.end_time is not None:
                left_ts = min(left_ts, match_info.end_time)
            raw_events.append(
                _SyntheticEvent(
                    timestamp=max(joined_ts, left_ts),
                    priority=3,
                    tie_key=part.user_id,
                    event_type=MatchEventType.PLAYER_LEFT,
                    user_id=part.user_id,
                )
            )

    played_playlists = [pl for pl in playlists if pl.played_at is not None or pl.id in scores_by_playlist]
    played_playlists.sort(
        key=lambda pl: (
            _ensure_utc(pl.played_at or pl.created_at, match_info.start_time),
            pl.playlist_order,
            pl.id,
        )
    )

    for idx, pl in enumerate(played_playlists):
        game_start = _ensure_utc(pl.played_at or pl.created_at, match_info.start_time)
        next_start: datetime | None = None
        if idx + 1 < len(played_playlists):
            next_pl = played_playlists[idx + 1]
            next_start = _ensure_utc(next_pl.played_at or next_pl.created_at, game_start)
        raw_events.append(
            _SyntheticEvent(
                timestamp=game_start,
                priority=2,
                tie_key=pl.id,
                event_type=MatchEventType.OTHER,
                playlist=pl,
                next_game_start=next_start,
            )
        )

    if match_info.end_time is not None:
        raw_events.append(
            _SyntheticEvent(
                timestamp=match_info.end_time,
                priority=4,
                tie_key=0,
                event_type=MatchEventType.MATCH_DISBANDED,
                user_id=room.host_id,
            )
        )

    raw_events.sort(key=lambda item: (item.timestamp, item.priority, item.tie_key))
    numbered_events = list(enumerate(raw_events, start=1))

    first_event_id = numbered_events[0][0] if numbered_events else 0
    latest_event_id = numbered_events[-1][0] if numbered_events else 0

    current_game_id: int | None = None
    if match_info.end_time is None and room.status == RoomStatus.PLAYING and played_playlists:
        current_game_id = played_playlists[-1].id

    filtered = [
        (eid, item)
        for eid, item in numbered_events
        if (after is None or eid > after) and (before is None or eid < before)
    ]
    sliced = filtered[:limit] if after is not None else filtered[-limit:]

    beatmap_ids: set[int] = set()
    for _, item in sliced:
        if item.playlist is not None:
            beatmap_ids.add(item.playlist.beatmap_id)
            for sc in scores_by_playlist.get(item.playlist.id, []):
                beatmap_ids.add(sc.beatmap_id)

    beatmaps_by_id: dict[int, BeatmapDict] = {}
    if beatmap_ids:
        db_beatmaps = (await session.exec(select(Beatmap).where(col(Beatmap.id).in_(beatmap_ids)))).unique().all()
        for bm in db_beatmaps:
            beatmaps_by_id[bm.id] = await BeatmapModel.transform(
                bm,
                session=session,
                user=current_user,
                includes=["beatmapset"],
            )

    match_name_text = room.name or f"Room {room.id}"
    events_out: list[MatchEvent] = []
    user_ids: set[int] = set()

    for eid, item in sliced:
        if item.user_id is not None:
            user_ids.add(item.user_id)

        if item.event_type == MatchEventType.OTHER and item.playlist is not None:
            pl = item.playlist
            round_scores = scores_by_playlist.get(pl.id, [])
            for sc in round_scores:
                user_ids.add(sc.user_id)

            end_time: datetime | None = None
            if current_game_id != pl.id:
                if round_scores:
                    end_time = max(item.timestamp, max(_ensure_utc(s.ended_at, item.timestamp) for s in round_scores))
                elif pl.updated_at is not None and _ensure_utc(pl.updated_at) > item.timestamp:
                    end_time = _ensure_utc(pl.updated_at)
                elif item.next_game_start is not None:
                    end_time = max(item.timestamp, item.next_game_start)
                elif match_info.end_time is not None:
                    end_time = max(item.timestamp, match_info.end_time)
                elif pl.expired:
                    end_time = item.timestamp

            game = await _build_match_game(
                session,
                room=room,
                game_id=pl.id,
                playlist=pl,
                start_time=item.timestamp,
                end_time=end_time,
                event_detail=None,
                scores=round_scores,
                beatmap_map=beatmaps_by_id,
                api_version=api_version,
                current_user=current_user,
            )
            events_out.append(
                MatchEvent(
                    id=eid,
                    detail=MatchEventDetail(type=MatchEventType.OTHER, text=match_name_text),
                    timestamp=item.timestamp,
                    user_id=None,
                    game=game,
                )
            )
        else:
            events_out.append(
                MatchEvent(
                    id=eid,
                    detail=MatchEventDetail(type=item.event_type),
                    timestamp=item.timestamp,
                    user_id=item.user_id,
                )
            )

    return events_out, user_ids, first_event_id, latest_event_id, current_game_id


async def get_match_detail(
    session: AsyncSession,
    *,
    match_id: int,
    limit: int = DEFAULT_EVENTS_LIMIT,
    after: int | None = None,
    before: int | None = None,
    api_version: int = 0,
    current_user: User | None = None,
) -> MatchResp:
    """Retrieve match metadata, events, games, scores, and participating users.

    Supports both ``g0v0.Server.Realtime`` rooms (backed by ``multiplayer_events``)
    and ``g0v0.Server.Stable`` / legacy rooms (synthesizing events from room
    participation and played playlist items when no ``multiplayer_events`` rows exist).

    Args:
        session: Database session.
        match_id: Room/match ID.
        limit: Maximum number of events to return, clamped to ``1..101``.
        after: Only return events with ``id > after``.
        before: Only return events with ``id < before``.
        api_version: Client ``x-api-version`` header value for score serialization.
        current_user: Optional authenticated user.

    Returns:
        MatchResp: Full match detail response.

    Raises:
        RequestError: 404 if the room does not exist or is not a multiplayer match.
    """
    room = (await session.exec(select(Room).options(noload(Room.playlist)).where(Room.id == match_id))).first()
    if room is None or room.category != RoomCategory.REALTIME:
        raise RequestError(ErrorType.NOT_FOUND)

    now = utcnow()
    match_info = _room_to_match_info(room, now)
    clamped_limit = max(1, min(limit, MAX_EVENTS_LIMIT))

    first_event_id, latest_event_id = (
        await session.exec(
            select(func.min(MultiplayerEvent.id), func.max(MultiplayerEvent.id)).where(
                MultiplayerEvent.room_id == room.id,
                ~col(MultiplayerEvent.event_type).in_(_TERMINAL_GAME_EVENTS),
            )
        )
    ).one()

    if first_event_id is not None and latest_event_id is not None:
        events, user_ids, current_game_id = await _load_persisted_match_events(
            session,
            room=room,
            match_info=match_info,
            first_event_id=first_event_id,
            latest_event_id=latest_event_id,
            limit=clamped_limit,
            after=after,
            before=before,
            api_version=api_version,
            current_user=current_user,
        )
        resolved_first_id = int(first_event_id)
        resolved_latest_id = int(latest_event_id)
    else:
        events, user_ids, resolved_first_id, resolved_latest_id, current_game_id = await _load_synthesized_match_events(
            session,
            room=room,
            match_info=match_info,
            limit=clamped_limit,
            after=after,
            before=before,
            api_version=api_version,
            current_user=current_user,
        )

    user_resps: list[dict[str, Any]] = []
    if user_ids:
        users = (await session.exec(select(User).where(col(User.id).in_(user_ids)))).all()
        user_resps = [dict(await UserModel.transform(user, session=session, includes=["country"])) for user in users]

    return MatchResp(
        match=match_info,
        events=events,
        users=user_resps,
        first_event_id=resolved_first_id,
        latest_event_id=resolved_latest_id,
        current_game_id=current_game_id,
    )
