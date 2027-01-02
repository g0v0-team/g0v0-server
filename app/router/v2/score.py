"""Score endpoints for osu! API v2.

This module provides endpoints for score submission, leaderboards, pinned scores,
replay downloads, and room/playlist score management.
"""

import asyncio
from datetime import UTC, date
import sys
import time
from typing import Annotated
from urllib.parse import quote

from app.calculating import clamp
from app.config import settings
from app.const import BANCHOBOT_ID, NEW_SCORE_FORMAT_VER
from app.database import (
    Beatmap,
    Playlist,
    Room,
    Score,
    ScoreProcessingJob,
    ScoreToken,
    ScoreTokenResp,
    TotalScoreBestScore,
    User,
)
from app.database.counts import ReplayWatchedCount
from app.database.daily_challenge import process_daily_challenge_score
from app.database.item_attempts_count import ItemAttemptsCount
from app.database.playlist_best_score import (
    PlaylistBestScore,
    get_position,
    process_playlist_best_score,
)
from app.database.relationship import Relationship, RelationshipType
from app.database.score import (
    LegacyScoreResp,
    MultiplayerScores,
    MultiplayScoreDict,
    ScoreModel,
    get_leaderboard,
    get_score_position_by_id,
    process_score,
)
from app.dependencies.api_version import APIVersion
from app.dependencies.cache import UserCacheService
from app.dependencies.client_verification import ClientVerificationService
from app.dependencies.database import Database, Redis, get_redis
from app.dependencies.fetcher import Fetcher, get_fetcher
from app.dependencies.rate_limit import create_rate_limiter
from app.dependencies.storage import StorageService
from app.dependencies.user import ClientUser, get_optional_user
from app.helpers import api_doc, utcnow
from app.log import log
from app.models.error import ErrorType, RequestError
from app.models.events.score import (
    MultiplayerScoreCreatedEvent,
    MultiplayerScoreSubmittedEvent,
    ReplayDownloadedEvent,
    ScoreType,
    SoloScoreCreatedEvent,
    SoloScoreSubmittedEvent,
)
from app.models.mods import normalize_direct_rate
from app.models.playlist import WinCondition
from app.models.room import RoomCategory, RoomSource
from app.models.score import (
    GameMode,
    LeaderboardType,
    Rank,
    ScoreVersion,
    SoloScoreSubmissionInfo,
)
from app.plugins import hub
from app.service.score_processing import process_score_job
from app.service.verification_service import lock_user

from .router import router

from fastapi import (
    BackgroundTasks,
    Body,
    Depends,
    Form,
    Path,
    Query,
    Response,
    Security,
)
from pydantic import BaseModel
from pyrate_limiter import Duration, Rate
from sqlmodel import col, exists, select
from sqlmodel.ext.asyncio.session import AsyncSession

READ_SCORE_TIMEOUT = 10

logger = log("Score")

SCORE_DETAIL_INCLUDES = [
    "beatmap",
    "beatmapset",
    "current_user_attributes",
    "position",
    "rank_country",
    "rank_global",
    "user",
    "user.country",
    "user.cover",
    "user.team",
]


async def submit_score(
    background_task: BackgroundTasks,
    info: SoloScoreSubmissionInfo,
    token: int,
    current_user: User,
    db: AsyncSession,
    redis: Redis,
    *,
    room_id: int | None = None,
    playlist_id: int | None = None,
    beatmap_id: int | None = None,
    win_condition: WinCondition | None = None,
):
    """Submit a score using a score token.

    Args:
        background_task: Background tasks handler.
        info: Score submission information.
        token: Score token ID.
        current_user: The authenticated user.
        db: Database session.
        redis: Redis connection.
        room_id: Required room for a playlist submission, if any.
        playlist_id: Required playlist item for a playlist submission, if any.
        win_condition: Criterion for the playlist item's best result.
        beatmap_id: Required path beatmap for a solo submission, if any.

    Returns:
        dict: The submitted score response.

    Raises:
        RequestError: If token not found, score not found, or beatmap not found.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id

    if not info.passed:
        info.rank = Rank.F
    # Serialize submissions for this user, including their first playlist attempt.
    await lock_user(db, user_id)
    score_token = (
        await db.exec(
            select(ScoreToken)
            .where(ScoreToken.id == token, ScoreToken.user_id == user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).first()
    if score_token is None:
        raise RequestError(ErrorType.SCORE_TOKEN_NOT_FOUND)
    if room_id is not None:
        if score_token.playlist_item_id != playlist_id:
            raise RequestError(ErrorType.SCORE_TOKEN_PLAYLIST_ITEM_MISMATCH)
        if score_token.room_id != room_id:
            raise RequestError(ErrorType.SCORE_TOKEN_ROOM_MISMATCH)
    elif score_token.room_id is not None or score_token.playlist_item_id is not None:
        raise RequestError(ErrorType.SCORE_TOKEN_NOT_FOUND)
    if beatmap_id is not None and beatmap_id != score_token.beatmap_id:
        raise RequestError(ErrorType.SCORE_TOKEN_NOT_FOUND)

    created = score_token.score_id is None
    if score_token.score_id is not None:
        score = (
            await db.exec(
                select(Score)
                .where(
                    Score.id == score_token.score_id,
                    Score.user_id == user_id,
                )
                .with_for_update()
            )
        ).first()
        if not score:
            raise RequestError(ErrorType.SCORE_NOT_FOUND)
    else:
        if info.ruleset_id != int(score_token.ruleset_id):
            raise RequestError(ErrorType.INVALID_RULESET_ID)
        room = await db.get(Room, room_id) if room_id is not None else None
        if room_id is not None and room is None:
            raise RequestError(ErrorType.ROOM_NOT_FOUND)
        if room is not None and room.max_attempts:
            attempts = (
                await db.exec(
                    select(ItemAttemptsCount.attempts)
                    .where(ItemAttemptsCount.room_id == room_id, ItemAttemptsCount.user_id == user_id)
                    .with_for_update()
                )
            ).first() or 0
            if attempts >= room.max_attempts:
                raise RequestError(ErrorType.MAX_ATTEMPTS_REACHED)

        beatmap = await db.get(Beatmap, score_token.beatmap_id)
        if beatmap is None:
            raise RequestError(ErrorType.BEATMAP_NOT_FOUND)
        score = await process_score(
            user=current_user,
            beatmap=beatmap,
            score_token=score_token,
            info=info,
            session=db,
        )
        score_token.score_id = score.id
        db.add(ScoreProcessingJob(score_id=score.id, stage="statistics"))
        db.add(ScoreProcessingJob(score_id=score.id, stage="achievements"))
        if room_id is not None and playlist_id is not None and room is not None:
            is_realtime = room.category == RoomCategory.REALTIME
            await process_playlist_best_score(
                room_id, playlist_id, user_id, score, is_realtime, db, win_condition=win_condition
            )
            if (
                room.category == RoomCategory.DAILY_CHALLENGE
                and room.host_id == BANCHOBOT_ID
                and room.source == RoomSource.LAZER
                and score.passed
            ):
                await process_daily_challenge_score(db, user_id, room_id, playlist_id)
            await ItemAttemptsCount.get_or_create(room_id, user_id, db, include_failed=is_realtime)

    resp = await ScoreModel.transform(
        score,
    )
    if not score.processed:
        resp["pp"] = None
    logger.info(
        f"Score {resp['id']} submitted by user {user_id}; beatmap={score.beatmap_id}, "
        f"mode={score.gamemode}, passed={score.passed}, pp={resp['pp']}"
    )
    await db.commit()
    if created:
        if room_id is not None and playlist_id is not None:
            hub.emit(
                MultiplayerScoreSubmittedEvent(
                    submission_info=info, room_id=room_id, playlist_id=playlist_id, user_id=user_id
                )
            )
            background_task.add_task(_decrement_playlist_gameplay_players, redis, room_id)
        else:
            hub.emit(SoloScoreSubmittedEvent(submission_info=info, user_id=user_id))
        background_task.add_task(process_score_job, resp["id"], "statistics")
        background_task.add_task(process_score_job, resp["id"], "notification")
        background_task.add_task(process_score_job, resp["id"], "achievements")
    return resp


async def _decrement_playlist_gameplay_players(redis: Redis, room_id: int) -> None:
    try:
        key = f"multiplayer:{room_id}:gameplay:players"
        await redis.eval(  # pyright: ignore[reportGeneralTypeIssues]
            "if tonumber(redis.call('GET', KEYS[1]) or '0') > 0 then return redis.call('DECR', KEYS[1]) end",
            1,
            key,
        )
    except Exception as exc:
        logger.warning(f"Could not update gameplay players for room {room_id}: {exc}")


async def _preload_beatmap_for_pp_calculation(beatmap_id: int) -> None:
    """Pre-cache beatmap file to speed up PP calculation.

    When a player starts playing, asynchronously preload the beatmap raw file to Redis cache.

    Args:
        beatmap_id: The beatmap ID to preload.
    """
    # Check if beatmap preload feature is enabled
    if not settings.enable_beatmap_preload:
        return

    try:
        # Asynchronously get fetcher and redis connection
        fetcher = await get_fetcher()
        redis = get_redis()

        await fetcher.get_or_fetch_beatmap_raw(redis, beatmap_id)
        logger.debug(f"Successfully preloaded beatmap {beatmap_id} for PP calculation")

    except Exception as e:
        # Preload failure should not affect normal gameplay
        logger.warning(f"Failed to preload beatmap {beatmap_id}: {e}")


LeaderboardScoreType = ScoreModel.generate_typeddict(tuple(ScoreModel.DEFAULT_SCORE_INCLUDES)) | LegacyScoreResp
LeaderboardMods = Annotated[list[str] | None, Query(alias="mods[]", description="Filter by mod acronyms")]
IncludingMode = Annotated[bool, Query(description="Allow additional mods when filtering by acronym")]
LeaderboardVersion = Annotated[ScoreVersion | None, Query(description="Override legacy_only and SV1/SV2 mods")]
LegacyOnly = Annotated[bool | None, Query(description="Select SV1 unless score_version is specified")]


class BeatmapUserScore(BaseModel):
    """Response model for a user's score on a beatmap.

    Attributes:
        position: The user's position on the leaderboard.
        score: The score data.
    """

    position: int
    score: LeaderboardScoreType  # pyright: ignore[reportInvalidTypeForm]


class BeatmapScores(BaseModel):
    """Response model for beatmap leaderboard scores.

    Attributes:
        scores: List of scores on the leaderboard.
        user_score: The current user's score (if any).
        score_count: Number of distinct players on the filtered leaderboard before applying the limit.
    """

    scores: list[LeaderboardScoreType]  # pyright: ignore[reportInvalidTypeForm]
    user_score: BeatmapUserScore | None = None
    score_count: int = 0


@router.get(
    "/beatmaps/{beatmap_id}/scores",
    tags=["Scores"],
    responses={
        200: {
            "model": BeatmapScores,
            "description": (
                "Leaderboard and current user's score.\n\n"
                f"If `x-api-version >= {NEW_SCORE_FORMAT_VER}`, returns `BeatmapScores[Score]`"
                f" (includes: {', '.join([f'`{inc}`' for inc in ScoreModel.DEFAULT_SCORE_INCLUDES])}), "
                "otherwise returns `BeatmapScores[LegacyScoreResp]`."
            ),
        }
    },
    name="Get beatmap leaderboard",
    description="Get the leaderboard and current user's score for a specific beatmap under certain conditions.",
)
async def get_beatmap_scores(
    db: Database,
    api_version: APIVersion,
    beatmap_id: Annotated[int, Path(description="Beatmap ID")],
    mode: Annotated[GameMode, Query(description="Specified ruleset")],
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    mods: LeaderboardMods = None,
    use_including_mode: IncludingMode = False,
    score_version: LeaderboardVersion = None,
    legacy_only: LegacyOnly = None,
    type: Annotated[
        LeaderboardType,
        Query(
            description="Leaderboard type: GLOBAL / COUNTRY / FRIENDS / TEAM",
        ),
    ] = LeaderboardType.GLOBAL,
    limit: Annotated[int, Query(ge=1, le=200, description="Number of results (1-200)")] = 50,
):
    """Get beatmap leaderboard scores.

    Args:
        db: Database session dependency.
        api_version: API version from request headers.
        beatmap_id: The beatmap ID.
        mode: The game mode.
        mods: Optional mod filter.
        use_including_mode: Include scores with additional mods.
        score_version: Override the version inferred from legacy_only or mods.
        current_user: The authenticated user.
        legacy_only: Select SV1 when true and score_version is omitted.
        type: Leaderboard type filter.
        limit: Maximum number of results.

    Returns:
        dict: Leaderboard scores with user score and count.
    """
    if (not current_user or not current_user.is_supporter) and any(mod not in ScoreVersion for mod in mods or []):
        return {"scores": [], "user_score": None, "score_count": 0}
    all_scores, user_score, position, count = await get_leaderboard(
        db,
        beatmap_id,
        mode,
        type=type,
        user=current_user,
        limit=limit,
        mods=mods,
        use_including_mode=use_including_mode,
        score_version=score_version,
        legacy_only=legacy_only,
    )

    user_score_resp = (
        await user_score.to_resp(db, api_version, includes=ScoreModel.DEFAULT_SCORE_INCLUDES) if user_score else None
    )
    return {
        "scores": [
            await score.to_resp(db, api_version, includes=ScoreModel.DEFAULT_SCORE_INCLUDES) for score in all_scores
        ],
        "user_score": {"score": user_score_resp, "position": position} if user_score_resp else None,
        "score_count": count,
    }


@router.get(
    "/beatmaps/{beatmap_id}/scores/users/{user_id}",
    tags=["Scores"],
    responses={
        200: {
            "model": BeatmapUserScore,
            "description": (
                "User's best score on the specified beatmap\n\n"
                f"If `x-api-version >= {NEW_SCORE_FORMAT_VER}`, returns `BeatmapUserScore[Score]`, "
                f" (includes: {', '.join([f'`{inc}`' for inc in ScoreModel.DEFAULT_SCORE_INCLUDES])}), "
                "otherwise returns `BeatmapUserScore[LegacyScoreResp]`."
            ),
        }
    },
    name="Get user's best beatmap score",
    description="Get the best score for a specific user on a specific beatmap.",
)
async def get_user_beatmap_score(
    db: Database,
    api_version: APIVersion,
    beatmap_id: Annotated[int, Path(description="Beatmap ID")],
    user_id: Annotated[int, Path(description="User ID")],
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    legacy_only: LegacyOnly = None,
    mode: Annotated[GameMode | None, Query(description="Specified ruleset (optional)")] = None,
    mods: LeaderboardMods = None,
    legacy_mods: Annotated[list[str] | None, Query(alias="mods", deprecated=True)] = None,
    use_including_mode: IncludingMode = False,
    score_version: LeaderboardVersion = None,
):
    """Get user's best score on a beatmap.

    Args:
        db: Database session dependency.
        api_version: API version from request headers.
        beatmap_id: The beatmap ID.
        user_id: The user ID.
        current_user: The authenticated user.
        legacy_only: Select SV1 when true and score_version is omitted.
        mode: Optional game mode filter.
        mods: Optional mod filter.
        legacy_mods: Alias for mods[].
        use_including_mode: Include scores with additional mods.
        score_version: Override the version inferred from legacy_only or mods.

    Returns:
        dict: User's best score with position.

    Raises:
        RequestError: If the score is not found.
    """
    mods = mods or legacy_mods
    # Prefer the published leaderboard entry, falling back to a passed score on unranked maps.
    user_score = (
        await db.exec(
            select(Score)
            .outerjoin(TotalScoreBestScore, col(TotalScoreBestScore.score_id) == Score.id)
            .where(
                Score.gamemode == mode.to_special_mode(mods or []) if mode is not None else True,
                Score.beatmap_id == beatmap_id,
                Score.user_id == user_id,
                col(Score.passed).is_(True),
                Score.leaderboard_mods_query(mods, use_including_mode, score_version, legacy_only),
            )
            .order_by(col(TotalScoreBestScore.total_score).desc(), col(Score.total_score).desc(), col(Score.id))
            .limit(1)
        )
    ).first()

    if not user_score:
        raise RequestError(
            ErrorType.SCORE_NOT_FOUND,
            {"user_id": user_id, "beatmap_id": beatmap_id},
        )
    else:
        resp = await user_score.to_resp(db, api_version=api_version, includes=ScoreModel.DEFAULT_SCORE_INCLUDES)
        return {
            "position": (
                await get_score_position_by_id(
                    db,
                    user_score.beatmap_id,
                    user_score.id,
                    mode=user_score.gamemode,
                    user=current_user,
                    mods=mods,
                    use_including_mode=use_including_mode,
                    score_version=score_version,
                    legacy_only=legacy_only,
                )
                or 0
            ),
            "score": resp,
        }


@router.get(
    "/beatmaps/{beatmap_id}/scores/users/{user_id}/all",
    tags=["Scores"],
    responses={
        200: api_doc(
            (
                f"The `scores` array contains `Score` entries for `x-api-version >= {NEW_SCORE_FORMAT_VER}` "
                "and `LegacyScoreResp` entries for older versions."
            ),
            {"scores": list[ScoreModel] | list[LegacyScoreResp]},
            ScoreModel.DEFAULT_SCORE_INCLUDES,
            name="BeatmapUserScores",
        )
    },
    name="Get all user beatmap scores",
    description="Get all scores for a specific user on a specific beatmap.",
)
async def get_user_all_beatmap_scores(
    db: Database,
    api_version: APIVersion,
    beatmap_id: Annotated[int, Path(description="Beatmap ID")],
    user_id: Annotated[int, Path(description="User ID")],
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    legacy_only: LegacyOnly = None,
    ruleset: Annotated[GameMode | None, Query(description="Defaults to the beatmap's ruleset")] = None,
    mode: Annotated[GameMode | None, Query(deprecated=True, description="Alias used when ruleset is omitted")] = None,
    mods: LeaderboardMods = None,
    use_including_mode: IncludingMode = False,
    score_version: LeaderboardVersion = None,
):
    """Get all user scores on a beatmap.

    Args:
        db: Database session dependency.
        api_version: API version from request headers.
        beatmap_id: The beatmap ID.
        user_id: The user ID.
        current_user: The authenticated user.
        legacy_only: Select SV1 when true and score_version is omitted.
        ruleset: Optional game mode filter.
        mode: Deprecated alias for ruleset.
        mods: Optional mod filter.
        use_including_mode: Include scores with additional mods.
        score_version: Optionally limit score history to a scoring version.

    Returns:
        dict: The user's scores for this beatmap and ruleset.
    """
    selected_ruleset = ruleset or mode
    if selected_ruleset is None:
        selected_ruleset = (await db.exec(select(Beatmap.mode).where(Beatmap.id == beatmap_id))).first()
    if selected_ruleset is None:
        return {"scores": []}
    query = select(Score).where(
        col(Score.gamemode) == GameMode(selected_ruleset).to_special_mode(mods or []),
        Score.beatmap_id == beatmap_id,
        Score.user_id == user_id,
        col(Score.passed).is_(True),
        ~User.is_restricted_query(col(Score.user_id)),
    )
    if score_version or legacy_only or ScoreVersion.from_mods(mods or []):
        query = query.where(Score.leaderboard_mods_query(mods, use_including_mode, score_version, legacy_only))
    elif mods:
        query = query.where(Score.has_mods_query(mods, use_including_mode=use_including_mode))
    all_user_scores = (await db.exec(query.order_by(col(Score.total_score).desc()))).all()

    return {
        "scores": [
            await score.to_resp(db, api_version, includes=ScoreModel.DEFAULT_SCORE_INCLUDES)
            for score in all_user_scores
        ]
    }


@router.get(
    "/scores/{score_id}/download",
    name="Download score replay",
    description="Download the replay file for a specific score.",
    tags=["Scores"],
    dependencies=[Depends(create_rate_limiter(Rate(10, Duration.MINUTE), bucket_key="rate-limit:v2:score-download"))],
)
async def download_score_replay(
    score_id: int,
    db: Database,
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    storage_service: StorageService,
):
    """Download a score replay.

    Args:
        score_id: The score ID.
        db: Database session dependency.
        current_user: The authenticated user.
        storage_service: Storage service for file access.

    Returns:
        RedirectResponse: Redirect to the replay file URL.

    Raises:
        RequestError: If score or replay file is not found.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id if current_user is not None else None

    score = (await db.exec(select(Score).where(Score.id == score_id))).first()
    if not score:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    filepath = score.replay_filename
    owner_id = score.user_id
    owner_username = score.user.username
    gamemode = score.gamemode
    ended_at = score.ended_at
    beatmap_id = score.beatmap_id

    if not await storage_service.is_exists(filepath):
        raise RequestError(ErrorType.REPLAY_FILE_NOT_FOUND)

    is_friend = user_id is not None and (
        score.user_id == user_id
        or (
            await db.exec(
                select(exists()).where(
                    Relationship.user_id == user_id,
                    Relationship.target_id == score.user_id,
                    Relationship.type == RelationshipType.FOLLOW,
                )
            )
        ).first()
    )
    if not is_friend:
        replay_watched_count = (
            await db.exec(
                select(ReplayWatchedCount).where(
                    ReplayWatchedCount.user_id == score.user_id,
                    ReplayWatchedCount.year == date.today().year,
                    ReplayWatchedCount.month == date.today().month,
                )
            )
        ).first()
        if replay_watched_count is None:
            replay_watched_count = ReplayWatchedCount(
                user_id=score.user_id, year=date.today().year, month=date.today().month
            )
            db.add(replay_watched_count)
        replay_watched_count.count += 1
        await db.commit()

    hub.emit(
        ReplayDownloadedEvent(
            score_id=score_id,
            owner_user_id=owner_id,
            downloader_user_id=user_id,
        )
    )

    beatmap = await db.get(Beatmap, beatmap_id)
    if beatmap is None:
        raise RequestError(ErrorType.BEATMAP_NOT_FOUND)

    filename = f"{owner_username} playing {beatmap.beatmapset.artist} - {beatmap.beatmapset.title} [{beatmap.version}] {gamemode.readable} ({ended_at:%Y-%m-%d}).osr"  # noqa: E501
    encoded_filename = quote(filename)
    if encoded_filename != filename:
        content_disposition = f"attatchment; filename*=utf-8'' filename = \"{filename}\""  # RFC 5987
    else:
        content_disposition = f'attachment; filename="{filename}"'

    return Response(
        await storage_service.read_file(filepath),
        headers={"Content-Type": "application/x-osu-replay", "Content-Disposition": content_disposition},
    )


@router.get(
    "/scores/{score}",
    tags=["Scores"],
    responses={
        200: api_doc(
            "Get score details.",
            ScoreModel | LegacyScoreResp,
            SCORE_DETAIL_INCLUDES,
        )
    },
    name="Get a score",
    description="Get the details of a specific score.",
)
async def get_score(
    db: Database,
    api_version: APIVersion,
    score: Annotated[int, Path(description="Score ID")],
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
):
    """Get a score by ID.

    Args:
        db: Database session dependency.
        api_version: API version from request headers.
        score: The score ID.
        current_user: The authenticated user.

    Returns:
        dict: The score details.

    Raises:
        RequestError: If the score is not found.
    """
    score_record = (await db.exec(select(Score).where(Score.id == score))).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    return await score_record.to_resp(db, api_version, includes=SCORE_DETAIL_INCLUDES)


@router.get(
    "/scores/{ruleset}/{score}",
    tags=["Scores"],
    responses={
        200: api_doc(
            "Get score details for a specific ruleset.",
            ScoreModel | LegacyScoreResp,
            SCORE_DETAIL_INCLUDES,
        )
    },
    name="Get a score by ruleset",
    description="Get the details of a specific score under the requested ruleset.",
)
async def get_score_by_ruleset(
    db: Database,
    api_version: APIVersion,
    ruleset: Annotated[GameMode, Path(description="Specified ruleset")],
    score: Annotated[int, Path(description="Score ID")],
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
):
    """Get a score by ruleset and ID.

    Args:
        db: Database session dependency.
        api_version: API version from request headers.
        ruleset: The requested ruleset.
        score: The score ID.
        current_user: The authenticated user.

    Returns:
        dict: The score details.

    Raises:
        RequestError: If the score is not found or the ruleset does not match.
    """
    score_record = (await db.exec(select(Score).where(Score.id == score, Score.gamemode == ruleset))).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    return await score_record.to_resp(db, api_version, includes=SCORE_DETAIL_INCLUDES)


@router.post(
    "/beatmaps/{beatmap_id}/solo/scores",
    tags=["Gameplay"],
    response_model=ScoreTokenResp,
    name="Create solo score token",
    description="\nCreate a one-time score submission token for a specific beatmap.",
)
async def create_solo_score(
    background_task: BackgroundTasks,
    db: Database,
    fetcher: Fetcher,
    verification_service: ClientVerificationService,
    beatmap_id: Annotated[int, Path(description="Beatmap ID")],
    beatmap_hash: Annotated[str, Form(description="Beatmap file hash")],
    ruleset_id: Annotated[int, Form(..., description="Ruleset numeric ID (0-3)")],
    current_user: ClientUser,
    version_hash: Annotated[str, Form(description="Game version hash")] = "",
    ruleset_hash: Annotated[str, Form(description="Ruleset version hash")] = "",
):
    """Create a solo score submission token.

    Args:
        background_task: Background tasks handler.
        db: Database session dependency.
        fetcher: Fetcher service.
        verification_service: Client verification service.
        beatmap_id: The beatmap ID.
        beatmap_hash: The beatmap file hash.
        ruleset_id: The ruleset numeric ID (0-3).
        current_user: The authenticated client user.
        version_hash: Game version hash.
        ruleset_hash: Ruleset version hash.

    Returns:
        ScoreTokenResp: The created score token.

    Raises:
        RequestError: If validation fails.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id

    try:
        gamemode = GameMode.from_int(ruleset_id)
    except (KeyError, ValueError):
        raise RequestError(ErrorType.INVALID_RULESET_ID)

    if not (
        client_version := await verification_service.validate_client_version(
            version_hash,
        )
    ):
        logger.info(
            f"Client version check failed for user {current_user.id} on beatmap {beatmap_id} "
            f"(version hash: {version_hash})"
        )
        raise RequestError(ErrorType.INVALID_CLIENT_HASH)

    beatmap = await Beatmap.get_or_fetch(db, fetcher, md5=beatmap_hash)
    if not beatmap or beatmap.id != beatmap_id:
        raise RequestError(ErrorType.INVALID_OR_MISSING_BEATMAP_HASH)

    result = gamemode.check_ruleset_version(ruleset_hash)
    if not result:
        logger.info(
            f"Ruleset version check failed for user {current_user.id} on beatmap {beatmap_id} "
            f"(ruleset: {ruleset_id}, hash: {ruleset_hash})"
        )

        details = {"ruleset_id": ruleset_id, "ruleset_hash": ruleset_hash}

        # The result may have useful information in its own message
        if result.error_msg:
            details.update({"error": result.error_msg})

        raise RequestError(ErrorType.RULESET_VERSION_CHECK_FAILED, details)

    background_task.add_task(_preload_beatmap_for_pp_calculation, beatmap_id)
    async with db:
        score_token = ScoreToken(
            user_id=user_id,
            beatmap_id=beatmap_id,
            ruleset_id=GameMode.from_int(ruleset_id),
            client_version=client_version.version if client_version else "",
        )
        db.add(score_token)
        await db.commit()
        await db.refresh(score_token)
        logger.debug(
            "User {user_id} created solo score {score_token} for beatmap {beatmap_id} "
            "(mode: {mode}), using client {client_version}",
            user_id=user_id,
            score_token=score_token.id,
            beatmap_id=beatmap_id,
            mode=ruleset_id,
            client_version=client_version,
        )

        hub.emit(
            SoloScoreCreatedEvent(
                user_id=user_id,
                beatmap_id=beatmap_id,
                beatmap_hash=beatmap_hash,
                gamemode=GameMode.from_int(ruleset_id),
                score_token=score_token.id,
                client_version=client_version.version,
            )
        )

        return ScoreTokenResp.from_db(score_token)


@router.put(
    "/beatmaps/{beatmap_id}/solo/scores/{token}",
    tags=["Gameplay"],
    name="Submit solo score",
    description="\nSubmit a solo score using a token.",
    responses={200: api_doc("Solo score submission result.", ScoreModel)},
)
async def submit_solo_score(
    background_task: BackgroundTasks,
    db: Database,
    beatmap_id: Annotated[int, Path(description="Beatmap ID")],
    token: Annotated[int, Path(description="Score token ID")],
    info: Annotated[SoloScoreSubmissionInfo, Body(description="Score submission information")],
    current_user: ClientUser,
    redis: Redis,
):
    """Submit a solo score.

    Args:
        background_task: Background tasks handler.
        db: Database session dependency.
        beatmap_id: The beatmap ID.
        token: The score token ID.
        info: Score submission information.
        current_user: The authenticated client user.
        redis: Redis connection.

    Returns:
        dict: The submitted score.
    """
    return await submit_score(background_task, info, token, current_user, db, redis, beatmap_id=beatmap_id)


@router.post(
    "/rooms/{room_id}/playlist/{playlist_id}/scores",
    tags=["Gameplay"],
    response_model=ScoreTokenResp,
    name="Create room item score token",
    description="\nCreate a score submission token for a room playlist item.",
)
async def create_playlist_score(
    session: Database,
    background_task: BackgroundTasks,
    room_id: int,
    playlist_id: int,
    fetcher: Fetcher,
    verification_service: ClientVerificationService,
    beatmap_id: Annotated[int, Form(description="Beatmap ID")],
    beatmap_hash: Annotated[str, Form(description="Beatmap file hash")],
    ruleset_id: Annotated[int, Form(..., description="Ruleset numeric ID (0-3)")],
    current_user: ClientUser,
    version_hash: Annotated[str, Form(description="Game version hash")] = "",
    ruleset_hash: Annotated[str, Form(description="Ruleset version hash")] = "",
):
    """Create a score token for a playlist item.

    Args:
        session: Database session dependency.
        background_task: Background tasks handler.
        room_id: The room ID.
        playlist_id: The playlist item ID.
        fetcher: Fetcher service.
        verification_service: Client verification service.
        beatmap_id: The beatmap ID.
        beatmap_hash: The beatmap file hash.
        ruleset_id: The ruleset numeric ID.
        current_user: The authenticated client user.
        version_hash: Game version hash.
        ruleset_hash: Ruleset version hash.

    Returns:
        ScoreTokenResp: The created score token.

    Raises:
        RequestError: If validation fails.
    """
    try:
        gamemode = GameMode.from_int(ruleset_id)
    except (KeyError, ValueError):
        raise RequestError(ErrorType.INVALID_RULESET_ID)

    if not (
        client_version := await verification_service.validate_client_version(
            version_hash,
        )
    ):
        logger.info(
            f"Client version check failed for user {current_user.id} on room {room_id}, playlist {playlist_id} "
            f"(version hash: {version_hash})"
        )
        raise RequestError(ErrorType.INVALID_CLIENT_HASH)

    result = gamemode.check_ruleset_version(ruleset_hash)
    if not result:
        logger.info(
            f"Ruleset version check failed for user {current_user.id} on room {room_id}, playlist {playlist_id},"
            f" (ruleset: {ruleset_id}, hash: {ruleset_hash})"
        )

        details = {"ruleset_id": ruleset_id, "ruleset_hash": ruleset_hash}

        # The result may have useful information in its own message
        if result.error_msg:
            details.update({"error": result.error_msg})

        raise RequestError(ErrorType.RULESET_VERSION_CHECK_FAILED, details)

    if await current_user.is_restricted(session):
        raise RequestError(ErrorType.ACCOUNT_RESTRICTED)

    user_id = current_user.id

    room = await session.get(Room, room_id)
    if not room:
        raise RequestError(ErrorType.ROOM_NOT_FOUND)
    db_room_time = room.ends_at.replace(tzinfo=UTC) if room.ends_at else None
    if db_room_time and db_room_time < utcnow().replace(tzinfo=UTC):
        raise RequestError(ErrorType.ROOM_HAS_ENDED)
    item = (await session.exec(select(Playlist).where(Playlist.id == playlist_id, Playlist.room_id == room_id))).first()
    if not item:
        raise RequestError(ErrorType.PLAYLIST_NOT_FOUND)

    # validate
    if not item.freestyle:
        if item.ruleset_id != ruleset_id:
            raise RequestError(ErrorType.RULESET_MISMATCH_PLAYLIST_ITEM)
        if item.beatmap_id != beatmap_id:
            raise RequestError(ErrorType.BEATMAP_ID_MISMATCH_PLAYLIST_ITEM)
    else:
        beatmap = await Beatmap.get_or_fetch(session, fetcher, bid=beatmap_id)
        if not beatmap:
            raise RequestError(ErrorType.BEATMAP_NOT_FOUND)
        if beatmap.beatmapset_id != item.beatmap.beatmapset_id:
            raise RequestError(ErrorType.BEATMAPSET_MISMATCH_PLAYLIST_ITEM)
        if beatmap.mode != GameMode.OSU and beatmap.mode != gamemode:
            raise RequestError(ErrorType.RULESET_MISMATCH_PLAYLIST_ITEM)
    agg = await session.exec(
        select(ItemAttemptsCount).where(
            ItemAttemptsCount.room_id == room_id,
            ItemAttemptsCount.user_id == user_id,
        )
    )
    agg = agg.first()
    if room.max_attempts and (agg.attempts if agg else 0) >= room.max_attempts:
        raise RequestError(ErrorType.MAX_ATTEMPTS_REACHED)
    if item.expired:
        raise RequestError(ErrorType.PLAYLIST_ITEM_EXPIRED)
    if item.played_at:
        raise RequestError(ErrorType.PLAYLIST_ITEM_ALREADY_PLAYED)
    # Mod validation should not be needed here
    background_task.add_task(_preload_beatmap_for_pp_calculation, beatmap_id)
    score_token = ScoreToken(
        user_id=user_id,
        beatmap_id=beatmap_id,
        ruleset_id=GameMode.from_int(ruleset_id),
        playlist_item_id=playlist_id,
        room_id=room_id,
        client_version=client_version.version if client_version else "",
    )
    session.add(score_token)
    await session.commit()
    await session.refresh(score_token)
    logger.debug(
        "User {user_id} created playlist score {score_token} for beatmap {beatmap_id} "
        "(mode: {mode}, room {room_id}, item {playlist_id}), using client {client_version}",
        user_id=user_id,
        score_token=score_token.id,
        beatmap_id=beatmap_id,
        mode=ruleset_id,
        room_id=room_id,
        playlist_id=playlist_id,
        client_version=client_version,
    )

    hub.emit(
        MultiplayerScoreCreatedEvent(
            user_id=user_id,
            beatmap_id=beatmap_id,
            beatmap_hash=beatmap_hash,
            gamemode=GameMode.from_int(ruleset_id),
            score_token=score_token.id,
            score_type=ScoreType.MULTIPLAYER,
            room_id=room_id,
            playlist_id=playlist_id,
            client_version=client_version.version,
        )
    )
    return ScoreTokenResp.from_db(score_token)


@router.put(
    "/rooms/{room_id}/playlist/{playlist_id}/scores/{token}",
    tags=["Gameplay"],
    name="Submit room item score",
    description="\nSubmit a score for a room playlist item.",
    responses={200: api_doc("Solo score submission result.", ScoreModel)},
)
async def submit_playlist_score(
    background_task: BackgroundTasks,
    session: Database,
    room_id: int,
    playlist_id: int,
    token: int,
    info: SoloScoreSubmissionInfo,
    current_user: ClientUser,
    redis: Redis,
):
    """Submit a playlist score.

    Args:
        background_task: Background tasks handler.
        session: Database session dependency.
        room_id: The room ID.
        playlist_id: The playlist item ID.
        token: The score token ID.
        info: Score submission information.
        current_user: The authenticated client user.
        redis: Redis connection.

    Returns:
        dict: The submitted score.

    Raises:
        RequestError: If validation fails.
    """
    if await current_user.is_restricted(session):
        raise RequestError(ErrorType.ACCOUNT_RESTRICTED)

    item = (await session.exec(select(Playlist).where(Playlist.id == playlist_id, Playlist.room_id == room_id))).first()
    if not item:
        raise RequestError(ErrorType.PLAYLIST_ITEM_NOT_FOUND)
    submitted_mods = {mod["acronym"]: mod for mod in info.mods}
    # Score-based playlist rankings compare raw totals. Version mods must be
    # required for every player, not selected independently as optional mods.
    if item.win_condition in {None, WinCondition.SCORE}:
        required_version = ScoreVersion.from_mods([mod["acronym"] for mod in item.required_mods])
        submitted_version = ScoreVersion.from_mods(list(submitted_mods))
        if submitted_version != required_version:
            raise RequestError(ErrorType.PLAYLIST_SCORE_VERSION_MISMATCH)
    for required_mod in item.required_mods:
        submitted_mod = submitted_mods.get(required_mod["acronym"])
        if submitted_mod is None:
            raise RequestError(ErrorType.REQUIRED_MODS_MISSING)
        # Older playlist configurations may store fixed rates as strings.
        # Compare the same normalized values used by score submissions.
        try:
            required_settings = normalize_direct_rate(required_mod).get("settings") or {}
        except ValueError as exc:
            raise RequestError(ErrorType.REQUIRED_MODS_MISSING) from exc
        if required_settings:
            submitted_settings = submitted_mod.get("settings") or {}
            if any(k not in submitted_settings or submitted_settings[k] != v for k, v in required_settings.items()):
                raise RequestError(ErrorType.REQUIRED_MODS_MISSING)
    return await submit_score(
        background_task,
        info,
        token,
        current_user,
        session,
        redis,
        room_id=room_id,
        playlist_id=playlist_id,
        win_condition=item.win_condition,
    )


class IndexedScoreResp(MultiplayerScores):
    """Response model for indexed multiplayer scores.

    Attributes:
        total: Total number of scores.
        user_score: The current user's score (if any).
    """

    total: int
    user_score: MultiplayScoreDict | None = None  # pyright: ignore[reportInvalidTypeForm]


@router.get(
    "/rooms/{room_id}/playlist/{playlist_id}/scores",
    name="Get room item leaderboard",
    description="Get the leaderboard for a room playlist item.",
    tags=["Scores"],
    responses={
        200: {
            "description": (
                f"Room item leaderboard.\n\n"
                f"Includes: {', '.join([f'`{inc}`' for inc in Score.MULTIPLAYER_BASE_INCLUDES])}"
            ),
            "model": IndexedScoreResp,
        }
    },
)
async def index_playlist_scores(
    session: Database,
    room_id: int,
    playlist_id: int,
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    limit: Annotated[int, Query(ge=1, le=50, description="Number of results (1-50)")] = 50,
    cursor: Annotated[
        int,
        Query(alias="cursor[total_score]", description="Pagination cursor (previous page lowest sort value)"),
    ] = sys.maxsize,  # use `total_score` to be compatible with osu! APPs.
):
    """Get playlist item leaderboard.

    Args:
        session: Database session dependency.
        room_id: The room ID.
        playlist_id: The playlist item ID.
        current_user: The authenticated user.
        limit: Maximum number of results.
        cursor: Pagination cursor.

    Returns:
        IndexedScoreResp: Leaderboard scores with pagination.

    Raises:
        RequestError: If the room is not found.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id if current_user is not None else None

    room = await session.get(Room, room_id)
    if not room:
        raise RequestError(ErrorType.ROOM_NOT_FOUND)
    playitem = (
        await session.exec(
            select(Playlist).where(
                Playlist.id == playlist_id,
                Playlist.room_id == room_id,
            )
        )
    ).first()
    if not playitem:
        raise RequestError(ErrorType.PLAYLIST_ITEM_NOT_FOUND)
    match playitem.win_condition:
        case WinCondition.ACCURACY:
            sort_case = col(Score.accuracy).desc()
            filter_case = col(PlaylistBestScore.score).has(col(Score.accuracy) < cursor)
        case WinCondition.COMBO:
            sort_case = col(Score.max_combo).desc()
            filter_case = col(PlaylistBestScore.score).has(col(Score.max_combo) < cursor)
        case WinCondition.PP:
            sort_case = col(Score.pp).desc()
            filter_case = col(PlaylistBestScore.score).has(col(Score.pp) < cursor)
        case _:
            sort_case = col(PlaylistBestScore.total_score).desc()
            filter_case = col(PlaylistBestScore.total_score) < cursor

    limit = clamp(limit, 1, 50)

    scores = (
        await session.exec(
            select(PlaylistBestScore)
            .join(Score, col(PlaylistBestScore.score_id) == Score.id)
            .where(
                PlaylistBestScore.playlist_id == playlist_id,
                PlaylistBestScore.room_id == room_id,
                filter_case,
                col(Score.passed).is_(True) if room.category != RoomCategory.REALTIME else True,
                ~User.is_restricted_query(col(PlaylistBestScore.user_id)),
            )
            .order_by(sort_case, col(PlaylistBestScore.score_id))
            .limit(limit + 1)
        )
    ).all()
    has_more = len(scores) > limit
    if has_more:
        scores = scores[:-1]

    user_score = None
    score_resp = [await ScoreModel.transform(score.score, includes=Score.MULTIPLAYER_BASE_INCLUDES) for score in scores]
    for score in score_resp:
        if user_id is not None and (
            (room.category == RoomCategory.DAILY_CHALLENGE and score["user_id"] == user_id and score["passed"])
            or score["user_id"] == user_id
        ):
            user_score = score
            user_score["position"] = await get_position(
                room_id,
                playlist_id,
                score["id"],
                session,
                passing_only=room.category != RoomCategory.REALTIME,
                win_condition=playitem.win_condition,
            )
            break

    resp = IndexedScoreResp(
        scores=score_resp,
        user_score=user_score,
        total=len(scores),
        params={
            "limit": limit,
        },
    )
    if has_more:
        match playitem.win_condition:
            case WinCondition.ACCURACY:
                cursor_value = scores[-1].score.accuracy
            case WinCondition.COMBO:
                cursor_value = scores[-1].score.max_combo
            case WinCondition.PP:
                cursor_value = scores[-1].score.pp
            case _:
                cursor_value = scores[-1].total_score
        resp.cursor = {
            "total_score": cursor_value,
        }
    return resp


@router.get(
    "/rooms/{room_id}/playlist/{playlist_id}/scores/{score_id}",
    name="Get room item score",
    description="Get details for a specific score in a room playlist item.",
    tags=["Scores"],
    responses={
        200: api_doc(
            "Room item score details.",
            ScoreModel,
            [*Score.MULTIPLAYER_BASE_INCLUDES, "position", "scores_around"],
        )
    },
)
async def show_playlist_score(
    session: Database,
    room_id: int,
    playlist_id: int,
    score_id: int,
    current_user: ClientUser,
    redis: Redis,
):
    """Get a specific playlist score.

    Args:
        session: Database session dependency.
        room_id: The room ID.
        playlist_id: The playlist item ID.
        score_id: The score ID.
        current_user: The authenticated client user.
        redis: Redis connection.

    Returns:
        dict: Score details with position and surrounding scores.

    Raises:
        RequestError: If room or score is not found.
    """
    room = await session.get(Room, room_id)
    if not room:
        raise RequestError(ErrorType.ROOM_NOT_FOUND)

    deadline = time.monotonic() + READ_SCORE_TIMEOUT
    score_record = None
    is_playlist = room.category != RoomCategory.REALTIME
    completed = is_playlist
    while time.monotonic() < deadline:
        if score_record is None:
            score_record = (
                await session.exec(
                    select(PlaylistBestScore).where(
                        PlaylistBestScore.score_id == score_id,
                        PlaylistBestScore.playlist_id == playlist_id,
                        PlaylistBestScore.room_id == room_id,
                        ~User.is_restricted_query(col(PlaylistBestScore.user_id)),
                    )
                )
            ).first()
        if not is_playlist:
            completed_players = await redis.get(f"multiplayer:{room_id}:gameplay:players")
            try:
                completed = completed_players is None or int(completed_players) <= 0
            except ValueError:
                logger.warning("Ignoring invalid gameplay player count for room {}", room_id)
                completed = True
        if score_record and completed:
            break
        # End the read transaction so the next poll sees newly committed rows in MySQL.
        if score_record is None:
            await session.rollback()
        await asyncio.sleep(0.2)
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)
    includes = [
        *Score.MULTIPLAYER_BASE_INCLUDES,
        "position",
    ]
    if completed:
        includes.append("scores_around")
    resp = await ScoreModel.transform(
        score_record.score,
        includes=includes,
        playlist_id=playlist_id,
        room_id=room_id,
        is_playlist=is_playlist,
    )
    return resp


@router.get(
    "/rooms/{room_id}/playlist/{playlist_id}/scores/users/{user_id}",
    responses={
        200: api_doc(
            "Room item score details.",
            ScoreModel,
            [*Score.MULTIPLAYER_BASE_INCLUDES, "position", "scores_around"],
        )
    },
    name="Get user's room item score",
    description="Get a specific user's score in a room playlist item.",
    tags=["Scores"],
)
async def get_user_playlist_score(
    session: Database,
    room_id: int,
    playlist_id: int,
    user_id: int,
    current_user: ClientUser,
):
    """Get a user's playlist score.

    Args:
        session: Database session dependency.
        room_id: The room ID.
        playlist_id: The playlist item ID.
        user_id: The user ID.
        current_user: The authenticated client user.

    Returns:
        dict: Score details with position and surrounding scores.

    Raises:
        RequestError: If the score is not found.
    """
    room = await session.get(Room, room_id)
    if not room:
        raise RequestError(ErrorType.ROOM_NOT_FOUND)
    is_playlist = room.category != RoomCategory.REALTIME
    score_record = (
        await session.exec(
            select(PlaylistBestScore).where(
                PlaylistBestScore.user_id == user_id,
                PlaylistBestScore.playlist_id == playlist_id,
                PlaylistBestScore.room_id == room_id,
                ~User.is_restricted_query(col(PlaylistBestScore.user_id)),
                col(PlaylistBestScore.score).has(col(Score.passed).is_(True)) if is_playlist else True,
            )
        )
    ).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    resp = await ScoreModel.transform(
        score_record.score,
        includes=[
            *Score.MULTIPLAYER_BASE_INCLUDES,
            "position",
            "scores_around",
        ],
        playlist_id=playlist_id,
        room_id=room_id,
        is_playlist=is_playlist,
    )
    return resp


@router.put(
    "/score-pins/{score_id}",
    status_code=204,
    name="Pin score",
    description="\nPin a score to the user's profile (in order).",
    tags=["Scores"],
)
async def pin_score(
    db: Database,
    current_user: ClientUser,
    user_cache_service: UserCacheService,
    score_id: Annotated[int, Path(description="Score ID")],
):
    """Pin a score to the user's profile.

    Args:
        db: Database session dependency.
        current_user: The authenticated client user.
        user_cache_service: User cache service.
        score_id: The score ID to pin.

    Raises:
        RequestError: If the score is not found.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id
    await lock_user(db, user_id)

    score_record = (
        await db.exec(
            select(Score)
            .where(
                Score.id == score_id,
                Score.user_id == user_id,
                col(Score.passed).is_(True),
            )
            .with_for_update()
        )
    ).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    if score_record.pinned_order > 0:
        return

    next_order = (
        (
            await db.exec(
                select(Score.pinned_order)
                .where(Score.user_id == user_id, Score.gamemode == score_record.gamemode, Score.pinned_order > 0)
                .order_by(col(Score.pinned_order).desc())
                .limit(1)
                .with_for_update()
            )
        ).first()
        or 0
    ) + 1
    score_record.pinned_order = next_order
    gamemode = score_record.gamemode
    await db.commit()
    await user_cache_service.invalidate_user_scores_cache(user_id, gamemode)


@router.delete(
    "/score-pins/{score_id}",
    status_code=204,
    name="Unpin score",
    description="\nUnpin a score from the user's profile.",
    tags=["Scores"],
)
async def unpin_score(
    db: Database,
    user_cache_service: UserCacheService,
    score_id: Annotated[int, Path(description="Score ID")],
    current_user: ClientUser,
):
    """Unpin a score from the user's profile.

    Args:
        db: Database session dependency.
        user_cache_service: User cache service.
        score_id: The score ID to unpin.
        current_user: The authenticated client user.

    Raises:
        RequestError: If the score is not found.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id
    await lock_user(db, user_id)

    score_record = (
        await db.exec(select(Score).where(Score.id == score_id, Score.user_id == user_id).with_for_update())
    ).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    if score_record.pinned_order == 0:
        return
    changed_score = (
        await db.exec(
            select(Score)
            .where(
                Score.user_id == user_id,
                Score.pinned_order > score_record.pinned_order,
                Score.gamemode == score_record.gamemode,
            )
            .with_for_update()
        )
    ).all()
    for s in changed_score:
        s.pinned_order -= 1
    score_record.pinned_order = 0
    gamemode = score_record.gamemode
    await db.commit()
    await user_cache_service.invalidate_user_scores_cache(user_id, gamemode)


@router.post(
    "/score-pins/{score_id}/reorder",
    status_code=204,
    name="Reorder pinned score",
    description=(
        "\nReorder the display order of a pinned score. Provide only one of after_score_id or before_score_id."
    ),
    tags=["Scores"],
)
async def reorder_score_pin(
    db: Database,
    user_cache_service: UserCacheService,
    current_user: ClientUser,
    score_id: Annotated[int, Path(description="Score ID")],
    after_score_id: Annotated[int | None, Body(description="Place after this score")] = None,
    before_score_id: Annotated[int | None, Body(description="Place before this score")] = None,
):
    """Reorder a pinned score.

    Args:
        db: Database session dependency.
        user_cache_service: User cache service.
        current_user: The authenticated client user.
        score_id: The score ID to reorder.
        after_score_id: Place after this score ID.
        before_score_id: Place before this score ID.

    Raises:
        RequestError: If score not found, not pinned, or invalid parameters.
    """
    # Get user ID immediately to avoid lazy loading issues
    user_id = current_user.id
    await lock_user(db, user_id)

    score_record = (
        await db.exec(select(Score).where(Score.id == score_id, Score.user_id == user_id).with_for_update())
    ).first()
    if not score_record:
        raise RequestError(ErrorType.SCORE_NOT_FOUND)

    if score_record.pinned_order == 0:
        raise RequestError(ErrorType.SCORE_NOT_PINNED)

    if (after_score_id is None) == (before_score_id is None):
        raise RequestError(
            ErrorType.INVALID_REQUEST,
            {"error": "Either after_score_id or before_score_id must be provided (but not both)"},
        )

    all_pinned_scores = (
        await db.exec(
            select(Score)
            .where(
                Score.user_id == current_user.id,
                Score.pinned_order > 0,
                Score.gamemode == score_record.gamemode,
            )
            .order_by(col(Score.pinned_order), col(Score.id))
            .with_for_update()
        )
    ).all()

    reference_score_id = after_score_id if after_score_id is not None else before_score_id
    if reference_score_id == score_id:
        return

    reference_score = next((s for s in all_pinned_scores if s.id == reference_score_id), None)
    if not reference_score:
        detail = "After score not found" if after_score_id else "Before score not found"
        raise RequestError(ErrorType.SCORE_NOT_FOUND, {"error": detail})

    ordered_scores = [score for score in all_pinned_scores if score.id != score_id]
    reference_index = ordered_scores.index(reference_score)
    ordered_scores.insert(reference_index + (after_score_id is not None), score_record)
    for order, score in enumerate(ordered_scores, start=1):
        score.pinned_order = order

    gamemode = score_record.gamemode
    await db.commit()
    await user_cache_service.invalidate_user_scores_cache(user_id, gamemode)
