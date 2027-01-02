"""Failed score recalculation scheduled task.

Processes scores that failed PP calculation during submission
and retries the calculation. Updates user statistics after
successful recalculation.
"""

from app.calculating import CalculateError, pre_fetch_and_calculate_pp
from app.database.item_attempts_count import ItemAttemptsCount
from app.database.room import Room
from app.database.score import Score, calculate_user_pp, rebuild_beatmap_best_pp
from app.database.statistics import UserStatistics
from app.dependencies.database import Database, Redis, get_redis, with_db
from app.dependencies.fetcher import Fetcher, get_fetcher
from app.dependencies.scheduler import get_scheduler
from app.fetcher.beatmap_raw import NoBeatmapError
from app.log import logger
from app.models.room import RoomCategory
from app.models.score import GameMode
from app.service.ranking_cache_service import get_ranking_cache_service
from app.service.user_cache_service import get_user_cache_service
from app.service.verification_service import lock_user

from sqlmodel import select


async def _calculate_batch(
    session: Database, redis: Redis, fetcher: Fetcher, score_ids: set[int]
) -> tuple[dict[int, tuple[int, float]], set[int]]:
    recalculated: dict[int, tuple[int, float]] = {}
    retries: set[int] = set()
    for score_id in score_ids:
        score = await session.get(Score, score_id)
        # The normal processing job owns the initial PP and best-score entry.
        if score is None or not score.processed:
            continue
        try:
            pp, succeeded = await pre_fetch_and_calculate_pp(score, session, redis, fetcher, raise_when_not_found=True)
        except NoBeatmapError:
            logger.warning("Beatmap {} not found for score {}, skipping", score.beatmap_id, score_id)
            continue
        except CalculateError as exc:
            logger.warning("PP calculation failed for score {}: {}", score_id, exc)
            retries.add(score_id)
            continue
        if succeeded:
            recalculated[score_id] = (score.user_id, pp)
        else:
            retries.add(score_id)
    return recalculated, retries


async def _apply_recalculated_pp(
    session: Database, recalculated: dict[int, tuple[int, float]]
) -> set[tuple[int, GameMode]]:
    # Start a fresh snapshot after fetching, then take the same locks as normal score processing.
    await session.rollback()
    for user_id in sorted({uid for uid, _ in recalculated.values()}):
        await lock_user(session, user_id)

    affected_maps = set()
    affected_rooms = set()
    for score_id, (user_id, pp) in recalculated.items():
        score = await session.get(Score, score_id, with_for_update=True, populate_existing=True)
        if score is None or score.user_id != user_id or not score.processed:
            continue
        score.pp = pp
        affected_maps.add((user_id, score.gamemode, score.beatmap_id))
        if score.room_id is not None:
            affected_rooms.add((user_id, score.room_id))
        logger.debug("Staged recalculated PP for score {}: {}", score_id, pp)

    await session.flush()
    for user_id, room_id in sorted(affected_rooms):
        category = (await session.exec(select(Room.category).where(Room.id == room_id))).first()
        if category is not None:
            await ItemAttemptsCount.get_or_create(
                room_id, user_id, session, include_failed=category == RoomCategory.REALTIME
            )

    for user_id, gamemode, beatmap_id in affected_maps:
        await rebuild_beatmap_best_pp(session, user_id, gamemode, beatmap_id)
    await session.flush()

    affected = {(uid, mode) for uid, mode, _ in affected_maps}
    for user_id, gamemode in affected:
        stats = (
            await session.exec(
                select(UserStatistics).where(UserStatistics.user_id == user_id, UserStatistics.mode == gamemode)
            )
        ).first()
        if stats:
            stats.pp, stats.hit_accuracy = await calculate_user_pp(session, user_id, gamemode)
    return affected


async def _invalidate_recalculated_caches(redis: Redis, affected: set[tuple[int, GameMode]]) -> None:
    if not affected:
        return
    await get_user_cache_service(redis).invalidate_score_batch({uid for uid, _ in affected})
    await get_ranking_cache_service(redis).invalidate_performance_cache({mode for _, mode in affected})


@get_scheduler().scheduled_job("interval", id="recalculate_failed_score", minutes=5)
async def recalculate_failed_score() -> None:
    """Recalculate PP for scores that previously failed calculation.

    Runs every 5 minutes to process the score recalculation queue.
    Scores are re-queued if calculation fails again.
    """
    redis = get_redis()
    fetcher = await get_fetcher()
    retry_ids: set[int] = set()
    batch_ids: set[int] = set()
    try:
        while scores := await redis.lpop("score:need_recalculate", 100):
            if isinstance(scores, str | bytes):
                scores = [scores]
            for raw in scores:
                try:
                    batch_ids.add(int(raw))
                except ValueError:
                    logger.warning("Ignoring invalid score ID in the recalculation queue")
            async with with_db() as session:
                recalculated, retries = await _calculate_batch(session, redis, fetcher, batch_ids)
                affected = await _apply_recalculated_pp(session, recalculated)
                await session.commit()
                retry_ids.update(retries)
                batch_ids.clear()
            await _invalidate_recalculated_caches(redis, affected)
    finally:
        # LPOP removes the entire batch before database work. Retain uncommitted
        # scores and defer retries until this run finishes to avoid a tight loop.
        retry_ids.update(batch_ids)
        if retry_ids:
            await redis.rpush("score:need_recalculate", *retry_ids)
