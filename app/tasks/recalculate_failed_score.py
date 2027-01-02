"""Failed score recalculation scheduled task.

Processes scores that failed PP calculation during submission
and retries the calculation. Updates user statistics after
successful recalculation.
"""

from app.calculating import CalculateError, pre_fetch_and_calculate_pp
from app.database.score import Score, calculate_user_pp
from app.database.statistics import UserStatistics
from app.dependencies.database import get_redis, with_db
from app.dependencies.fetcher import get_fetcher
from app.dependencies.scheduler import get_scheduler
from app.fetcher.beatmap_raw import NoBeatmapError
from app.log import logger

from sqlmodel import select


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
            affected_users = set()
            async with with_db() as session:
                for score_id in batch_ids:
                    score = await session.get(Score, score_id)
                    if score is None:
                        continue
                    try:
                        pp, succeeded = await pre_fetch_and_calculate_pp(
                            score, session, redis, fetcher, raise_when_not_found=True
                        )
                    except NoBeatmapError:
                        logger.warning("Beatmap {} not found for score {}, skipping", score.beatmap_id, score_id)
                        continue
                    except CalculateError as exc:
                        logger.warning("PP calculation failed for score {}: {}", score_id, exc)
                        retry_ids.add(score_id)
                        continue
                    if not succeeded:
                        retry_ids.add(score_id)
                        continue
                    score.pp = pp
                    affected_users.add((score.user_id, score.gamemode))
                    logger.info("Recalculated PP for score {}: {}", score_id, pp)

                for user_id, gamemode in affected_users:
                    stats = (
                        await session.exec(
                            select(UserStatistics).where(
                                UserStatistics.user_id == user_id, UserStatistics.mode == gamemode
                            )
                        )
                    ).first()
                    if stats:
                        stats.pp, stats.hit_accuracy = await calculate_user_pp(session, user_id, gamemode)
                await session.commit()
                batch_ids.clear()
    finally:
        # LPOP removes the entire batch before database work. Retain uncommitted
        # scores and defer retries until this run finishes to avoid a tight loop.
        retry_ids.update(batch_ids)
        if retry_ids:
            await redis.rpush("score:need_recalculate", *retry_ids)
