"""Retry score processing independently of the submission request."""

import asyncio
from datetime import timedelta

from app.config import settings
from app.database import Beatmap, Playlist, Room, Score, ScoreProcessingJob, ScoreToken, User
from app.database.achievement import process_achievements
from app.database.item_attempts_count import ItemAttemptsCount
from app.database.playlist_best_score import refresh_pp_playlist_best_score
from app.database.score import calculate_playtime, process_user
from app.database.score_processing import score_job_now
from app.dependencies.database import get_redis, with_db
from app.dependencies.fetcher import get_fetcher
from app.helpers import as_utc, bg_tasks, utcnow
from app.log import log
from app.models.events.score import ScoreProcessedEvent
from app.models.notification import UserAchievementUnlock
from app.models.playlist import WinCondition
from app.models.room import RoomCategory
from app.plugins import hub
from app.service.user_cache_service import refresh_user_cache_background
from app.service.verification_service import lock_user
from app.v2_ipc import get_ipc_client

from redis.exceptions import ResponseError
from sqlmodel import col, select

logger = log("ScoreProcessing")


async def process_pending_scores() -> None:
    async with with_db() as session:
        jobs = (
            await session.exec(
                select(ScoreProcessingJob.score_id, ScoreProcessingJob.stage)
                .where(ScoreProcessingJob.available_at <= score_job_now())
                .order_by(col(ScoreProcessingJob.available_at), col(ScoreProcessingJob.score_id))
                .limit(50)
            )
        ).all()
    for score_id, stage in jobs:
        await process_score_job(score_id, stage)


async def process_score_job(score_id: int, stage: str) -> None:
    try:
        async with with_db() as session:
            user_id = (await session.exec(select(Score.user_id).where(Score.id == score_id))).first()
            if user_id is None:
                return
            # Do not retain a repeatable-read snapshot from before acquiring the user lock.
            await session.rollback()
            # Same lock order as submission, including different scores for the same user.
            await lock_user(session, user_id)
            job = await session.get(ScoreProcessingJob, (score_id, stage), with_for_update=True)
            if job is None or job.available_at > score_job_now():
                return
            score = await session.get(Score, score_id, with_for_update=True, populate_existing=True)
            user = await session.get(User, user_id)
            if score is None or user is None or score.user_id != user_id:
                return
            redis = get_redis()
            gamemode = score.gamemode

            if stage == "statistics":
                # Score submission counts as last-seen activity.
                activity_time = utcnow()
                if user.last_visit is None or as_utc(activity_time) > as_utc(user.last_visit):
                    user.last_visit = activity_time
                    session.add(user)
                if not score.processed:
                    beatmap = await session.get(Beatmap, score.beatmap_id)
                    if beatmap is None:
                        raise RuntimeError("Score beatmap is unavailable")
                    await process_user(
                        session, redis, await get_fetcher(), user, score, beatmap.total_length, beatmap.beatmap_status
                    )
                    room = await session.get(Room, score.room_id) if score.room_id is not None else None
                    if room is not None:
                        is_realtime = room.category == RoomCategory.REALTIME
                        item = (
                            await session.get(Playlist, score.playlist_item_id)
                            if score.playlist_item_id is not None
                            else None
                        )
                        if item is not None and item.room_id == room.id and item.win_condition == WinCondition.PP:
                            await refresh_pp_playlist_best_score(room.id, item.id, user_id, is_realtime, session)
                        await ItemAttemptsCount.get_or_create(room.id, user_id, session, include_failed=is_realtime)
                session.add(ScoreProcessingJob(score_id=score_id, stage="notification"))
            elif stage == "achievements":
                # Some medals depend on the play count and PP written by statistics.
                if not score.processed:
                    job.available_at = score_job_now() + timedelta(seconds=5)
                    await session.commit()
                    return
                for notification in await process_achievements(session, score_id, commit=False):
                    session.add(
                        ScoreProcessingJob(
                            score_id=score_id,
                            stage=f"medal:{notification.achievement_id}",
                            payload=notification.model_dump(mode="json"),
                        )
                    )
            elif stage.startswith("medal:"):
                notification = UserAchievementUnlock.model_validate(job.payload)
                if settings.enable_v2_ipc:
                    subscribers = await get_ipc_client().send_notice(
                        "realtime", "new_notification", notification.to_ipc_dump()
                    )
                else:
                    subscribers = await redis.publish("chat:notification", notification.model_dump_json())
                if not subscribers:
                    raise RuntimeError("No achievement notification subscriber is online")
            elif stage == "notification":
                beatmap = await session.get(Beatmap, score.beatmap_id)
                token = (await session.exec(select(ScoreToken.id).where(ScoreToken.score_id == score_id))).first()
                if beatmap is not None and token is not None:
                    playtime, valid = calculate_playtime(score, beatmap.total_length)
                    if valid:
                        # A score token represents one play. Redis stream IDs deduplicate delivery on retry.
                        try:
                            await redis.xadd(f"score:existed_time:{token}", {"time": playtime}, id="1-0")
                        except ResponseError as exc:
                            if "equal or smaller" not in str(exc):
                                raise
                if settings.enable_v2_ipc:
                    subscribers = await get_ipc_client().send_notice(
                        "realtime", "score_processed", {"score_id": score_id}
                    )
                else:
                    subscribers = await redis.publish("osu-channel:score:processed", f'{{"ScoreId": {score_id}}}')
                if not subscribers and settings.enable_v2_ipc:
                    raise RuntimeError("No score notification subscriber is online")
                hub.emit(ScoreProcessedEvent(score=score.to_score_data()))
            else:
                raise ValueError(f"Unknown score processing stage: {stage}")

            await session.delete(job)
            await session.commit()
        if stage == "statistics":
            # Refresh outside the user-locked transaction to avoid self-deadlock
            # on the lazer_users row lock.
            bg_tasks.add_task(refresh_user_cache_background, redis, user_id, gamemode)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("Score {} stage {} failed", score_id, stage)
        try:
            async with with_db() as session:
                job = await session.get(ScoreProcessingJob, (score_id, stage), with_for_update=True)
                if job is not None and job.available_at <= score_job_now():
                    job.attempts += 1
                    job.available_at = score_job_now() + timedelta(seconds=min(300, 2 ** min(job.attempts, 9)))
                    await session.commit()
        except Exception:
            logger.exception("Could not persist retry delay for score {} stage {}", score_id, stage)
