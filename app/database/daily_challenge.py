"""Daily challenge statistics database models.

This module tracks user participation and streaks in daily challenges.
"""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from app.helpers import are_adjacent_weeks, are_same_weeks, utcnow
from app.models.model import UTCBaseModel

from sqlalchemy.orm import Mapped
from sqlmodel import Column, DateTime, Field, ForeignKey, Integer, Relationship, SQLModel, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    from .user import User


class DailyChallengeStatsBase(SQLModel, UTCBaseModel):
    """Base fields for daily challenge statistics."""

    daily_streak_best: int = Field(default=0)
    daily_streak_current: int = Field(default=0)
    last_update: datetime | None = Field(default=None, sa_column=Column(DateTime))
    last_day_streak: datetime | None = Field(default=None, sa_column=Column(DateTime), exclude=True)
    last_weekly_streak: datetime | None = Field(default=None, sa_column=Column(DateTime))
    playcount: int = Field(default=0)
    top_10p_placements: int = Field(default=0)
    top_50p_placements: int = Field(default=0)
    weekly_streak_best: int = Field(default=0)
    weekly_streak_current: int = Field(default=0)


class DailyChallengeStats(DailyChallengeStatsBase, table=True):
    """Database table for daily challenge statistics per user."""

    __tablename__: str = "daily_challenge_stats"

    user_id: int | None = Field(
        default=None,
        sa_column=Column(
            Integer,
            ForeignKey("lazer_users.id"),
            unique=True,
            index=True,
            primary_key=True,
        ),
    )
    user: Mapped["User"] = Relationship(back_populates="daily_challenge_stats")


class DailyChallengeStatsResp(DailyChallengeStatsBase):
    """Response model for daily challenge statistics."""

    user_id: int

    @classmethod
    def from_db(
        cls,
        obj: DailyChallengeStats,
    ) -> "DailyChallengeStatsResp":
        stats = cls.model_validate(obj)
        stats.last_update = obj.last_day_streak
        return stats


async def process_daily_challenge_score(session: AsyncSession, user_id: int, room_id: int, playlist_id: int):
    """Update daily challenge statistics for a user after a score submission.

    Args:
        session: Database session.
        user_id: The ID of the user who submitted the score.
        room_id: The ID of the room where the score was submitted.
        playlist_id: The actual playlist item ID.
    """
    from .playlist_best_score import PlaylistBestScore

    score = (
        await session.exec(
            select(PlaylistBestScore)
            .where(
                PlaylistBestScore.user_id == user_id,
                PlaylistBestScore.room_id == room_id,
                PlaylistBestScore.playlist_id == playlist_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).first()
    if not score or not score.score.passed:
        return
    stats = await session.get(DailyChallengeStats, user_id, with_for_update=True, populate_existing=True)
    if not stats:
        stats = DailyChallengeStats(user_id=user_id)
        session.add(stats)

    now = utcnow()
    last_day = stats.last_day_streak.replace(tzinfo=UTC).date() if stats.last_day_streak else None
    if last_day == now.date():
        return
    stats.playcount += 1
    if last_day == now.date() - timedelta(days=1):
        stats.daily_streak_current += 1
    else:
        stats.daily_streak_current = 1
    stats.daily_streak_best = max(stats.daily_streak_current, stats.daily_streak_best)
    if stats.last_weekly_streak is None:
        stats.weekly_streak_current = 1
        stats.weekly_streak_best = max(stats.weekly_streak_best, 1)
    elif are_same_weeks(stats.last_weekly_streak, now):
        pass
    elif are_adjacent_weeks(stats.last_weekly_streak, now):
        stats.weekly_streak_current += 1
        stats.weekly_streak_best = max(stats.weekly_streak_current, stats.weekly_streak_best)
    else:
        stats.weekly_streak_current = 1
        stats.weekly_streak_best = max(stats.weekly_streak_current, stats.weekly_streak_best)
    stats.last_update = now
    stats.last_day_streak = now
    stats.last_weekly_streak = now
