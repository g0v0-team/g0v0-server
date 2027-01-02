"""Total score best scores database models.

This module tracks users' best total scores for each beatmap/mode combination.
"""

from typing import TYPE_CHECKING

from app.config import settings
from app.models.score import GameMode, Rank

from .statistics import UserStatistics
from .user import User

from sqlalchemy import Index
from sqlalchemy.orm import Mapped
from sqlmodel import JSON, BigInteger, Column, Field, ForeignKey, Integer, Relationship, SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    from .beatmap import Beatmap
    from .score import Score


class TotalScoreBestScore(SQLModel, table=True):
    """Tracks users' best total scores for ranking purposes."""

    __tablename__: str = "total_score_best_scores"
    __table_args__ = (
        Index("ix_total_score_best_scores_user_mode_score", "user_id", "gamemode", "score_id"),
        Index("ix_total_score_best_scores_beatmap_mode_score", "beatmap_id", "gamemode", "total_score"),
    )
    user_id: int = Field(sa_column=Column(Integer, ForeignKey("lazer_users.id"), index=True))
    score_id: int = Field(sa_column=Column(BigInteger, ForeignKey("scores.id"), primary_key=True))
    beatmap_id: int = Field(foreign_key="beatmaps.id", index=True)
    gamemode: GameMode = Field(index=True)
    total_score: int = Field(default=0, sa_column=Column(BigInteger))
    mods: list[str] = Field(
        default_factory=list,
        sa_column=Column(JSON),
    )
    rank: Rank

    user: Mapped[User] = Relationship()
    score: Mapped["Score"] = Relationship(
        sa_relationship_kwargs={
            "foreign_keys": "[TotalScoreBestScore.score_id]",
            "lazy": "joined",
        },
        back_populates="best_score",
    )
    beatmap: Mapped["Beatmap"] = Relationship()

    async def delete(self, session: AsyncSession, replacement: "Score | None" = None):
        from .score import get_user_best_score_in_beatmap

        score = self.score
        if score.score_version is None:
            statistics = await session.get(UserStatistics, (self.user_id, self.gamemode))
            if statistics:
                beatmap = await score.awaitable_attrs.beatmap
                if beatmap.beatmap_status.ranked() or settings.enable_all_beatmap_pp:
                    other = await get_user_best_score_in_beatmap(
                        session, self.beatmap_id, self.user_id, self.gamemode, exclude_id=self.score_id
                    )
                    if score.beats(other):
                        next_best = other.score if other else None
                        if replacement and replacement.beats(other):
                            next_best = replacement
                        statistics.replace_ranked_best(score, next_best)
                if score.max_combo == statistics.maximum_combo:
                    await statistics.update_maximum_combo(session, score.id)

        if replacement:
            session.add(replacement.to_total_best())
        await session.delete(self)
