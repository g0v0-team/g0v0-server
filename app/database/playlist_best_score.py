"""Playlist best score database models.

This module tracks users' best scores on playlist items in multiplayer rooms.
"""

from typing import TYPE_CHECKING

from app.models.playlist import WinCondition

from .user import User

from sqlalchemy.orm import Mapped
from sqlmodel import BigInteger, Column, Field, ForeignKey, Integer, Relationship, SQLModel, col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    from .score import Score


class PlaylistBestScore(SQLModel, table=True):
    """Tracks best scores for playlist items in multiplayer rooms."""

    __tablename__: str = "playlist_best_scores"

    user_id: int = Field(sa_column=Column(Integer, ForeignKey("lazer_users.id"), index=True))
    score_id: int = Field(sa_column=Column(BigInteger, ForeignKey("scores.id"), primary_key=True))
    room_id: int = Field(foreign_key="rooms.id", index=True)
    playlist_id: int = Field(index=True)
    total_score: int = Field(default=0, sa_column=Column(BigInteger))
    attempts: int = Field(default=0)  # playlist

    user: Mapped[User] = Relationship()
    score: Mapped["Score"] = Relationship(
        sa_relationship_kwargs={
            "foreign_keys": "[PlaylistBestScore.score_id]",
            "lazy": "joined",
        }
    )


async def process_playlist_best_score(
    room_id: int,
    playlist_id: int,
    user_id: int,
    score: "Score",
    is_realtime: bool,
    session: AsyncSession,
):
    """Process and update best score for a playlist item.

    Args:
        room_id: The multiplayer room ID.
        playlist_id: The playlist item ID.
        user_id: The user ID.
        score: The newly saved score.
        is_realtime: Whether failed scores are eligible for the best score.
        session: Database session.
    """
    previous = (
        await session.exec(
            select(PlaylistBestScore)
            .where(
                PlaylistBestScore.room_id == room_id,
                PlaylistBestScore.playlist_id == playlist_id,
                PlaylistBestScore.user_id == user_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).first()
    if previous is None:
        previous = PlaylistBestScore(
            user_id=user_id,
            score_id=score.id,
            room_id=room_id,
            playlist_id=playlist_id,
            # Failed-only rows retain attempt counts without contributing to the leaderboard.
            total_score=score.total_score if score.passed or is_realtime else 0,
        )
        session.add(previous)
    elif (score.passed or is_realtime) and (
        previous.total_score < score.total_score or (score.passed and not previous.score.passed)
    ):
        previous.score_id = score.id
        previous.total_score = score.total_score
    previous.attempts += 1
    await session.flush()


async def get_position(
    room_id: int,
    playlist_id: int,
    score_id: int,
    session: AsyncSession,
    *,
    passing_only: bool = False,
    win_condition: WinCondition | None = None,
) -> int:
    """Get the leaderboard position of a score.

    Args:
        room_id: The multiplayer room ID.
        playlist_id: The playlist item ID.
        score_id: The score ID.
        session: Database session.
        passing_only: Exclude failed scores from the ranking.
        win_condition: The playlist's leaderboard sort criterion.

    Returns:
        The position (1-indexed) of the score on the leaderboard.
    """
    from .score import Score

    order = {
        WinCondition.ACCURACY: col(Score.accuracy),
        WinCondition.COMBO: col(Score.max_combo),
        WinCondition.PP: col(Score.pp),
    }.get(win_condition or WinCondition.SCORE, col(PlaylistBestScore.total_score))
    rownum = (
        func.row_number()
        .over(
            partition_by=(
                col(PlaylistBestScore.playlist_id),
                col(PlaylistBestScore.room_id),
            ),
            order_by=(order.desc(), col(PlaylistBestScore.score_id)),
        )
        .label("row_number")
    )
    subq = (
        select(PlaylistBestScore, rownum)
        .join(Score, col(PlaylistBestScore.score_id) == Score.id)
        .where(
            PlaylistBestScore.playlist_id == playlist_id,
            PlaylistBestScore.room_id == room_id,
            col(Score.passed).is_(True) if passing_only else True,
            ~User.is_restricted_query(col(PlaylistBestScore.user_id)),
        )
        .subquery()
    )
    stmt = select(subq.c.row_number).where(subq.c.score_id == score_id)
    result = await session.exec(stmt)
    s = result.one_or_none()
    return s or 0
