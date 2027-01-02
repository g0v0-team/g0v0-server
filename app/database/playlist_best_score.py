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


async def _locked_playlist_best(
    room_id: int, playlist_id: int, user_id: int, session: AsyncSession
) -> PlaylistBestScore | None:
    return (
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


def _should_replace_playlist_best(
    score: "Score", previous: PlaylistBestScore, is_realtime: bool, win_condition: WinCondition | None
) -> bool:
    if not score.passed and not is_realtime:
        return False
    if score.passed and not previous.score.passed:
        return True
    if win_condition == WinCondition.PP:
        # PP does not exist yet at submission. The statistics job picks the
        # best processed result after calculation, without counting an attempt.
        return False
    if win_condition == WinCondition.ACCURACY:
        if not score.passed and previous.score.passed:
            return False
        current_value, previous_value = score.accuracy, previous.score.accuracy
    elif win_condition == WinCondition.COMBO:
        if not score.passed and previous.score.passed:
            return False
        current_value, previous_value = score.max_combo, previous.score.max_combo
    else:
        # Preserve the existing raw-total rule for score-based realtime items.
        current_value, previous_value = score.total_score, previous.total_score
    return (current_value, -score.id) > (previous_value, -previous.score_id)


async def process_playlist_best_score(
    room_id: int,
    playlist_id: int,
    user_id: int,
    score: "Score",
    is_realtime: bool,
    session: AsyncSession,
    *,
    win_condition: WinCondition | None = None,
):
    """Record one attempt under the user lock and update its best by the item criterion."""
    previous = await _locked_playlist_best(room_id, playlist_id, user_id, session)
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
    elif _should_replace_playlist_best(score, previous, is_realtime, win_condition):
        previous.score_id = score.id
        previous.total_score = score.total_score
    previous.attempts += 1
    await session.flush()


async def refresh_pp_playlist_best_score(
    room_id: int, playlist_id: int, user_id: int, is_realtime: bool, session: AsyncSession
) -> None:
    """Select the best finalized PP result under the same user lock as submission."""
    from .score import Score

    previous = await _locked_playlist_best(room_id, playlist_id, user_id, session)
    scope = (
        Score.room_id == room_id,
        Score.playlist_item_id == playlist_id,
        Score.user_id == user_id,
    )
    best = (
        await session.exec(
            select(Score)
            .where(
                *scope,
                col(Score.processed).is_(True),
                col(Score.passed).is_(True) if not is_realtime else True,
            )
            .order_by(col(Score.passed).desc(), col(Score.pp).desc(), col(Score.id))
            .limit(1)
        )
    ).first()
    if previous is None:
        # Deleting the previous best can remove the attempt row while other
        # submissions still exist. Recreate it from the surviving scores.
        if best is None or not best.passed:
            placeholder = (
                await session.exec(
                    select(Score)
                    .where(*scope)
                    .order_by(
                        col(Score.passed).desc(), col(Score.processed).desc(), col(Score.pp).desc(), col(Score.id)
                    )
                    .limit(1)
                )
            ).first()
            if placeholder is not None and (best is None or placeholder.passed):
                best = placeholder
        if best is not None:
            attempts = (await session.exec(select(func.count()).select_from(Score).where(*scope))).one()
            session.add(
                PlaylistBestScore(
                    user_id=user_id,
                    score_id=best.id,
                    room_id=room_id,
                    playlist_id=playlist_id,
                    total_score=best.total_score if best.passed or is_realtime else 0,
                    attempts=attempts,
                )
            )
            await session.flush()
        return
    if best is None or (previous.score.passed and not best.passed):
        # Keep the passing placeholder if its PP job has not completed yet.
        return
    previous.score_id = best.id
    previous.total_score = best.total_score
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
