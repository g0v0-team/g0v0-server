"""Shared queries and batch serialization for user rankings.

This module is the single source of truth for who appears in a user ranking,
in which order, and how a page is serialized. Both the ranking endpoints (on
cache miss) and the ranking cache refresh task use it, so cached and live
pages are guaranteed to match.

Ranks are computed with window queries for a whole page (or a whole ruleset)
at a time instead of one window query per row, and ``RankHistory`` is only
written by the daily ``calculate_user_rank`` task.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Literal, cast

from app.database.best_scores import BestScore
from app.database.rank_history import RankHistory
from app.database.score import Score, ScoreModel, get_best_ids
from app.database.statistics import UserStatistics, UserStatisticsModel, history_rank_wheres, pp_rank_order
from app.database.user import User
from app.helpers import utcnow
from app.models.score import GameMode

from sqlalchemy import (
    ColumnElement,
    func,
    select as sa_select,
)
from sqlalchemy.orm import selectinload
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

RANKING_PAGE_SIZE = 50
TOP_SCORE_PAGE_SIZE = 50
RankingType = Literal["performance", "score"]


@dataclass(slots=True)
class RankMap:
    """Precomputed global and per-country PP ranks for one ruleset.

    ``history_global_ranks`` holds the ranks under historical eligibility
    (restricted users included) so the 30-day rank delta can be computed
    without re-running the whole-ruleset window query for every page.
    """

    global_ranks: dict[int, int] = field(default_factory=dict)
    country_ranks: dict[int, int] = field(default_factory=dict)
    history_global_ranks: dict[int, int] | None = None


def ranking_wheres(ruleset: GameMode, country: str | None = None) -> list[ColumnElement[bool]]:
    """Build the filter shared by page queries, counts and rank windows.

    Restricted users are excluded from rankings (and therefore from ranks and
    totals) consistently, both in the endpoints and in the cache refresh.
    """
    wheres: list[ColumnElement[bool]] = [
        col(UserStatistics.mode) == ruleset,
        col(UserStatistics.pp) > 0,
        col(UserStatistics.is_ranked).is_(True),
        ~User.is_restricted_query(col(UserStatistics.user_id)),
    ]
    if country:
        wheres.append(col(UserStatistics.user).has(country_code=country.upper()))
    return wheres


def _ranking_order(type: RankingType) -> tuple[Any, ...]:
    # user_id is the final tie-breaker: without it MySQL may order tied rows
    # differently between pages, so a user could be paged twice (or skipped)
    # and the positional rank would not match the rank windows.
    if type == "performance":
        return pp_rank_order()
    return (col(UserStatistics.ranked_score).desc(), col(UserStatistics.user_id).asc())


async def fetch_country_ranking(
    session: AsyncSession,
    ruleset: GameMode,
    sort: RankingType = "performance",
) -> list[dict[str, Any]]:
    """Aggregate per-country ranking statistics in a single GROUP BY query.

    Args:
        session: Database session.
        ruleset: Game mode.
        sort: Sort key (``performance`` by summed pp, ``score`` by ranked score).

    Returns:
        One dict per country with non-empty code, sorted descending.
    """
    rows = (
        await session.execute(
            sa_select(
                col(User.country_code),
                func.count(),
                func.coalesce(func.sum(UserStatistics.play_count), 0),
                func.coalesce(func.sum(UserStatistics.ranked_score), 0),
                func.coalesce(func.sum(UserStatistics.pp), 0),
            )
            .join(User, col(User.id) == col(UserStatistics.user_id))
            .where(
                col(UserStatistics.mode) == ruleset,
                col(UserStatistics.pp) > 0,
                col(User.is_active).is_(True),
                col(User.country_code).is_not(None),
                col(User.country_code) != "",
                ~User.is_restricted_query(col(UserStatistics.user_id)),
            )
            .group_by(col(User.country_code))
        )
    ).all()

    countries: list[dict[str, Any]] = [
        {
            "code": country_code,
            "active_users": int(active_users),
            "play_count": int(play_count),
            "ranked_score": int(ranked_score),
            "performance": round(float(performance)),
        }
        for country_code, active_users, play_count, ranked_score, performance in rows
        if country_code
    ]
    sort_key = "performance" if sort == "performance" else "ranked_score"
    countries.sort(key=lambda item: item[sort_key], reverse=True)
    return countries


async def count_ranking(session: AsyncSession, ruleset: GameMode, country: str | None = None) -> int:
    """Count the ranked users matching the ranking filters."""
    result = await session.exec(
        select(func.count()).select_from(UserStatistics).where(*ranking_wheres(ruleset, country))
    )
    return int(result.one())


async def compute_profile_rank_map(session: AsyncSession, ruleset: GameMode) -> RankMap:
    """Compute global and per-country PP ranks for profile statistics in bulk.

    Unlike :func:`compute_rank_map`, this matches the filters of
    :func:`app.database.statistics.get_rank`: restricted users are included, so
    passing the map to ``UserStatisticsModel.transform`` yields the same ranks
    as the per-user fallback query.
    """
    pp_order = pp_rank_order()
    query = (
        select(
            col(UserStatistics.user_id),
            col(User.country_code),
            func.row_number().over(order_by=pp_order).label("global_rank"),
            func.row_number().over(partition_by=col(User.country_code), order_by=pp_order).label("country_rank"),
        )
        .join(User, col(User.id) == col(UserStatistics.user_id))
        .where(*history_rank_wheres(ruleset))
    )
    rows = (await session.exec(query)).all()

    rank_map = RankMap()
    for user_id, country_code, global_rank, country_rank in rows:
        rank_map.global_ranks[int(user_id)] = int(global_rank)
        if country_code:
            rank_map.country_ranks[int(user_id)] = int(country_rank)
        elif country_code is None:
            # get_rank(country=None) falls back to the global rank.
            rank_map.country_ranks[int(user_id)] = int(global_rank)
    return rank_map


async def compute_history_global_ranks(session: AsyncSession, ruleset: GameMode) -> dict[int, int]:
    """Global PP ranks under the historical eligibility rules.

    Restricted users are included, matching the daily ``RankHistory`` writer.
    Computed once per ruleset so pages do not each run the whole-ruleset window
    query just to resolve the 30-day rank delta.
    """
    query = select(
        col(UserStatistics.user_id),
        func.row_number().over(order_by=pp_rank_order()).label("rank"),
    ).where(*history_rank_wheres(ruleset))
    rows = (await session.exec(query)).all()
    return {int(user_id): int(rank) for user_id, rank in rows}


async def compute_rank_map(session: AsyncSession, ruleset: GameMode) -> RankMap:
    """Compute global and per-country PP ranks for every ranked user.

    One window query per ruleset replaces one window query per serialized row:
    the windows are evaluated once for the whole refresh and then looked up.
    The historical-eligibility ranks are computed once as well so cached pages
    never re-run the window query for the 30-day rank delta.
    """
    pp_order = pp_rank_order()
    query = (
        select(
            col(UserStatistics.user_id),
            col(User.country_code),
            func.row_number().over(order_by=pp_order).label("global_rank"),
            func.row_number().over(partition_by=col(User.country_code), order_by=pp_order).label("country_rank"),
        )
        .join(User, col(User.id) == col(UserStatistics.user_id))
        .where(*ranking_wheres(ruleset))
    )
    rows = (await session.exec(query)).all()

    rank_map = RankMap()
    for user_id, country_code, global_rank, country_rank in rows:
        rank_map.global_ranks[int(user_id)] = int(global_rank)
        if country_code:
            rank_map.country_ranks[int(user_id)] = int(country_rank)
    rank_map.history_global_ranks = await compute_history_global_ranks(session, ruleset)
    return rank_map


async def _batch_ranks(
    session: AsyncSession,
    ruleset: GameMode,
    user_ids: Sequence[int],
    *,
    country: str | None = None,
    per_user_country: bool = False,
    include_restricted: bool = False,
) -> dict[int, int]:
    """PP rank of the given users, evaluated in a single window query.

    Args:
        session: Database session.
        ruleset: Game mode.
        user_ids: Users whose ranks are needed.
        country: Country code to rank within (ignored when
            ``per_user_country`` is set).
        per_user_country: If set, each user is ranked within their own country.
        include_restricted: If set, rank with the historical eligibility rules
            (restricted users included), matching ``RankHistory`` and
            ``get_rank``.

    Returns:
        Mapping of user id to rank; users missing from the mapping are unranked.
    """
    if not user_ids:
        return {}

    pp_order = pp_rank_order()
    if per_user_country:
        country_wheres = history_rank_wheres(ruleset)
        if not include_restricted:
            country_wheres.append(~User.is_restricted_query(col(UserStatistics.user_id)))
        inner = (
            select(
                col(UserStatistics.user_id).label("user_id"),
                func.row_number().over(partition_by=col(User.country_code), order_by=pp_order).label("rank"),
            )
            .join(User, col(User.id) == col(UserStatistics.user_id))
            .where(*country_wheres)
        )
    else:
        wheres = history_rank_wheres(ruleset) if include_restricted else ranking_wheres(ruleset, country)
        inner = select(
            col(UserStatistics.user_id).label("user_id"),
            func.row_number().over(order_by=pp_order).label("rank"),
        ).where(*wheres)

    subq = inner.subquery()
    rows = (await session.exec(select(subq.c.user_id, subq.c.rank).where(subq.c.user_id.in_(user_ids)))).all()
    return {int(user_id): int(rank) for user_id, rank in rows}


async def batch_global_ranks(session: AsyncSession, ruleset: GameMode, user_ids: Sequence[int]) -> dict[int, int]:
    """Global PP rank of the given users."""
    return await _batch_ranks(session, ruleset, user_ids)


async def batch_country_ranks(session: AsyncSession, ruleset: GameMode, user_ids: Sequence[int]) -> dict[int, int]:
    """PP rank of the given users within each user's own country."""
    return await _batch_ranks(session, ruleset, user_ids, per_user_country=True)


async def batch_history_ranks(session: AsyncSession, ruleset: GameMode, user_ids: Sequence[int]) -> dict[int, int]:
    """Current PP rank of the given users as recorded by the daily rank task.

    Restricted users are included so historical ``RankHistory`` entries and the
    current rank used for the 30-day delta share the same eligibility rules.
    """
    return await _batch_ranks(session, ruleset, user_ids, include_restricted=True)


async def _rank_changes_since_30_days(
    session: AsyncSession,
    ruleset: GameMode,
    user_ids: Sequence[int],
    current_ranks: Mapping[int, int] | None = None,
) -> dict[int, int]:
    """Rank change over the last 30 days for a page, batched in two queries.

    ``current_ranks`` may hold the ranks precomputed once per ruleset (see
    :func:`compute_history_global_ranks`); users missing from it are filled in
    with a page-scoped batch query.
    """
    since = (utcnow() - timedelta(days=30)).date()
    best_rows = (
        await session.exec(
            select(col(RankHistory.user_id), func.max(RankHistory.rank))
            .where(
                col(RankHistory.user_id).in_(user_ids),
                col(RankHistory.mode) == ruleset,
                col(RankHistory.date) > since,
            )
            .group_by(col(RankHistory.user_id))
        )
    ).all()
    best_ranks = {int(user_id): int(rank) for user_id, rank in best_rows if rank is not None}

    resolved_ranks: dict[int, int]
    if current_ranks is None:
        resolved_ranks = await batch_history_ranks(session, ruleset, user_ids)
    else:
        resolved_ranks = {user_id: current_ranks[user_id] for user_id in user_ids if user_id in current_ranks}
        missing = [user_id for user_id in user_ids if user_id not in resolved_ranks]
        if missing:
            resolved_ranks.update(await batch_history_ranks(session, ruleset, missing))

    changes: dict[int, int] = {}
    for user_id in user_ids:
        current = resolved_ranks.get(user_id)
        best = best_ranks.get(user_id)
        changes[user_id] = best - current if (best is not None and current is not None) else 0
    return changes


async def fetch_ranking_page(
    session: AsyncSession,
    ruleset: GameMode,
    type: RankingType,
    *,
    country: str | None = None,
    page: int = 1,
    total: int | None = None,
    rank_map: RankMap | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Query one page of a user ranking and serialize it.

    Args:
        session: Database session.
        ruleset: Game mode.
        type: Ranking type (``performance`` or ``score``).
        country: Optional country code filter.
        page: Page number, 1-indexed.
        total: Precomputed total number of ranked users; counted when omitted.
        rank_map: Precomputed ranks for the ruleset. Looked up when provided,
            otherwise computed for the page in two extra window queries.

    Returns:
        The serialized rows of the page and the total number of ranked users.
    """
    if total is None:
        total = await count_ranking(session, ruleset, country)

    offset = (page - 1) * RANKING_PAGE_SIZE
    statistics_rows = (
        await session.exec(
            select(UserStatistics)
            .options(selectinload(UserStatistics.user))
            .where(*ranking_wheres(ruleset, country))
            .order_by(*_ranking_order(type))
            .limit(RANKING_PAGE_SIZE)
            .offset(offset)
        )
    ).all()
    if not statistics_rows:
        return [], total

    user_ids = [statistics.user_id for statistics in statistics_rows]

    global_ranks: Mapping[int, int | None]
    country_ranks: Mapping[int, int | None] | None = None
    if rank_map is not None:
        global_map: dict[int, int | None] = {user_id: rank_map.global_ranks.get(user_id) for user_id in user_ids}
        # The shared map is built before the page is queried, so a user who
        # gained PP or left the ranked set in between can be missing from it.
        # Fill those gaps with a page-scoped batch query instead of caching a
        # null rank.
        missing_global = [user_id for user_id in user_ids if global_map[user_id] is None]
        if missing_global:
            global_map.update(await batch_global_ranks(session, ruleset, missing_global))
        global_ranks = global_map
        if country:
            country_map: dict[int, int | None] = {user_id: rank_map.country_ranks.get(user_id) for user_id in user_ids}
            missing_country = [user_id for user_id in user_ids if country_map[user_id] is None]
            if missing_country:
                country_map.update(await batch_country_ranks(session, ruleset, missing_country))
            country_ranks = country_map
    else:
        global_ranks = await batch_global_ranks(session, ruleset, user_ids)
        if country:
            country_ranks = await batch_country_ranks(session, ruleset, user_ids)

    includes = UserStatistics.RANKING_INCLUDES.copy()
    rank_changes: Mapping[int, int] | None = None
    if type == "performance":
        includes.append("rank_change_since_30_days")
        rank_changes = await _rank_changes_since_30_days(
            session,
            ruleset,
            user_ids,
            current_ranks=rank_map.history_global_ranks if rank_map is not None else None,
        )
    if country:
        includes.append("country_rank")

    rows = await UserStatisticsModel.transform_many(
        statistics_rows,
        includes=includes,
        global_ranks=global_ranks,
        country_ranks=country_ranks,
        rank_changes=rank_changes,
    )
    return cast("list[dict[str, Any]]", rows), total


async def fetch_top_scores_page(
    session: AsyncSession,
    ruleset: GameMode,
    page: int = 1,
) -> list[dict[str, Any]]:
    """Query and serialize one page of top scores.

    Pages are offset-based with a deterministic ``(pp, id)`` order so ties
    never duplicate or skip scores across pages. Relations used by the score
    transform are eager-loaded and ``best_id`` is batched into one window query
    instead of running a window query per row.
    """
    wheres = [
        col(Score.gamemode) == ruleset,
        col(Score.id).in_(select(col(BestScore.score_id)).where(col(BestScore.gamemode) == ruleset)),
    ]
    scores = (
        await session.exec(
            select(Score)
            .options(
                selectinload(Score.beatmap),
                selectinload(Score.user).selectinload(User.team_membership),
            )
            .where(*wheres)
            .order_by(col(Score.pp).desc(), col(Score.id).desc())
            .limit(TOP_SCORE_PAGE_SIZE)
            .offset((page - 1) * TOP_SCORE_PAGE_SIZE)
        )
    ).all()
    if not scores:
        return []

    best_ids = await get_best_ids(session, scores)
    rows = await ScoreModel.transform_many(
        scores,
        includes=ScoreModel.DEFAULT_SCORE_INCLUDES,
        best_ids=best_ids,
    )
    return cast("list[dict[str, Any]]", rows)
