"""User ranking cache service.

Caches user ranking data to reduce database load.
"""

import asyncio
from collections import defaultdict
from collections.abc import Sequence
import json
from typing import TYPE_CHECKING, Literal

from app.config import settings
from app.const import NEW_SCORE_FORMAT_VER
from app.database.statistics import UserStatistics, UserStatisticsModel, ranking_filter
from app.helpers import replace_asset_urls, safe_json_dumps, scan_keys, utcnow
from app.log import logger
from app.models.score import GameMode

from redis.asyncio import Redis
from sqlalchemy import case
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    pass

USER_RANKING_PAGE_SIZE = 50


class RankingCacheService:
    """User ranking cache service.

    Caches performance and score rankings, country rankings,
    and team rankings using Redis.
    """

    def __init__(self, redis: Redis):
        self.redis = redis
        self._refreshing = False
        self._background_tasks: set = set()

    def _get_cache_key(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
        page: int = 1,
    ) -> str:
        """Generate cache key."""
        country_part = f":{country.upper()}" if country else ""
        return f"ranking:{ruleset}:{type}{country_part}:page:{page}"

    def _get_stats_cache_key(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
    ) -> str:
        """Generate statistics cache key."""
        country_part = f":{country.upper()}" if country else ""
        return f"ranking:stats:{ruleset}:{type}{country_part}"

    def _get_country_cache_key(self, ruleset: GameMode, page: int, sort: Literal["performance", "score"]) -> str:
        """Generate country ranking cache key."""
        return f"country_ranking:{ruleset}:{sort}:page:{page}"

    def _get_country_stats_cache_key(self, ruleset: GameMode) -> str:
        """Generate country ranking statistics cache key."""
        return f"country_ranking:stats:{ruleset}"

    def _get_team_cache_key(self, ruleset: GameMode, page: int, sort: Literal["performance", "score"]) -> str:
        """Generate team ranking cache key."""
        return f"team_ranking:{ruleset}:{sort}:page:{page}"

    def _get_team_stats_cache_key(self, ruleset: GameMode) -> str:
        """Generate team ranking statistics cache key."""
        return f"team_ranking:stats:{ruleset}"

    async def get_cached_ranking(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
        page: int = 1,
    ) -> list[dict] | None:
        """Get cached ranking data."""
        try:
            cache_key = self._get_cache_key(ruleset, type, country, page)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached ranking: {e}")
            return None

    async def cache_ranking(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        ranking_data: list[dict],
        country: str | None = None,
        page: int = 1,
        ttl: int | None = None,  # Allow None to use config default
        *,
        raise_on_error: bool = False,
    ) -> None:
        """Cache ranking data."""
        try:
            cache_key = self._get_cache_key(ruleset, type, country, page)
            # Use config file TTL setting
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(ranking_data), ex=ttl)
            logger.debug(f"Cached ranking data for {cache_key}")
        except Exception as e:
            if raise_on_error:
                raise
            logger.error(f"Error caching ranking: {e}")

    async def get_cached_stats(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
    ) -> dict | None:
        """Get cached statistics."""
        try:
            cache_key = self._get_stats_cache_key(ruleset, type, country)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached stats: {e}")
            return None

    async def cache_stats(
        self,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        stats: dict,
        country: str | None = None,
        ttl: int | None = None,  # Allow None to use config default
    ) -> None:
        """Cache statistics."""
        try:
            cache_key = self._get_stats_cache_key(ruleset, type, country)
            # Use config TTL setting, statistics cache time is longer
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60 * 6  # 6x time
            await self.redis.set(cache_key, safe_json_dumps(stats), ex=ttl)
            logger.debug(f"Cached stats for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching stats: {e}")

    async def get_cached_country_ranking(
        self,
        ruleset: GameMode,
        page: int = 1,
        *,
        sort: Literal["performance", "score"] = "performance",
    ) -> list[dict] | None:
        """Get cached country ranking data."""
        try:
            cache_key = self._get_country_cache_key(ruleset, page, sort)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached country ranking: {e}")
            return None

    async def cache_country_ranking(
        self,
        ruleset: GameMode,
        ranking_data: list[dict],
        page: int = 1,
        ttl: int | None = None,
        *,
        sort: Literal["performance", "score"] = "performance",
    ) -> None:
        """Cache country ranking data."""
        try:
            cache_key = self._get_country_cache_key(ruleset, page, sort)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(ranking_data), ex=ttl)
            logger.debug(f"Cached country ranking data for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching country ranking: {e}")

    async def get_cached_team_ranking(
        self,
        ruleset: GameMode,
        page: int = 1,
        *,
        sort: Literal["performance", "score"] = "performance",
    ) -> list[dict] | None:
        """Get cached team ranking data."""
        try:
            cache_key = self._get_team_cache_key(ruleset, page, sort)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached team ranking: {e}")
            return None

    async def cache_team_ranking(
        self,
        ruleset: GameMode,
        ranking_data: list[dict],
        page: int = 1,
        ttl: int | None = None,
        *,
        sort: Literal["performance", "score"] = "performance",
    ) -> None:
        """Cache team ranking data."""
        try:
            cache_key = self._get_team_cache_key(ruleset, page, sort)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(ranking_data), ex=ttl)
            logger.debug(f"Cached team ranking data for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching team ranking: {e}")

    async def get_cached_team_stats(self, ruleset: GameMode) -> dict | None:
        """Get cached team ranking statistics."""
        try:
            cache_key = self._get_team_stats_cache_key(ruleset)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached team stats: {e}")
            return None

    async def cache_team_stats(
        self,
        ruleset: GameMode,
        stats: dict,
        ttl: int | None = None,
    ) -> None:
        """Cache team ranking statistics."""
        try:
            cache_key = self._get_team_stats_cache_key(ruleset)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60 * 6
            await self.redis.set(cache_key, safe_json_dumps(stats), ex=ttl)
            logger.debug(f"Cached team stats for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching team stats: {e}")

    async def get_cached_country_stats(self, ruleset: GameMode) -> dict | None:
        """Get cached country ranking statistics."""
        try:
            cache_key = self._get_country_stats_cache_key(ruleset)
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached country stats: {e}")
            return None

    async def cache_country_stats(
        self,
        ruleset: GameMode,
        stats: dict,
        ttl: int | None = None,
    ) -> None:
        """Cache country ranking statistics."""
        try:
            cache_key = self._get_country_stats_cache_key(ruleset)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60 * 6  # 6x time
            await self.redis.set(cache_key, safe_json_dumps(stats), ex=ttl)
            logger.debug(f"Cached country stats for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching country stats: {e}")

    async def cache_top_scores(self, data: list, ruleset: GameMode, page: int = 1) -> None:
        """Cache top scores for a specific game mode."""
        try:
            cache_key = f"top_scores:{ruleset}:page:{page}"
            ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(data), ex=ttl)
            logger.debug(f"Cached top scores for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching top scores: {e}")

    async def get_cached_top_scores(self, ruleset: GameMode, page: int = 1) -> list[dict] | None:
        """Get cached top scores for a specific game mode."""
        try:
            cache_key = f"top_scores:{ruleset}:page:{page}"
            cached_data = await self.redis.get(cache_key)

            if cached_data:
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting cached top scores: {e}")
            return None

    async def _evict_stale_pages(self, prefix: str, last_page: int, cached_pages: dict[str, list[str]] | None) -> None:
        keys = await scan_keys(self.redis, f"{prefix}:*") if cached_pages is None else cached_pages.get(prefix, [])
        stale_keys = [key for key in keys if (page := key.rpartition(":")[2]).isdecimal() and int(page) > last_page]
        if stale_keys:
            await self.redis.unlink(*stale_keys)

    @staticmethod
    async def _build_ranking_page(
        rows: Sequence[UserStatistics], include: list[str], country: str | None
    ) -> list[dict]:
        ranking_data = []
        for statistics in rows:
            entry = await UserStatisticsModel.transform(statistics, includes=include, user_country=country)
            if settings.enable_asset_proxy:
                try:
                    entry = await replace_asset_urls(entry)
                except Exception as e:
                    logger.warning(f"Asset proxy processing failed for ranking cache: {e}")
            ranking_data.append(entry)
        return ranking_data

    async def refresh_ranking_cache(
        self,
        session: AsyncSession,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
        max_pages: int | None = None,  # Allow None to use config default
        *,
        cached_pages: dict[str, list[str]] | None = None,
    ) -> None:
        """Refresh ranking cache."""
        if self._refreshing:
            logger.debug(f"Ranking cache refresh already in progress for {ruleset}:{type}")
            return

        # Use config file settings
        if max_pages is None:
            max_pages = settings.ranking_cache_max_pages

        self._refreshing = True
        try:
            logger.info(f"Starting ranking cache refresh for {ruleset}:{type}")

            # Build query conditions
            eligible = ranking_filter(ruleset, country)
            include = UserStatistics.RANKING_INCLUDES.copy()

            if type == "performance":
                order_by = col(UserStatistics.pp).desc()
                include.append("rank_change_since_30_days")
            else:
                order_by = col(UserStatistics.ranked_score).desc()

            if country:
                include.append("country_rank")

            # Get total user count for statistics
            total_users_query = select(func.count()).select_from(UserStatistics).where(eligible)
            total_users = (await session.exec(total_users_query)).one()

            # On-demand requests can cache pages beyond the scheduled refresh depth.
            last_page = (total_users + USER_RANKING_PAGE_SIZE - 1) // USER_RANKING_PAGE_SIZE
            prefix = self._get_cache_key(ruleset, type, country).rpartition(":")[0]
            await self._evict_stale_pages(prefix, min(last_page, max_pages), cached_pages)

            # Calculate statistics
            stats = {
                "total": total_users,
                "total_users": total_users,
                "last_updated": utcnow().isoformat(),
                "type": type,
                "ruleset": ruleset,
                "country": country,
            }

            # Cache statistics
            await self.cache_stats(ruleset, type, stats, country)

            # Keep page boundaries stable across commits, even if a player moves up mid-refresh.
            user_id = col(UserStatistics.user_id)
            ordered_ids = (
                await session.exec(
                    select(user_id)
                    .where(eligible)
                    .order_by(order_by, user_id)
                    .limit(max_pages * USER_RANKING_PAGE_SIZE)
                )
            ).all()
            if not ordered_ids:
                await session.commit()
                return

            for start in range(0, len(ordered_ids), USER_RANKING_PAGE_SIZE):
                page = start // USER_RANKING_PAGE_SIZE + 1
                page_ids = ordered_ids[start : start + USER_RANKING_PAGE_SIZE]
                try:
                    positions = {uid: index for index, uid in enumerate(page_ids)}
                    statistics_list = await session.exec(
                        select(UserStatistics)
                        .where(eligible, user_id.in_(page_ids))
                        .order_by(case(positions, value=user_id))
                    )

                    statistics_data = statistics_list.all()
                    if len(statistics_data) != len(page_ids):
                        # A player became ineligible. Let live requests rebuild the affected page.
                        await self.redis.unlink(self._get_cache_key(ruleset, type, country, page))
                        await session.commit()
                        continue

                    # Serialize user.team before commit expires the ORM objects.
                    ranking_data = await self._build_ranking_page(statistics_data, include, country)
                    await self.cache_ranking(ruleset, type, ranking_data, country, page, raise_on_error=True)
                    await session.commit()

                    # Add delay to avoid database overload
                    if start + USER_RANKING_PAGE_SIZE < len(ordered_ids):
                        await asyncio.sleep(0.1)

                except Exception as e:
                    await session.rollback()
                    logger.error(f"Error caching page {page} for {ruleset}:{type}: {e}")

            logger.debug(f"Completed ranking cache refresh for {ruleset}:{type}")

        except Exception as e:
            await session.rollback()
            logger.error(f"Ranking cache refresh failed for {ruleset}:{type}: {e}")
        finally:
            self._refreshing = False

    async def refresh_country_ranking_cache(
        self,
        session: AsyncSession,
        ruleset: GameMode,
        max_pages: int | None = None,
    ) -> None:
        """Refresh country ranking cache."""
        if self._refreshing:
            logger.debug(f"Country ranking cache refresh already in progress for {ruleset}")
            return

        if max_pages is None:
            max_pages = settings.ranking_cache_max_pages

        self._refreshing = True
        try:
            logger.info(f"Starting country ranking cache refresh for {ruleset}")

            # Get all countries
            from app.database import User

            countries = (await session.exec(select(User.country_code).distinct())).all()

            # Calculate statistics for each country
            country_stats_list = []
            for country in countries:
                if not country:  # Skip empty country codes
                    continue

                statistics = (
                    await session.exec(
                        select(UserStatistics).where(
                            UserStatistics.mode == ruleset,
                            UserStatistics.pp > 0,
                            col(UserStatistics.user).has(country_code=country),
                            col(UserStatistics.user).has(is_active=True),
                            ~User.is_restricted_query(col(UserStatistics.user_id)),
                        )
                    )
                ).all()

                if not statistics:  # Skip countries with no data
                    continue

                pp = 0
                country_stats = {
                    "code": country,
                    "active_users": 0,
                    "play_count": 0,
                    "ranked_score": 0,
                    "performance": 0,
                }

                for stat in statistics:
                    country_stats["active_users"] += 1
                    country_stats["play_count"] += stat.play_count
                    country_stats["ranked_score"] += stat.ranked_score
                    pp += stat.pp

                country_stats["performance"] = round(pp)
                country_stats_list.append(country_stats)

            # Sort by performance
            country_stats_list.sort(key=lambda x: x["performance"], reverse=True)

            # Calculate statistics
            stats = {
                "total_countries": len(country_stats_list),
                "last_updated": utcnow().isoformat(),
                "ruleset": ruleset,
            }

            # Cache statistics
            await self.cache_country_stats(ruleset, stats)

            # Paginated data caching (50 countries per page)
            page_size = 50
            for page in range(1, max_pages + 1):
                start_idx = (page - 1) * page_size
                end_idx = start_idx + page_size

                page_data = country_stats_list[start_idx:end_idx]
                if not page_data:
                    break  # No more data

                # Cache this page's data
                await self.cache_country_ranking(ruleset, page_data, page)

                # Add delay to avoid Redis overload
                if page < max_pages and page_data:
                    await asyncio.sleep(0.1)

            logger.info(f"Completed country ranking cache refresh for {ruleset}")

        except Exception as e:
            logger.error(f"Country ranking cache refresh failed for {ruleset}: {e}")
        finally:
            self._refreshing = False

    async def refresh_top_scores_cache(
        self, session: AsyncSession, ruleset: GameMode, max_pages: int | None = None
    ) -> None:
        """Refresh top scores cache."""
        from app.database.score import ScoreModel, get_top_scores_page

        if self._refreshing:
            logger.debug(f"Top scores cache refresh already in progress for {ruleset}")
            return

        if max_pages is None:
            max_pages = settings.top_score_cache_max_pages

        self._refreshing = True
        try:
            logger.info(f"Starting top scores cache refresh for {ruleset}")

            # Get top scores
            for page in range(1, max_pages + 1):
                scores = await get_top_scores_page(session, ruleset, page)
                data = [
                    await score.to_resp(
                        session, api_version=NEW_SCORE_FORMAT_VER + 1, includes=ScoreModel.DEFAULT_SCORE_INCLUDES
                    )
                    for score in scores
                ]
                await self.cache_top_scores(data, ruleset, page)

                if page < max_pages:
                    await asyncio.sleep(0.1)

            logger.info(f"Completed top scores cache refresh for {ruleset}")

        except Exception as e:
            logger.error(f"Top scores cache refresh failed for {ruleset}: {e}")
        finally:
            self._refreshing = False

    async def refresh_all_rankings(self, session: AsyncSession) -> None:
        """Refresh all ranking caches."""
        game_modes = [GameMode.OSU, GameMode.TAIKO, GameMode.FRUITS, GameMode.MANIA, GameMode.OSURX]
        ranking_types: list[Literal["performance", "score"]] = ["performance", "score"]

        # Get list of countries to cache (top 20 countries by active user count)
        from app.database import User

        countries_query = (
            await session.exec(
                select(User.country_code, func.count().label("user_count"))
                .where(col(User.is_active).is_(True), ~User.is_restricted_query(col(User.id)))
                .group_by(User.country_code)
                .order_by(func.count().desc())
                .limit(settings.ranking_cache_top_countries)
            )
        ).all()

        top_countries = [country for country, _ in countries_query]

        # Scan once for the entire refresh, including country-specific rankings.
        cached_pages: dict[str, list[str]] = defaultdict(list)
        for key in await scan_keys(self.redis, "ranking:*:page:*"):
            cached_pages[key.rpartition(":")[0]].append(key)

        # Each refresh uses the same session and the service-wide refresh guard.
        for country in (None, *top_countries):
            for mode in game_modes:
                for ranking_type in ranking_types:
                    await self.refresh_ranking_cache(session, mode, ranking_type, country, cached_pages=cached_pages)

        # Regional rankings
        for mode in game_modes:
            # Each mode needs a fresh snapshot after the previous mode's reads.
            await session.rollback()
            await self.refresh_country_ranking_cache(session, mode)
            await self.refresh_top_scores_cache(session, mode)

        logger.info("All ranking cache refresh completed")

    async def invalidate_performance_cache(self, modes: set[GameMode]) -> None:
        """Invalidate ranking pages and totals affected by a PP recalculation."""
        prefixes = tuple(
            prefix
            for mode in modes
            for prefix in (
                f"ranking:{mode}:performance:",
                f"ranking:stats:{mode}:performance",
                f"ranking:{mode}:score:",
                f"ranking:stats:{mode}:score",
                f"country_ranking:{mode}:",
                f"team_ranking:{mode}:",
                f"top_scores:{mode}:",
            )
        )
        totals = {f"{kind}_ranking:stats:{mode}" for mode in modes for kind in ("country", "team")}
        try:
            keys = await scan_keys(self.redis, "*ranking:*")
            keys.extend(await scan_keys(self.redis, "top_scores:*"))
            stale = [key for key in keys if key in totals or key.startswith(prefixes)]
            if stale:
                await self.redis.unlink(*stale)
        except Exception as e:
            logger.error(f"Error invalidating performance caches: {e}")

    async def invalidate_cache(
        self,
        ruleset: GameMode | None = None,
        type: Literal["performance", "score"] | None = None,
        country: str | None = None,
        include_country_ranking: bool = True,
    ) -> None:
        """Invalidate caches."""
        try:
            deleted_keys = 0

            if ruleset and type:
                # Delete specific user ranking cache
                country_part = f":{country.upper()}" if country else ""
                pattern = f"ranking:{ruleset}:{type}{country_part}:page:*"
                keys = await scan_keys(self.redis, pattern)
                if keys:
                    await self.redis.unlink(*keys)
                    deleted_keys += len(keys)
                    logger.info(f"Invalidated {len(keys)} cache keys for {ruleset}:{type}")
            elif ruleset:
                # Delete all caches for specific game mode
                patterns = [
                    f"ranking:{ruleset}:*",
                    f"country_ranking:{ruleset}:*" if include_country_ranking else None,
                ]
                for pattern in patterns:
                    if pattern:
                        keys = await scan_keys(self.redis, pattern)
                        if keys:
                            await self.redis.unlink(*keys)
                            deleted_keys += len(keys)
            else:
                # Delete all ranking caches
                patterns = ["ranking:*"]
                if include_country_ranking:
                    patterns.append("country_ranking:*")

                for pattern in patterns:
                    keys = await scan_keys(self.redis, pattern)
                    if keys:
                        await self.redis.unlink(*keys)
                        deleted_keys += len(keys)

                logger.info(f"Invalidated all {deleted_keys} ranking cache keys")

        except Exception as e:
            logger.error(f"Error invalidating cache: {e}")

    async def invalidate_country_cache(self, ruleset: GameMode | None = None) -> None:
        """Invalidate country ranking cache."""
        try:
            pattern = f"country_ranking:{ruleset}:*" if ruleset else "country_ranking:*"

            keys = await scan_keys(self.redis, pattern)
            if keys:
                await self.redis.unlink(*keys)
                logger.info(f"Invalidated {len(keys)} country ranking cache keys")
        except Exception as e:
            logger.error(f"Error invalidating country cache: {e}")

    async def invalidate_team_cache(self, ruleset: GameMode | None = None) -> None:
        """Invalidate team ranking cache."""
        try:
            pattern = f"team_ranking:{ruleset}:*" if ruleset else "team_ranking:*"

            keys = await scan_keys(self.redis, pattern)
            if keys:
                await self.redis.unlink(*keys)
                logger.info(f"Invalidated {len(keys)} team ranking cache keys")
        except Exception as e:
            logger.error(f"Error invalidating team cache: {e}")

    async def get_cache_stats(self) -> dict:
        """Get cache statistics."""
        try:
            # Get user ranking cache keys
            ranking_keys = await scan_keys(self.redis, "ranking:*")
            # Get country ranking cache keys
            country_keys = await scan_keys(self.redis, "country_ranking:*")

            total_keys = ranking_keys + country_keys
            total_size = 0

            for key in total_keys[:100]:  # Limit check count to avoid performance issues
                try:
                    size = await self.redis.memory_usage(key)
                    if size:
                        total_size += size
                except Exception:
                    logger.warning(f"Failed to get memory usage for key {key}")
                    continue

            return {
                "cached_user_rankings": len(ranking_keys),
                "cached_country_rankings": len(country_keys),
                "total_cached_rankings": len(total_keys),
                "estimated_total_size_mb": (round(total_size / 1024 / 1024, 2) if total_size > 0 else 0),
                "refreshing": self._refreshing,
            }
        except Exception as e:
            logger.error(f"Error getting cache stats: {e}")
            return {"error": str(e)}


# Global cache service instance
_ranking_cache_service: RankingCacheService | None = None


def get_ranking_cache_service(redis: Redis) -> RankingCacheService:
    """Get ranking cache service instance."""
    global _ranking_cache_service
    if _ranking_cache_service is None:
        _ranking_cache_service = RankingCacheService(redis)
    return _ranking_cache_service


async def schedule_ranking_refresh_task(session: AsyncSession, redis: Redis):
    """Scheduled ranking refresh task."""
    # Ranking cache enabled by default unless explicitly disabled
    if not settings.enable_ranking_cache:
        return

    cache_service = get_ranking_cache_service(redis)
    try:
        await cache_service.refresh_all_rankings(session)
    except Exception as e:
        logger.error(f"Scheduled ranking refresh task failed: {e}")
