"""User ranking cache service.

Caches user ranking data to reduce database load.
"""

import asyncio
from collections.abc import Awaitable, Callable
import json
from typing import TYPE_CHECKING, Literal

from app.config import settings
from app.database.user import User
from app.dependencies.database import with_db
from app.helpers import replace_asset_urls, safe_json_dumps, utcnow
from app.log import logger
from app.models.score import GameMode
from app.service.ranking_service import (
    RankMap,
    compute_rank_map,
    fetch_country_ranking,
    fetch_ranking_page,
    fetch_top_scores_page,
)

from redis.asyncio import Redis
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    pass

# Number of ranking refresh jobs allowed to hit the database at the same time.
# Each job owns its database session; keep this low enough to protect MySQL.
REFRESH_CONCURRENCY = 4

# Prefix of the generation token for team ranking caches; bumping it invalidates entries.
TEAM_RANKING_VERSION_PREFIX = "team_ranking:version"


class RankingCacheService:
    """User ranking cache service.

    Caches performance and score rankings, country rankings,
    and team rankings using Redis.
    """

    def __init__(self, redis: Redis):
        self.redis = redis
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

    def _get_country_cache_key(
        self,
        ruleset: GameMode,
        sort: Literal["performance", "score"] = "performance",
        page: int = 1,
    ) -> str:
        """Generate country ranking cache key."""
        return f"country_ranking:{ruleset}:{sort}:page:{page}"

    def _get_country_stats_cache_key(self, ruleset: GameMode) -> str:
        """Generate country ranking statistics cache key."""
        return f"country_ranking:stats:{ruleset}"

    async def get_team_version(self, ruleset: GameMode) -> str:
        """Return the current team ranking cache generation for a ruleset."""
        version = await self.redis.get(f"{TEAM_RANKING_VERSION_PREFIX}:{ruleset}")
        if isinstance(version, bytes):
            version = version.decode("utf-8")
        return version or "0"

    def _get_team_cache_key(
        self,
        ruleset: GameMode,
        sort: Literal["performance", "score"] = "performance",
        page: int = 1,
        version: str = "0",
    ) -> str:
        """Generate team ranking cache key for a cache generation."""
        return f"team_ranking:v{version}:{ruleset}:{sort}:page:{page}"

    def _get_team_stats_cache_key(
        self,
        ruleset: GameMode,
        sort: Literal["performance", "score"] = "performance",
        version: str = "0",
    ) -> str:
        """Generate team ranking statistics cache key for a cache generation."""
        return f"team_ranking:v{version}:stats:{ruleset}:{sort}"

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
        sort: Literal["performance", "score"] = "performance",
        page: int = 1,
    ) -> list[dict] | None:
        """Get cached country ranking data."""
        try:
            cache_key = self._get_country_cache_key(ruleset, sort, page)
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
        sort: Literal["performance", "score"],
        ranking_data: list[dict],
        page: int = 1,
        ttl: int | None = None,
    ) -> None:
        """Cache country ranking data."""
        try:
            cache_key = self._get_country_cache_key(ruleset, sort, page)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(ranking_data), ex=ttl)
            logger.debug(f"Cached country ranking data for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching country ranking: {e}")

    async def get_cached_team_ranking(
        self,
        ruleset: GameMode,
        sort: Literal["performance", "score"] = "performance",
        page: int = 1,
        *,
        version: str | None = None,
    ) -> list[dict] | None:
        """Get cached team ranking data for a cache generation.

        When ``version`` is omitted the current generation is looked up. Callers
        that also write the entry should capture it once before reading data
        and pass it here and to the writer, so a mutation that bumps the
        generation mid-request cannot make the stale result land under the new
        generation key.
        """
        try:
            if version is None:
                version = await self.get_team_version(ruleset)
            cache_key = self._get_team_cache_key(ruleset, sort, page, version)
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
        sort: Literal["performance", "score"],
        ranking_data: list[dict],
        page: int = 1,
        ttl: int | None = None,
        *,
        version: str | None = None,
    ) -> None:
        """Cache team ranking data for a cache generation."""
        try:
            if version is None:
                version = await self.get_team_version(ruleset)
            cache_key = self._get_team_cache_key(ruleset, sort, page, version)
            if ttl is None:
                ttl = settings.ranking_cache_expire_minutes * 60
            await self.redis.set(cache_key, safe_json_dumps(ranking_data), ex=ttl)
            logger.debug(f"Cached team ranking data for {cache_key}")
        except Exception as e:
            logger.error(f"Error caching team ranking: {e}")

    async def get_cached_team_stats(
        self,
        ruleset: GameMode,
        sort: Literal["performance", "score"] = "performance",
        *,
        version: str | None = None,
    ) -> dict | None:
        """Get cached team ranking statistics for a cache generation."""
        try:
            if version is None:
                version = await self.get_team_version(ruleset)
            cache_key = self._get_team_stats_cache_key(ruleset, sort, version)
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
        sort: Literal["performance", "score"],
        stats: dict,
        ttl: int | None = None,
        *,
        version: str | None = None,
    ) -> None:
        """Cache team ranking statistics for a cache generation."""
        try:
            if version is None:
                version = await self.get_team_version(ruleset)
            cache_key = self._get_team_stats_cache_key(ruleset, sort, version)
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

    async def refresh_ranking_cache(
        self,
        session: AsyncSession,
        ruleset: GameMode,
        type: Literal["performance", "score"],
        country: str | None = None,
        max_pages: int | None = None,  # Allow None to use config default
        rank_map: RankMap | None = None,
    ) -> None:
        """Refresh ranking cache for one ruleset/type/country combination.

        Args:
            session: Database session owned by this refresh job.
            ruleset: Game mode to refresh.
            type: Ranking type (performance or score).
            country: Optional country code for a country-filtered ranking.
            max_pages: Number of pages to cache; defaults to config.
            rank_map: Ranks computed once per ruleset by ``refresh_all_rankings``.
                Computed from ``session`` when omitted.
        """
        if max_pages is None:
            max_pages = settings.ranking_cache_max_pages

        try:
            if rank_map is None:
                rank_map = await compute_rank_map(session, ruleset)

            logger.debug(f"Starting ranking cache refresh for {ruleset}:{type}")

            total: int | None = None
            for page in range(1, max_pages + 1):
                try:
                    ranking_data, total = await fetch_ranking_page(
                        session, ruleset, type, country=country, page=page, total=total, rank_map=rank_map
                    )

                    if page == 1:
                        stats = {
                            "total": total,
                            "total_users": total,
                            "last_updated": utcnow().isoformat(),
                            "type": type,
                            "ruleset": ruleset,
                            "country": country,
                        }
                        await self.cache_stats(ruleset, type, stats, country)

                    if not ranking_data:
                        break  # No more data

                    # Apply resource proxy processing
                    if settings.enable_asset_proxy:
                        try:
                            ranking_data = [await replace_asset_urls(row) for row in ranking_data]
                        except Exception as e:
                            logger.warning(f"Asset proxy processing failed for ranking cache: {e}")

                    # Cache this page's data
                    await self.cache_ranking(ruleset, type, ranking_data, country, page)

                    # Add delay to avoid database overload
                    if page < max_pages:
                        await asyncio.sleep(0.1)

                except Exception as e:
                    logger.error(f"Error caching page {page} for {ruleset}:{type}: {e}")

            logger.debug(f"Completed ranking cache refresh for {ruleset}:{type}")

        except Exception as e:
            logger.error(f"Ranking cache refresh failed for {ruleset}:{type}: {e}")

    async def refresh_country_ranking_cache(
        self,
        session: AsyncSession,
        ruleset: GameMode,
        max_pages: int | None = None,
    ) -> None:
        """Refresh country ranking cache.

        Aggregates all countries in a single GROUP BY query instead of one
        query per distinct country code.
        """
        if max_pages is None:
            max_pages = settings.ranking_cache_max_pages

        try:
            logger.debug(f"Starting country ranking cache refresh for {ruleset}")

            country_stats_list = await fetch_country_ranking(session, ruleset)

            # Calculate statistics
            stats = {
                "total_countries": len(country_stats_list),
                "last_updated": utcnow().isoformat(),
                "ruleset": ruleset,
            }

            # Cache statistics
            await self.cache_country_stats(ruleset, stats)

            # Paginated data caching (50 countries per page), for every sort the
            # endpoint accepts so each sort has its own cache entry.
            page_size = 50
            country_sorts: tuple[Literal["performance", "score"], ...] = ("performance", "score")
            for sort in country_sorts:
                sort_key = "performance" if sort == "performance" else "ranked_score"
                sorted_countries = sorted(country_stats_list, key=lambda item: item[sort_key], reverse=True)
                for page in range(1, max_pages + 1):
                    start_idx = (page - 1) * page_size
                    end_idx = start_idx + page_size

                    page_data = sorted_countries[start_idx:end_idx]
                    if not page_data:
                        break  # No more data

                    # Cache this page's data
                    await self.cache_country_ranking(ruleset, sort, page_data, page)

                    # Add delay to avoid Redis overload
                    if page < max_pages and page_data:
                        await asyncio.sleep(0.1)

            logger.info(f"Completed country ranking cache refresh for {ruleset}")

        except Exception as e:
            logger.error(f"Country ranking cache refresh failed for {ruleset}: {e}")

    async def refresh_top_scores_cache(
        self, session: AsyncSession, ruleset: GameMode, max_pages: int | None = None
    ) -> None:
        """Refresh top scores cache."""
        if max_pages is None:
            max_pages = settings.top_score_cache_max_pages

        try:
            logger.debug(f"Starting top scores cache refresh for {ruleset}")

            # Get top scores
            for page in range(1, max_pages + 1):
                data = await fetch_top_scores_page(session, ruleset, page)
                if not data:
                    break
                await self.cache_top_scores(data, ruleset, page)

                if page < max_pages:
                    await asyncio.sleep(0.1)

            logger.info(f"Completed top scores cache refresh for {ruleset}")

        except Exception as e:
            logger.error(f"Top scores cache refresh failed for {ruleset}: {e}")

    async def refresh_all_rankings(self) -> None:
        """Refresh all ranking caches.

        Every refresh job opens its own database session and the jobs run with
        limited concurrency. The previous implementation shared one session
        between all jobs and gated them behind an instance-level flag, which
        let only the first job of each batch through.
        """
        game_modes = [GameMode.OSU, GameMode.TAIKO, GameMode.FRUITS, GameMode.MANIA, GameMode.OSURX]
        ranking_types: list[Literal["performance", "score"]] = ["performance", "score"]

        # Get list of countries to cache (top N countries by active user count)
        async with with_db() as session:
            countries_query = (
                await session.exec(
                    select(User.country_code, func.count().label("user_count"))
                    .where(col(User.is_active).is_(True))
                    .group_by(User.country_code)
                    .order_by(func.count().desc())
                    .limit(settings.ranking_cache_top_countries)
                )
            ).all()
        top_countries = [country for country, _ in countries_query if country]

        # Ranks are identical for every ranking variant of a ruleset, so the
        # rank windows run once per ruleset and the page jobs look them up.
        rank_maps: dict[GameMode, RankMap] = {}
        for mode in game_modes:
            try:
                async with with_db() as session:
                    rank_maps[mode] = await compute_rank_map(session, mode)
            except Exception as e:
                # Jobs for this mode fall back to computing their own map.
                logger.error(f"Failed to precompute ranking ranks for {mode}: {e}")

        jobs: list[Callable[[], Awaitable[None]]] = []

        def add_job(func: Callable[..., Awaitable[None]], *args, **kwargs) -> None:
            async def job() -> None:
                async with with_db() as session:
                    await func(session, *args, **kwargs)

            jobs.append(job)

        for mode in game_modes:
            rank_map = rank_maps.get(mode)

            # Global rankings
            for ranking_type in ranking_types:
                add_job(self.refresh_ranking_cache, mode, ranking_type, rank_map=rank_map)

            # Country-filtered rankings
            for country in top_countries:
                for ranking_type in ranking_types:
                    add_job(self.refresh_ranking_cache, mode, ranking_type, country, rank_map=rank_map)

            # Aggregated country rankings and top scores
            add_job(self.refresh_country_ranking_cache, mode)
            add_job(self.refresh_top_scores_cache, mode)

        semaphore = asyncio.Semaphore(REFRESH_CONCURRENCY)

        async def bounded_job(job: Callable[[], Awaitable[None]]) -> None:
            async with semaphore:
                try:
                    await job()
                except Exception as e:
                    logger.error(f"Ranking refresh job failed: {e}")

        try:
            await asyncio.gather(*(bounded_job(job) for job in jobs), return_exceptions=True)
            logger.info("All ranking cache refresh completed")
        except Exception as e:
            logger.error(f"Error in batch ranking cache refresh: {e}")

    async def invalidate_team_cache(self, ruleset: GameMode | None = None) -> None:
        """Invalidate cached team rankings.

        Team ranking keys embed a generation token, so bumping the token makes
        every previous entry unreachable without enumerating keys; stale
        entries expire on their own TTL. ``ruleset`` limits the invalidation to
        one game mode; when omitted every ruleset is invalidated.
        """
        try:
            rulesets = [ruleset] if ruleset else list(GameMode)
            async with self.redis.pipeline(transaction=False) as pipe:
                for mode in rulesets:
                    pipe.incr(f"{TEAM_RANKING_VERSION_PREFIX}:{mode}")
                await pipe.execute()
            logger.info(f"Invalidated team ranking cache for {len(rulesets)} rulesets")
        except Exception as e:
            logger.error(f"Error invalidating team cache: {e}")


# Global cache service instance
_ranking_cache_service: RankingCacheService | None = None


def get_ranking_cache_service(redis: Redis) -> RankingCacheService:
    """Get ranking cache service instance."""
    global _ranking_cache_service
    if _ranking_cache_service is None:
        _ranking_cache_service = RankingCacheService(redis)
    return _ranking_cache_service


async def schedule_ranking_refresh_task(redis: Redis) -> None:
    """Scheduled ranking refresh task."""
    # Ranking cache enabled by default unless explicitly disabled
    if not settings.enable_ranking_cache:
        return

    cache_service = get_ranking_cache_service(redis)
    try:
        await cache_service.refresh_all_rankings()
    except Exception as e:
        logger.error(f"Scheduled ranking refresh task failed: {e}")
