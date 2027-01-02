"""User cache service.

Caches user information with hot caching and real-time refresh capabilities.
"""

import asyncio
from collections.abc import Mapping, Sequence
import json
from typing import TYPE_CHECKING, Any, cast

from app.config import settings
from app.const import BANCHOBOT_ID
from app.database import User
from app.database.score import LegacyScoreResp
from app.database.user import UserDict, UserModel
from app.dependencies.database import with_db
from app.helpers import as_utc, replace_asset_urls, safe_json_dumps, utcnow
from app.log import logger
from app.models.score import GameMode
from app.service.ranking_service import RankMap, compute_profile_rank_map

from redis.asyncio import Redis
from sqlalchemy.orm import selectinload
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    pass

# Batch size for UNLINK so a large invalidation never becomes one huge command.
UNLINK_BATCH_SIZE = 500

# Bump when cached payload key formats change: entries written before the
# bump become unreachable and expire on their own instead of lingering in the
# cache without index membership.
USER_CACHE_KEY_VERSION = "v2"

# Preloading full profiles is query-heavy per user, so users are split into
# chunks processed by dedicated sessions with bounded concurrency.
PRELOAD_CHUNK_SIZE = 25
PRELOAD_CONCURRENCY = 4

# Write a cached payload and register it in its per-user index atomically.
# Redis server TIME is used for both the membership score and expired-member
# pruning, so a membership never expires earlier than the payload written in
# the same call (client clock skew and queue latency cannot shorten it) and a
# live payload can never be pruned out of the index.
# ARGV: expire_seconds, payload, index_ttl.
_INDEXED_CACHE_WRITE_SCRIPT = """
local now = redis.call('TIME')
local now_seconds = tonumber(now[1]) + tonumber(now[2]) / 1000000
local expire = tonumber(ARGV[1])
redis.call('SETEX', KEYS[1], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[2], now_seconds + expire, KEYS[1])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now_seconds)
local current = redis.call('TTL', KEYS[2])
local desired = tonumber(ARGV[3])
if current < 0 or current < desired then
    redis.call('EXPIRE', KEYS[2], desired)
end
return 1
"""


async def _invalidate_indexed_keys(redis: Redis, index_key: str, keys: Sequence[bytes | str]) -> int:
    """Remove index memberships and unlink the captured cache entries.

    Each batch removes the memberships right before unlinking the payloads in
    the same transaction. A concurrent writer registering a new member can
    therefore never be left with a cached entry that is no longer indexed:
    either its write lands before the batch (and is itself invalidated) or
    after it (and its membership is preserved).
    """
    removed = 0
    for start in range(0, len(keys), UNLINK_BATCH_SIZE):
        batch = keys[start : start + UNLINK_BATCH_SIZE]
        async with redis.pipeline(transaction=True) as pipe:
            pipe.zrem(index_key, *batch)
            pipe.unlink(*batch)
            removed += int((await pipe.execute())[1])
    return removed


def _decode_key(key: bytes | str) -> str:
    return key.decode("utf-8") if isinstance(key, bytes) else key


class UserCacheService:
    """User cache service.

    Provides caching for user data, scores, and beatmapsets
    with invalidation support.
    """

    def __init__(self, redis: Redis):
        self.redis = redis
        self._refreshing = False
        self._background_tasks: set = set()

    def _get_v1_user_cache_key(self, user_id: int, ruleset: GameMode | None = None) -> str:
        """Generate V1 user cache key."""
        if ruleset:
            return f"v1_user:{user_id}:ruleset:{ruleset}"
        return f"v1_user:{user_id}"

    async def get_v1_user_from_cache(self, user_id: int, ruleset: GameMode | None = None) -> dict | None:
        """Get V1 user info from cache."""
        try:
            cache_key = self._get_v1_user_cache_key(user_id, ruleset)
            cached_data = await self.redis.get(cache_key)
            if cached_data:
                logger.debug(f"V1 User cache hit for user {user_id}")
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting V1 user from cache: {e}")
            return None

    async def cache_v1_user(
        self,
        user_data: dict,
        user_id: int,
        ruleset: GameMode | None = None,
        expire_seconds: int | None = None,
    ):
        """Cache V1 user info."""
        try:
            if expire_seconds is None:
                expire_seconds = settings.user_cache_expire_seconds
            cache_key = self._get_v1_user_cache_key(user_id, ruleset)
            cached_data = safe_json_dumps(user_data)
            await self.redis.setex(cache_key, expire_seconds, cached_data)
            logger.debug(f"Cached V1 user {user_id} for {expire_seconds}s")
        except Exception as e:
            logger.error(f"Error caching V1 user: {e}")

    async def invalidate_v1_user_cache(self, user_id: int):
        """Invalidate V1 user cache.

        Keys are fully enumerable (profile plus one per ruleset), so delete
        them directly instead of scanning the keyspace.
        """
        try:
            keys = [
                self._get_v1_user_cache_key(user_id),
                *(self._get_v1_user_cache_key(user_id, mode) for mode in GameMode),
            ]
            removed = await self.redis.unlink(*keys)
            if removed:
                logger.info(f"Invalidated {removed} V1 cache entries for user {user_id}")
        except Exception as e:
            logger.error(f"Error invalidating V1 user cache: {e}")

    def _get_user_cache_key(
        self,
        user_id: int,
        ruleset: GameMode | None = None,
        *,
        compact: bool = False,
    ) -> str:
        """Generate user cache key.

        Compact (CARD_INCLUDES) payloads use a separate key so they cannot
        overwrite a full profile cache entry.
        """
        if compact:
            return f"user:{user_id}:card"
        if ruleset:
            return f"user:{user_id}:ruleset:{ruleset}"
        return f"user:{user_id}"

    def _get_user_scores_cache_key(
        self,
        user_id: int,
        score_type: str,
        include_fail: bool,
        mode: GameMode | None = None,
        limit: int = 100,
        offset: int = 0,
        is_legacy: bool = False,
    ) -> str:
        """Generate user scores cache key."""
        mode_part = f":{mode}" if mode else ""
        return (
            f"user:{user_id}:scores:{USER_CACHE_KEY_VERSION}:{score_type}{mode_part}:limit:{limit}:offset:"
            f"{offset}:include_fail:{include_fail}:is_legacy:{is_legacy}"
        )

    def _get_user_beatmapsets_cache_key(
        self, user_id: int, beatmapset_type: str, limit: int = 100, offset: int = 0
    ) -> str:
        """Generate user beatmapsets cache key."""
        return f"user:{user_id}:beatmapsets:{USER_CACHE_KEY_VERSION}:{beatmapset_type}:limit:{limit}:offset:{offset}"

    def _get_scores_index_key(self, user_id: int) -> str:
        """Key of the sorted set tracking cached score keys of a user by expiry."""
        return f"user:{user_id}:cache_index:{USER_CACHE_KEY_VERSION}:scores"

    def _get_beatmapsets_index_key(self, user_id: int) -> str:
        """Key of the sorted set tracking cached beatmapset keys of a user by expiry."""
        return f"user:{user_id}:cache_index:{USER_CACHE_KEY_VERSION}:beatmapsets"

    async def get_user_from_cache(
        self,
        user_id: int,
        ruleset: GameMode | None = None,
        *,
        compact: bool = False,
    ) -> UserDict | None:
        """Get user info from cache."""
        try:
            cache_key = self._get_user_cache_key(user_id, ruleset, compact=compact)
            cached_data = await self.redis.get(cache_key)
            if cached_data:
                logger.debug(f"User cache hit for user {user_id}")
                data = json.loads(cached_data)
                return data
            return None
        except Exception as e:
            logger.error(f"Error getting user from cache: {e}")
            return None

    async def get_users_from_cache(self, user_ids: list[int]) -> dict[int, UserDict]:
        """Batch get user info from cache, preferring full profiles over compact cards."""
        if not user_ids:
            return {}
        try:
            profile_keys = [self._get_user_cache_key(user_id) for user_id in user_ids]
            profile_values = await self.redis.mget(profile_keys)
            results: dict[int, UserDict] = {}
            missing_ids: list[int] = []
            for user_id, cached_data in zip(user_ids, profile_values, strict=True):
                if cached_data:
                    logger.debug(f"User cache hit for user {user_id}")
                    results[user_id] = json.loads(cached_data)
                else:
                    missing_ids.append(user_id)
            if missing_ids:
                card_keys = [self._get_user_cache_key(user_id, compact=True) for user_id in missing_ids]
                card_values = await self.redis.mget(card_keys)
                for user_id, cached_data in zip(missing_ids, card_values, strict=True):
                    if cached_data:
                        logger.debug(f"User card cache hit for user {user_id}")
                        results[user_id] = json.loads(cached_data)
            return results
        except Exception as e:
            logger.error(f"Error getting users from cache: {e}")
            return {}

    async def cache_user(
        self,
        user_resp: UserDict,
        ruleset: GameMode | None = None,
        expire_seconds: int | None = None,
        *,
        compact: bool = False,
    ):
        """Cache user info."""
        try:
            if expire_seconds is None:
                expire_seconds = settings.user_cache_expire_seconds
            cache_key = self._get_user_cache_key(user_resp["id"], ruleset, compact=compact)
            cached_data = safe_json_dumps(user_resp)
            await self.redis.setex(cache_key, expire_seconds, cached_data)
            logger.debug(f"Cached user {user_resp['id']} for {expire_seconds}s")
        except Exception as e:
            logger.error(f"Error caching user: {e}")

    async def get_user_scores_from_cache(
        self,
        user_id: int,
        score_type: str,
        include_fail: bool,
        mode: GameMode | None = None,
        limit: int = 100,
        offset: int = 0,
        is_legacy: bool = False,
    ) -> list[UserDict] | list[LegacyScoreResp] | None:
        """Get user scores from cache."""
        try:
            cache_key = self._get_user_scores_cache_key(
                user_id, score_type, include_fail, mode, limit, offset, is_legacy
            )
            cached_data = await self.redis.get(cache_key)
            if cached_data:
                logger.debug(f"User scores cache hit for user {user_id}, type {score_type}")
                data = json.loads(cached_data)
                return [LegacyScoreResp(**score_data) for score_data in data] if is_legacy else data
            return None
        except Exception as e:
            logger.error(f"Error getting user scores from cache: {e}")
            return None

    async def cache_user_scores(
        self,
        user_id: int,
        score_type: str,
        scores: list[UserDict] | list[LegacyScoreResp],
        include_fail: bool,
        mode: GameMode | None = None,
        limit: int = 100,
        offset: int = 0,
        expire_seconds: int | None = None,
        is_legacy: bool = False,
    ):
        """Cache user scores."""
        try:
            if expire_seconds is None:
                expire_seconds = settings.user_scores_cache_expire_seconds
            cache_key = self._get_user_scores_cache_key(
                user_id, score_type, include_fail, mode, limit, offset, is_legacy
            )
            if len(scores) == 0:
                return
            if isinstance(scores[0], dict):
                scores_json_list = [safe_json_dumps(score) for score in scores]
            else:
                scores_json_list = [score.model_dump_json() for score in scores]  # pyright: ignore[reportAttributeAccessIssue]
            cached_data = f"[{','.join(scores_json_list)}]"
            index_key = self._get_scores_index_key(user_id)
            index_ttl = max(expire_seconds, settings.user_scores_cache_expire_seconds) + 60
            await self.redis.eval(
                _INDEXED_CACHE_WRITE_SCRIPT, 2, cache_key, index_key, expire_seconds, cached_data, index_ttl
            )
            logger.debug(f"Cached user {user_id} scores ({score_type}) for {expire_seconds}s")
        except Exception as e:
            logger.error(f"Error caching user scores: {e}")

    async def get_user_beatmapsets_from_cache(
        self, user_id: int, beatmapset_type: str, limit: int = 100, offset: int = 0
    ) -> list[Any] | None:
        """Get user beatmapsets from cache."""
        try:
            cache_key = self._get_user_beatmapsets_cache_key(user_id, beatmapset_type, limit, offset)
            cached_data = await self.redis.get(cache_key)
            if cached_data:
                logger.debug(f"User beatmapsets cache hit for user {user_id}, type {beatmapset_type}")
                return json.loads(cached_data)
            return None
        except Exception as e:
            logger.error(f"Error getting user beatmapsets from cache: {e}")
            return None

    async def cache_user_beatmapsets(
        self,
        user_id: int,
        beatmapset_type: str,
        beatmapsets: list[Any],
        limit: int = 100,
        offset: int = 0,
        expire_seconds: int | None = None,
    ):
        """Cache user beatmapsets."""
        try:
            if expire_seconds is None:
                expire_seconds = settings.user_beatmapsets_cache_expire_seconds
            cache_key = self._get_user_beatmapsets_cache_key(user_id, beatmapset_type, limit, offset)
            # Use model_dump_json() for objects with that method, otherwise use safe_json_dumps
            serialized_beatmapsets = []
            for bms in beatmapsets:
                if hasattr(bms, "model_dump_json"):
                    serialized_beatmapsets.append(bms.model_dump_json())
                else:
                    serialized_beatmapsets.append(safe_json_dumps(bms))
            cached_data = f"[{','.join(serialized_beatmapsets)}]"
            index_key = self._get_beatmapsets_index_key(user_id)
            index_ttl = max(expire_seconds, settings.user_beatmapsets_cache_expire_seconds) + 60
            # Same atomic payload + membership write as the scores cache.
            await self.redis.eval(
                _INDEXED_CACHE_WRITE_SCRIPT, 2, cache_key, index_key, expire_seconds, cached_data, index_ttl
            )
            logger.debug(f"Cached user {user_id} beatmapsets ({beatmapset_type}) for {expire_seconds}s")
        except Exception as e:
            logger.error(f"Error caching user beatmapsets: {e}")

    async def invalidate_user_cache(self, user_id: int):
        """Invalidate user profile cache.

        Deletes the full profile, compact card, and ruleset-specific entries.
        Score and beatmapset caches are left in place.
        """
        try:
            # Delete user info cache
            keys = [
                self._get_user_cache_key(user_id),
                self._get_user_cache_key(user_id, compact=True),
                *(self._get_user_cache_key(user_id, mode) for mode in GameMode),
            ]
            removed = await self.redis.unlink(*keys)
            if removed:
                logger.info(f"Invalidated {removed} cache entries for user {user_id}")
        except Exception as e:
            logger.error(f"Error invalidating user cache: {e}")

    @staticmethod
    def _parse_scores_key(key: str) -> tuple[str, str | None] | None:
        """Return ``(score_type, mode)`` parsed from a user scores cache key.

        Keys look like ``user:{id}:scores:{version}:{type}{:mode}:limit:...``;
        ``mode`` is ``None`` when the request did not pass an explicit mode.
        """
        _, sep, remainder = key.partition(":scores:")
        if not sep:
            return None
        head = remainder.split(":limit:", 1)[0]
        _, _, type_and_mode = head.partition(":")
        score_type, mode_sep, key_mode = type_and_mode.partition(":")
        if not score_type or (mode_sep and not key_mode):
            return None
        return score_type, key_mode or None

    @classmethod
    def _scores_key_matches_mode(cls, key: str, mode: GameMode) -> bool:
        """Whether a scores cache key belongs to the given mode.

        Entries cached without an explicit mode were computed for the user's
        default playmode, so a mode-scoped invalidation removes them too.
        """
        parsed = cls._parse_scores_key(key)
        if parsed is None:
            return False
        _, key_mode = parsed
        return key_mode is None or key_mode == mode.value

    async def invalidate_user_scores_cache(self, user_id: int, mode: GameMode | None = None):
        """Invalidate user scores cache.

        Score cache keys embed query parameters and cannot be enumerated, so
        they are tracked in a per-user sorted set keyed by cache expiry instead
        of being looked up by scanning the keyspace. Only the members captured
        here are removed; members registered by concurrent writers stay in the
        index.
        """
        try:
            index_key = self._get_scores_index_key(user_id)
            keys = cast("list[bytes | str]", await self.redis.zrange(index_key, 0, -1))
            if not keys:
                return

            if mode is not None:
                keys = [key for key in keys if self._scores_key_matches_mode(_decode_key(key), mode)]
                if not keys:
                    return

            removed = await _invalidate_indexed_keys(self.redis, index_key, keys)
            if removed:
                logger.info(f"Invalidated {removed} score cache entries for user {user_id}")
        except Exception as e:
            logger.error(f"Error invalidating user scores cache: {e}")

    async def invalidate_user_beatmapsets_cache(self, user_id: int):
        """Invalidate user beatmapsets cache via the per-user index.

        Only the captured index members are removed and unlinked so entries
        registered by concurrent writers keep their index membership.
        """
        try:
            index_key = self._get_beatmapsets_index_key(user_id)
            keys = cast("list[bytes | str]", await self.redis.zrange(index_key, 0, -1))
            if not keys:
                return

            removed = await _invalidate_indexed_keys(self.redis, index_key, keys)
            if removed:
                logger.info(f"Invalidated {removed} beatmapset cache entries for user {user_id}")
        except Exception as e:
            logger.error(f"Error invalidating user beatmapsets cache: {e}")

    async def preload_user_cache(self, user_ids: list[int]):
        """Preload full profile cache for a list of users.

        Ranks are computed once per ruleset for every preloaded user instead of
        running a window query per user, related collections are eager-loaded,
        and users are processed in chunks with their own sessions and bounded
        concurrency (a single shared session forces serial transforms).
        """
        if not user_ids or self._refreshing:
            return

        self._refreshing = True
        try:
            logger.info(f"Preloading cache for {len(user_ids)} users")

            async with with_db() as session:
                playmode_rows = (
                    await session.exec(select(User.id, User.playmode).where(col(User.id).in_(user_ids)))
                ).all()
            modes = {GameMode(mode) for _, mode in playmode_rows if mode is not None}
            rank_maps: dict[GameMode, RankMap] = {}
            for mode in modes:
                # Each map uses its own session: a failed query leaves that
                # session unusable, and other modes must still preload. A mode
                # missing from ``rank_maps`` falls back to per-user rank
                # getters inside the chunks.
                try:
                    async with with_db() as session:
                        rank_maps[mode] = await compute_profile_rank_map(session, mode)
                except Exception as e:
                    logger.error(f"Failed to precompute profile ranks for {mode}: {e}")

            chunks = [user_ids[i : i + PRELOAD_CHUNK_SIZE] for i in range(0, len(user_ids), PRELOAD_CHUNK_SIZE)]
            semaphore = asyncio.Semaphore(PRELOAD_CONCURRENCY)

            async def preload_chunk(chunk: list[int]) -> int:
                async with semaphore:
                    cached = 0
                    try:
                        async with with_db() as session:
                            users = (
                                await session.exec(
                                    select(User)
                                    .where(col(User.id).in_(chunk))
                                    .options(
                                        selectinload(User.statistics),
                                        selectinload(User.monthly_playcounts),
                                        selectinload(User.replays_watched_counts),
                                        selectinload(User.account_history),
                                        selectinload(User.daily_challenge_stats),
                                        selectinload(User.achievement),
                                        selectinload(User.user_preference),
                                        selectinload(User.team_membership),
                                    )
                                )
                            ).all()
                            for user in users:
                                if user.id == BANCHOBOT_ID:
                                    continue
                                try:
                                    ranks = rank_maps.get(user.playmode)
                                    if ranks is None:
                                        # Rank maps are built before the chunks
                                        # load; if one mode failed, let the
                                        # per-user getters compute ranks.
                                        global_ranks = country_ranks = None
                                    else:
                                        # A user who was unranked when the map
                                        # was built but gained PP before this
                                        # chunk loaded is missing from it.
                                        # Passing the maps would suppress the
                                        # getters' fallback and cache a null
                                        # rank, so pass None for that entry.
                                        statistic = next(
                                            (s for s in user.statistics if s.mode == user.playmode),
                                            None,
                                        )
                                        rank_eligible = (
                                            statistic is not None and statistic.pp > 0 and statistic.is_ranked
                                        )
                                        global_missing = user.id not in ranks.global_ranks
                                        country_missing = user.id not in ranks.country_ranks
                                        global_ranks = (
                                            None if (global_missing and rank_eligible) else ranks.global_ranks
                                        )
                                        country_ranks = (
                                            None if (country_missing and rank_eligible) else ranks.country_ranks
                                        )
                                    await self._cache_single_user(
                                        user,
                                        global_ranks=global_ranks,
                                        country_ranks=country_ranks,
                                    )
                                    cached += 1
                                except Exception as e:
                                    logger.error(f"Failed to cache user {user.id}: {e}")
                    except Exception as e:
                        logger.error(f"Failed to preload user cache chunk: {e}")
                    return cached

            results = await asyncio.gather(*(preload_chunk(chunk) for chunk in chunks))
            logger.info(f"Preloaded cache for {sum(results)} users")

        except Exception as e:
            logger.error(f"Error preloading user cache: {e}")
        finally:
            self._refreshing = False

    async def _cache_single_user(
        self,
        user: User,
        *,
        global_ranks: Mapping[int, int | None] | None = None,
        country_ranks: Mapping[int, int | None] | None = None,
    ):
        """Cache a single user."""
        try:
            user_resp = await UserModel.transform(
                user,
                includes=User.USER_INCLUDES,
                global_ranks=global_ranks,
                country_ranks=country_ranks,
            )

            # Apply asset proxy processing
            if settings.enable_asset_proxy:
                try:
                    user_resp = await replace_asset_urls(user_resp)
                except Exception as e:
                    logger.warning(f"Asset proxy processing failed for user cache {user.id}: {e}")

            await self.cache_user(user_resp)
        except Exception as e:
            logger.error(f"Error caching single user {user.id}: {e}")

    async def refresh_user_cache_on_score_submit(self, session: AsyncSession, user_id: int, mode: GameMode):
        """Refresh user cache after score submission."""
        try:
            # Invalidate related caches (both v1 and v2).
            # Profile cache invalidation is deferred until after the commit below,
            # so a concurrent refill cannot retain the old last_visit.
            await self.invalidate_v1_user_cache(user_id)
            await self.invalidate_user_scores_cache(user_id, mode)

            # Immediately reload user info
            user = (
                await session.exec(
                    select(User).where(User.id == user_id).with_for_update().execution_options(populate_existing=True)
                )
            ).first()
            if user and user.id != BANCHOBOT_ID:
                # Score submission is a last-seen activity, same as official osu!.
                # Hold the row lock through commit so a concurrent presence update
                # cannot be overwritten by an earlier timestamp.
                activity_time = utcnow()
                if user.last_visit is None or as_utc(activity_time) > as_utc(user.last_visit):
                    user.last_visit = activity_time
                session.add(user)
                await session.commit()
                await session.refresh(user)
                await self.invalidate_user_cache(user_id)
                await self._cache_single_user(user)
                logger.info(f"Refreshed cache for user {user_id} after score submit")
            else:
                await self.invalidate_user_cache(user_id)
        except Exception as e:
            logger.error(f"Error refreshing user cache on score submit: {e}")

    async def get_cache_stats(self) -> dict:
        """Get cache statistics.

        Streams the keyspace with SCAN instead of materializing every key;
        only the first 100 keys are sampled for the size estimate. SCAN may
        report the same key twice across iterations, so counts are approximate.
        """
        try:
            counts = {
                "cached_users": 0,
                "cached_v1_users": 0,
                "cached_user_scores": 0,
                "cached_user_beatmapsets": 0,
            }
            memory_keys: list[str] = []
            total_entries = 0

            async for raw_key in self.redis.scan_iter(match="user:*", count=1000):
                key = _decode_key(raw_key)
                if ":cache_index:" in key:
                    continue
                total_entries += 1
                if ":scores:" in key:
                    counts["cached_user_scores"] += 1
                elif ":beatmapsets:" in key:
                    counts["cached_user_beatmapsets"] += 1
                else:
                    counts["cached_users"] += 1
                if len(memory_keys) < 100:
                    memory_keys.append(key)

            async for raw_key in self.redis.scan_iter(match="v1_user:*", count=1000):
                key = _decode_key(raw_key)
                total_entries += 1
                counts["cached_v1_users"] += 1
                if len(memory_keys) < 100:
                    memory_keys.append(key)

            total_size = 0
            for key in memory_keys:
                try:
                    size = await self.redis.memory_usage(key)
                    if size:
                        total_size += size
                except Exception:
                    logger.warning(f"Failed to get memory usage for key {key}")
                    continue

            return {
                **counts,
                "total_cached_entries": total_entries,
                "estimated_total_size_mb": (round(total_size / 1024 / 1024, 2) if total_size > 0 else 0),
                "refreshing": self._refreshing,
            }
        except Exception as e:
            logger.error(f"Error getting user cache stats: {e}")
            return {"error": str(e)}


# Global cache service instance
_user_cache_service: UserCacheService | None = None


def get_user_cache_service(redis: Redis) -> UserCacheService:
    """Get the user cache service instance.

    Args:
        redis: Redis client.

    Returns:
        The UserCacheService singleton instance.
    """
    global _user_cache_service
    if _user_cache_service is None:
        _user_cache_service = UserCacheService(redis)
    return _user_cache_service


async def refresh_user_cache_background(redis: Redis, user_id: int, mode: GameMode):
    """Background task: refresh user cache.

    Args:
        redis: Redis client.
        user_id: User ID.
        mode: Game mode.
    """
    try:
        user_cache_service = get_user_cache_service(redis)
        # Create independent database session
        async with with_db() as session:
            await user_cache_service.refresh_user_cache_on_score_submit(session, user_id, mode)
    except Exception as e:
        logger.error(f"Failed to refresh user cache after score submit: {e}")
