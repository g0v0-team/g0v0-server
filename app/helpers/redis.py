"""Redis helper utilities.

Provides key scanning helpers shared by cache services.
"""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from redis.asyncio import Redis

SCAN_COUNT = 500


async def scan_keys(redis: "Redis", pattern: str, count: int = SCAN_COUNT) -> list[Any]:
    """Return keys matching ``pattern`` via ``SCAN``, de-duplicated in first-seen order.

    ``SCAN`` may return the same key multiple times within a single iteration,
    so callers that count or sample the result must not see duplicates.
    """
    keys: dict[Any, None] = {}
    async for key in redis.scan_iter(match=pattern, count=count):
        keys[key] = None
    return list(keys)
