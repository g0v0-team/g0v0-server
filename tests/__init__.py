from fnmatch import fnmatchcase
from unittest.mock import AsyncMock


def mock_redis(storage: dict[str, str]) -> AsyncMock:
    redis = AsyncMock()
    redis.get.side_effect = storage.get
    redis.set.side_effect = lambda key, value, **_kwargs: storage.update({key: value})
    redis.unlink.side_effect = lambda *keys: sum(storage.pop(key, None) is not None for key in keys)

    async def scan_iter(match, **_kwargs):
        for key in tuple(storage):
            if fnmatchcase(key, match):
                yield key

    redis.scan_iter = scan_iter
    return redis
