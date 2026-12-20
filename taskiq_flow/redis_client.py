"""
Shared Redis client creation for the cache, storage and tracking adapters.

Every Redis adapter accepts an optional ``redis_client``: pass the same
``redis.asyncio.Redis`` instance to all of them to share one connection pool
instead of opening one pool per adapter.
"""

from typing import Any


def create_async_redis(
    redis_module: Any,
    redis_url: str,
    owner: str,
    redis_client: Any | None = None,
) -> Any:
    """
    Return ``redis_client`` if given, else a new client for ``redis_url``.

    Args:
        redis_module: The adapter's ``redis.asyncio`` module (None when the
            redis package is missing).
        redis_url: Connection URL used when no client is provided.
        owner: Adapter name, used in the error message.
        redis_client: Existing ``redis.asyncio.Redis`` client to share.

    Raises:
        ImportError: If no client is given and the redis package is missing.

    """
    if redis_client is not None:
        return redis_client
    if redis_module is None:
        raise ImportError(
            f"redis package is required for {owner}. Install with: pip install redis",
        )
    return redis_module.from_url(redis_url)
