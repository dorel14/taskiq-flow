"""
Redis-free tests for RedisCacheAdapter.get_or_create logic.

A minimal in-memory fake replaces the Redis client so these run in CI
without a Redis server (tests/test_cache_redis.py needs a real one).
"""

import asyncio
import datetime as dt
from typing import Any

import pytest

pytest.importorskip("redis")

from taskiq_flow.cache.redis import RedisCacheAdapter


class FakeAsyncRedis:
    """Subset of redis.asyncio.Redis used by RedisCacheAdapter.get_or_create."""

    def __init__(self) -> None:
        self.store: dict[str, Any] = {}

    async def get(self, key: str) -> Any:
        """Return the stored value."""
        return self.store.get(key)

    async def set(
        self,
        key: str,
        value: Any,
        nx: bool = False,
        ex: int | None = None,
    ) -> bool:
        """Store a value, honouring NX."""
        if nx and key in self.store:
            return False
        self.store[key] = value
        return True

    async def setex(self, key: str, ttl: int, value: Any) -> None:
        """Store a value (TTL ignored)."""
        self.store[key] = value

    async def eval(self, script: str, numkeys: int, key: str, value: Any) -> int:
        """Emulate the lock-release Lua script."""
        if self.store.get(key) == value:
            del self.store[key]
            return 1
        return 0


def _cache(lock_timeout: int = 10) -> tuple[RedisCacheAdapter, FakeAsyncRedis]:
    cache = RedisCacheAdapter("redis://localhost:6379", lock_timeout=lock_timeout)
    fake = FakeAsyncRedis()
    cache._redis = fake
    cache._lock_poll_interval = 0.05
    return cache, fake


class TestGetOrCreateSerialization:
    """B7: get_or_create must store values in the same format as set()."""

    @pytest.mark.asyncio
    async def test_numpy_array_round_trip(self) -> None:
        """A numpy array created via get_or_create is read back as an array."""
        np = pytest.importorskip("numpy")
        cache, _ = _cache()
        arr = np.arange(6, dtype="float32").reshape(2, 3)

        await cache.get_or_create("arr", lambda: arr)
        cached = await cache.get("arr")

        assert isinstance(cached, np.ndarray)
        assert np.array_equal(cached, arr)

    @pytest.mark.asyncio
    async def test_non_json_values_keep_str_fallback(self) -> None:
        """Objects JSON cannot encode are still stored via str() (unchanged)."""
        cache, _ = _cache()
        when = dt.datetime(2026, 1, 2, 3, 4, 5)

        value = await cache.get_or_create("when", lambda: {"at": when})

        assert value == {"at": when}
        assert await cache.get("when") == {"at": str(when)}


class TestGetOrCreateLockWait:
    """B7: waiters must wait up to lock_timeout, not a fixed 0.6 s."""

    @pytest.mark.asyncio
    async def test_waiter_gets_value_created_after_one_second(self) -> None:
        """A slow creator (> 0.6 s) no longer makes concurrent waiters time out."""
        cache, fake = _cache(lock_timeout=5)
        fake.store[cache._lock_key("slow")] = "other-process"

        async def other_process_finishes() -> None:
            await asyncio.sleep(1.0)
            fake.store[cache._cache_key("slow")] = '"done"'
            del fake.store[cache._lock_key("slow")]

        writer = asyncio.create_task(other_process_finishes())
        value = await cache.get_or_create("slow", lambda: "should-not-run")
        await writer

        assert value == "done"

    @pytest.mark.asyncio
    async def test_waiter_times_out_after_lock_timeout(self) -> None:
        """If the value never appears, TimeoutError is raised after lock_timeout."""
        cache, fake = _cache(lock_timeout=1)
        fake.store[cache._lock_key("stuck")] = "other-process"

        with pytest.raises(TimeoutError):
            await cache.get_or_create("stuck", lambda: "x")
