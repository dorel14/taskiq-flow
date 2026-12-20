"""Tests for the shared Redis client and serialization of the Redis adapters."""

from typing import Any

import pytest

from taskiq_flow.redis_client import create_async_redis
from taskiq_flow.serialization import dumps_scientific_lenient, loads_scientific

pytest.importorskip("redis")

from taskiq_flow.cache.redis import RedisCacheAdapter
from taskiq_flow.storage.redis import RedisStorageAdapter
from taskiq_flow.tracking.redis_storage import RedisPipelineStorage


class TestSharedClient:
    """One client can be shared by every Redis adapter."""

    def test_adapters_reuse_the_given_client(self) -> None:
        """No adapter opens its own pool when a client is passed."""
        client: Any = object()
        assert RedisCacheAdapter(redis_client=client)._redis is client
        assert RedisStorageAdapter(redis_client=client)._redis is client
        assert RedisPipelineStorage(redis_client=client).redis is client

    def test_client_is_used_even_without_redis_package(self) -> None:
        """A provided client needs no module (e.g. a fake in tests)."""
        client = object()
        assert create_async_redis(None, "redis://x", "Owner", client) is client

    def test_missing_package_without_client_raises(self) -> None:
        """The historical ImportError message is kept."""
        with pytest.raises(ImportError, match="redis package is required for Owner"):
            create_async_redis(None, "redis://x", "Owner")


class TestLenientSerialization:
    """Results that JSON cannot encode no longer break persistence."""

    def test_plain_json_is_unchanged(self) -> None:
        """Plain values keep the historical JSON format."""
        assert dumps_scientific_lenient({"a": [1, 2]}) == '{"a": [1, 2]}'

    def test_unknown_objects_fall_back_to_str(self) -> None:
        """Non-JSON objects are stored through str()."""

        class Custom:
            def __str__(self) -> str:
                return "custom"

        assert loads_scientific(dumps_scientific_lenient({"v": Custom()})) == {
            "v": "custom",
        }

    def test_numpy_round_trip(self) -> None:
        """Numpy arrays survive the round trip."""
        np = pytest.importorskip("numpy")
        arr = np.arange(6).reshape(2, 3)
        out = loads_scientific(dumps_scientific_lenient({"arr": arr}))
        assert np.array_equal(out["arr"], arr)


@pytest.mark.asyncio
async def test_tracking_stores_numpy_result(redis_test_url: str) -> None:
    """complete_pipeline used json.dumps and failed on numpy results."""
    np = pytest.importorskip("numpy")
    storage = RedisPipelineStorage(redis_test_url)
    try:
        await storage.redis.ping()  # type: ignore[misc]
    except Exception as e:
        pytest.skip(f"Redis not available for testing: {e}")
    await storage.redis.flushdb()  # type: ignore[misc]

    await storage.create_pipeline("np_pipe", 1)
    await storage.start_pipeline("np_pipe")
    await storage.complete_pipeline("np_pipe", np.array([1.5, 2.5]))

    status = await storage.get_pipeline_status("np_pipe")
    assert status is not None
    assert np.array_equal(status.result, np.array([1.5, 2.5]))
