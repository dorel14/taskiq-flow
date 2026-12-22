# mypy: disable-error-code=no-untyped-def
"""Tests for tracking storage factory."""

from unittest.mock import patch

import pytest
from taskiq import InMemoryBroker

from taskiq_flow.broker.detector import BrokerType
from taskiq_flow.tracking.factory import TrackingStorageFactory
from taskiq_flow.tracking.memory_storage import InMemoryPipelineStorage
from taskiq_flow.tracking.redis_storage import RedisPipelineStorage


def test_create_with_inmemory_broker():
    """Test creating storage with InMemoryBroker."""
    broker = InMemoryBroker()
    storage = TrackingStorageFactory.create(broker)

    assert isinstance(storage, InMemoryPipelineStorage)


def test_create_with_redis_broker_mock() -> None:
    """Test creating storage with RedisBroker (mocked)."""

    # Mock a RedisBroker
    class MockRedisBroker:
        def __init__(self, url="redis://localhost:6379") -> None:
            self.url = url

    broker = MockRedisBroker()

    with patch(
        "taskiq_flow.tracking.factory.BrokerDetector.detect",
        return_value=BrokerType.REDIS,
    ):
        storage = TrackingStorageFactory.create(broker, redis_url="redis://test:6379")  # type: ignore[arg-type]

    assert isinstance(storage, RedisPipelineStorage)


def test_create_with_redis_broker_auto_extract():
    """Test creating storage with RedisBroker auto-extract URL."""

    # Mock RedisBroker with url attribute
    class MockRedisBroker:
        def __init__(self, url="redis://localhost:6379") -> None:
            self.url = url

    broker = MockRedisBroker("redis://auto:6379")

    with patch(
        "taskiq_flow.tracking.factory.BrokerDetector.detect",
        return_value=BrokerType.REDIS,
    ):
        storage = TrackingStorageFactory.create(broker)  # type: ignore[arg-type]

    assert isinstance(storage, RedisPipelineStorage)


def test_create_with_rabbitmq_broker():
    """Test creating storage with RabbitMQBroker."""

    class MockRabbitMQBroker:
        pass

    broker = MockRabbitMQBroker()

    with patch(
        "taskiq_flow.tracking.factory.BrokerDetector.detect",
        return_value=BrokerType.RABBITMQ,
    ):
        storage = TrackingStorageFactory.create(broker)  # type: ignore[arg-type]

    assert isinstance(storage, InMemoryPipelineStorage)


def test_create_with_rabbitmq_broker_with_redis():
    """Test creating storage with RabbitMQ broker with Redis URL."""

    class MockRabbitMQBroker:
        pass

    broker = MockRabbitMQBroker()

    with patch(
        "taskiq_flow.tracking.factory.BrokerDetector.detect",
        return_value=BrokerType.RABBITMQ,
    ):
        storage = TrackingStorageFactory.create(broker, redis_url="redis://shared:6379")  # type: ignore[arg-type]

    assert isinstance(storage, RedisPipelineStorage)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://:p%40w@h:1/2", "redis://:p%40w@h:1/2"),
        ("rediss://u:p@h2:6380/0", "rediss://u:p@h2:6380/0"),
        ("redis://localhost", "redis://localhost:6379/0"),
    ],
)
def test_extract_redis_url_from_real_broker(url: str, expected: str) -> None:
    """taskiq_redis brokers keep no url attribute, only a connection pool."""
    pytest.importorskip("taskiq_redis")
    from taskiq_redis import RedisStreamBroker  # noqa: PLC0415

    broker = RedisStreamBroker(url=url)
    assert TrackingStorageFactory._extract_redis_url(broker) == expected


def test_create_with_list_queue_broker_uses_redis() -> None:
    """Regression: a real Redis broker fell back to in-memory tracking."""
    pytest.importorskip("taskiq_redis")
    from taskiq_redis import ListQueueBroker  # noqa: PLC0415

    storage = TrackingStorageFactory.create(ListQueueBroker(url="redis://h:1/0"))
    assert isinstance(storage, RedisPipelineStorage)


def test_extract_redis_url_no_taskiq_redis():
    """Test extracting Redis URL when taskiq_redis not available."""
    broker = InMemoryBroker()
    url = TrackingStorageFactory._extract_redis_url(broker)
    assert url is None


def test_create_with_ttl():
    """Test creating storage with custom TTL."""
    broker = InMemoryBroker()
    storage = TrackingStorageFactory.create(broker, ttl_seconds=7200)

    # InMemory doesn't use TTL, but Redis does
    assert isinstance(storage, InMemoryPipelineStorage)

    # Test with Redis
    class MockRedisBroker:
        pass

    broker = MockRedisBroker()  # type: ignore[assignment]

    with patch(
        "taskiq_flow.tracking.factory.BrokerDetector.detect",
        return_value=BrokerType.REDIS,
    ):
        storage = TrackingStorageFactory.create(
            broker,
            redis_url="redis://test:6379",
            ttl_seconds=7200,
        )

    assert isinstance(storage, RedisPipelineStorage)


def test_create_with_unknown_broker():
    """Test creating storage with unknown broker type."""

    class UnknownBroker:
        pass

    broker = UnknownBroker()
    storage = TrackingStorageFactory.create(broker)  # type: ignore[arg-type]

    assert isinstance(storage, InMemoryPipelineStorage)


def test_create_with_rabbitmq_broker_no_redis():
    """Test creating storage with RabbitMQ broker without Redis URL."""

    # Mock RabbitMQ broker
    class MockRabbitMQBroker:
        pass

    broker = MockRabbitMQBroker()
    storage = TrackingStorageFactory.create(broker)  # type: ignore[arg-type]

    assert isinstance(storage, InMemoryPipelineStorage)
