"""
Factory de création de stockage pour le tracking.

Cette fabrique détecte automatiquement le type de broker et crée
le stockage approprié (Redis ou mémoire). Elle peut également
extraire l'URL Redis depuis le broker si disponible.

Auteur: SoniqueBay Team
Version: 1.0.2
"""

from taskiq import AsyncBroker

from taskiq_flow.broker.detector import BrokerDetector, BrokerType
from taskiq_flow.storage.factory import _extract_redis_url_from_broker
from taskiq_flow.tracking.memory_storage import InMemoryPipelineStorage
from taskiq_flow.tracking.redis_storage import RedisPipelineStorage
from taskiq_flow.tracking.storage import PipelineStorage


class TrackingStorageFactory:
    """Factory for creating appropriate pipeline storage based on broker."""

    @staticmethod
    def create(
        broker: AsyncBroker,
        redis_url: str | None = None,
        ttl_seconds: int = 3600,
    ) -> PipelineStorage:
        """Create storage based on broker type auto-detection."""
        broker_type = BrokerDetector.detect(broker)

        if broker_type == BrokerType.REDIS:
            # Try to extract Redis URL from broker if not provided
            if redis_url is None:
                redis_url = TrackingStorageFactory._extract_redis_url(broker)
            if redis_url:
                return RedisPipelineStorage(redis_url, ttl_seconds)
            # Fallback to memory if Redis URL not available
            return InMemoryPipelineStorage()

        if broker_type in (BrokerType.RABBITMQ, BrokerType.KAFKA):
            # For brokers without shared storage, use Redis if URL provided
            if redis_url:
                return RedisPipelineStorage(redis_url, ttl_seconds)
            return InMemoryPipelineStorage()

        # InMemory or unknown
        return InMemoryPipelineStorage()

    @staticmethod
    def _extract_redis_url(broker: AsyncBroker) -> str | None:
        """Extract Redis URL from broker if possible."""
        return _extract_redis_url_from_broker(broker)
