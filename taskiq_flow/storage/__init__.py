"""
Module de stockage pour TaskIQ-Flow.

Fournit des adaptateurs de stockage interchangeables pour le tracking,
l'ordonnancement et d'autres composants.

Auteur: SoniqueBay Team
Version: 1.2.0
"""

from typing import TYPE_CHECKING, Any

from taskiq_flow.storage.base import (
    BaseCacheAdapter,
    BaseStorageAdapter,
    StorageEntry,
)
from taskiq_flow.storage.memory import InMemoryStorageAdapter
from taskiq_flow.storage.redis import RedisStorageAdapter

if TYPE_CHECKING:
    from taskiq_flow.storage.sqlite import SQLiteStorageAdapter


def __getattr__(name: str) -> Any:
    # SQLiteStorageAdapter pulls SQLAlchemy (slow import): load it on first use.
    if name == "SQLiteStorageAdapter":
        from taskiq_flow.storage.sqlite import (  # noqa: PLC0415
            SQLiteStorageAdapter,
        )

        return SQLiteStorageAdapter
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "BaseCacheAdapter",
    "BaseStorageAdapter",
    "InMemoryStorageAdapter",
    "RedisStorageAdapter",
    "SQLiteStorageAdapter",
    "StorageEntry",
]
