---
title: Installation Guide
nav_order: 11
---
# Installation Guide

**How to install Taskiq-Flow and set up your environment**

---

## Prerequisites

- **Python** ≥3.11
- **pip** (Python package installer)
- Optional: **Redis** (for distributed tracking/storage)

---

## Basic Installation

Install Taskiq-Flow from PyPI:

```bash
pip install taskiq taskiq-flow
```

That's it! You're ready to start building pipelines.

---

## Optional Dependencies

Taskiq-Flow supports additional features via optional extras:

```bash
# Everything
pip install "taskiq-flow[all]"

# Brokers support (Kafka + RabbitMQ + Redis)
pip install "taskiq-flow[brokers]"

# Scheduling capabilities (APScheduler + SQLAlchemy)
pip install "taskiq-flow[scheduler]"

# Scientific data types (numpy, xarray, zarr)
pip install "taskiq-flow[scientific]"

# Feature extras
pip install "taskiq-flow[api]"        # FastAPI visualization API
pip install "taskiq-flow[viz]"        # networkx graph analysis
pip install "taskiq-flow[redis]"      # Redis cache/storage/tracking
pip install "taskiq-flow[storage]"    # SQLite/SQLAlchemy storage, TaskiqFlowConfig
pip install "taskiq-flow[metrics]"    # Prometheus metrics
pip install "taskiq-flow[resources]"  # psutil resource-aware parallelism
```

| Extra | Installs |
|-------|----------|
| `all` | Every optional feature |
| `brokers` | `taskiq-aio-kafka`, `taskiq-aio-pika`, `taskiq-redis` |
| `scheduler` | `apscheduler[sqlalchemy]` (DB-backed job persistence) |
| `scientific` | `numpy`, `xarray`, `zarr` |
| `api` | `fastapi`, `slowapi`, `uvicorn`, `httpx`, `networkx`, `pydantic-settings`, `prometheus-client`, `pyjwt` (visualization API, WebSocket, rate limiting) |
| `viz` | `networkx` (critical path, parallel groups, `to_networkx`) |
| `redis` | `redis` (Redis cache, storage and tracking) |
| `storage` | `sqlalchemy[asyncio]`, `aiosqlite`, `pydantic-settings` (SQLite storage, `TaskiqFlowConfig`) |
| `metrics` | `prometheus-client` (`MetricsCollector`, `MetricsMiddleware`) |
| `resources` | `psutil` (live CPU/memory reading for `ResourceAwareExecutor`) |

> **Note**: the core install only depends on `taskiq` and `pydantic`. Without `psutil`, `ResourceAwareExecutor` falls back to a fixed parallelism of 4.

> **Security**: NumPy and XArray values are stored as plain JSON. Zarr objects are stored with `pickle`, which is **disabled by default** because unpickling data read from a shared Redis/SQLite backend can execute arbitrary code. If every backend is trusted, enable it with `TASKIQ_FLOW_ALLOW_PICKLE=1` or `taskiq_flow.serialization.set_allow_pickle(True)`.

---

## Verify Installation

Create a simple test file `test_install.py`:

```python
from taskiq import InMemoryBroker
from taskiq_flow import Pipeline, PipelineMiddleware

broker = InMemoryBroker()
broker.add_middlewares(PipelineMiddleware())

@broker.task
def hello(name: str) -> str:
    return f"Hello, {name}!"

async def main():
    pipeline = Pipeline(broker).call_next(hello)
    task = await pipeline.kiq("World")
    result = await task.wait_result()
    print(result.return_value)  # Should print: Hello, World!

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

Run:

```bash
python test_install.py
```

Expected output:
```
Hello, World!
```

---

## Next Steps

Once installed, continue with:

- **[Quick Start Guide]({{ '/en/quickstart/' | relative_url }})** — Build your first pipeline
- **[Core Concepts]({{ '/en/guides/core-concepts/' | relative_url }})** — Understand fundamental ideas

---

*Installation completed successfully? Proceed to [Quick Start]({{ '/en/quickstart/' | relative_url }}).*
