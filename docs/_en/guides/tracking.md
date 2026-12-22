---
title: Pipeline Tracking & Monitoring Guide
nav_order: 23
---
# Pipeline Tracking & Monitoring Guide

**Execution status of sequential pipelines with PipelineTrackingManager**

> **Version**: {{ site.version }} | **Related**: [Execution Guide]({{ '/en/guides/execution/' | relative_url }}), [WebSocket Guide]({{ '/en/guides/websocket/' | relative_url }})

---

## Overview

This guide covers:

- `PipelineTrackingManager` — records the status of each `Pipeline` run
- Storage backends (memory, Redis, any storage adapter)
- Status queries and cleanup
- Reacting to events, live updates and Prometheus metrics

Full signatures are in the [Tracking API reference]({{ '/en/api/tracking/' | relative_url }}).

---

## 1. Quick Start

```python
from taskiq_flow import Pipeline, PipelineMiddleware, PipelineTrackingManager

tracking = PipelineTrackingManager().with_auto_storage(broker)

# The middleware updates step and pipeline status on the workers
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))

pipeline = Pipeline(broker, load).call_next(process).with_tracking(tracking)

task = await pipeline.kiq(data)
await task.wait_result()

status = await tracking.get_status(pipeline.pipeline_id)
print(status.status)                 # PipelineStatus.COMPLETED
print(len(status.steps))             # steps recorded
print(status.finished_at - status.started_at)
```

> `kiq()` creates the record and gives the run a new `pipeline_id` when tracking
> is enabled; read `pipeline.pipeline_id` right after `kiq()`.

---

## 2. PipelineTrackingManager

### 2.1. Initialization

```python
from taskiq_flow import PipelineTrackingManager
from taskiq_flow.tracking import InMemoryPipelineStorage, RedisPipelineStorage

# Option 1: pick the storage from the broker type (recommended)
tracking = PipelineTrackingManager().with_auto_storage(broker)

# Option 2: explicit storage
tracking = PipelineTrackingManager(InMemoryPipelineStorage())
tracking = PipelineTrackingManager(RedisPipelineStorage(redis_url="redis://localhost:6379"))
```

`with_auto_storage` uses Redis for Redis brokers (URL read from the broker) and
memory otherwise; pass `redis_url=` to use Redis with RabbitMQ or Kafka brokers.

### 2.2. Storage Lifetime

Both storages expire records after `ttl_seconds` (default 3600):

- Development, tests, single process → memory
- Several workers or restarts → Redis (shared, persistent)

---

## 3. Status Model

`get_status()` returns a `PipelineStatusInfo` (Pydantic model):

| Field | Type | Description |
|-------|------|-------------|
| `pipeline_id` | `str` | Run id |
| `status` | `PipelineStatus` | `pending`, `running`, `completed`, `failed` |
| `total_steps` / `current_step` | `int` | Progress |
| `created_at` / `started_at` / `finished_at` | `datetime` | Timestamps (UTC) |
| `result` | `Any` | Final value |
| `error` | `str \| None` | Error message |
| `steps` | `list[StepStatusInfo]` | `step_index`, `task_name`, `task_id`, `status`, `started_at`, `finished_at`, `retries`, `error` |

Durations are not stored: compute them from the timestamps.

---

## 4. Querying Status

```python
from taskiq_flow.tracking.models import PipelineStatus

status = await tracking.get_status(pipeline_id)   # None if unknown
recent = await tracking.list_recent(limit=10)       # most recent runs

failed = [s for s in recent if s.status == PipelineStatus.FAILED]
```

There is no server-side filter or date query: filter the list in Python, or
query Redis yourself for larger volumes.

### Cleanup

```python
removed = await tracking.cleanup(ttl_seconds=7 * 24 * 3600)  # older than 7 days
```

---

## 5. Storage Backends

### 5.1. InMemoryPipelineStorage

```python
from taskiq_flow.tracking import InMemoryPipelineStorage

storage = InMemoryPipelineStorage(ttl_seconds=3600)
```

Fast, zero setup, not shared between processes, lost on restart.

### 5.2. RedisPipelineStorage

```python
from taskiq_flow.tracking import RedisPipelineStorage

storage = RedisPipelineStorage(redis_url="redis://localhost:6379", ttl_seconds=86400)
# or share an existing client
storage = RedisPipelineStorage(redis_client=redis_client)
```

Shared by all workers, survives restarts, keys expire after `ttl_seconds`.

### 5.3. Other Backends

`PipelineTrackingManager` also accepts any `BaseStorageAdapter` (memory, Redis,
SQLite — see [Storage API]({{ '/en/api/storage/' | relative_url }})), or your own
subclass of `PipelineStorage` (see [Custom Storage]({{ '/en/api/tracking/' | relative_url }}#custom-storage)).

---

## 6. Live Updates over WebSocket

The middleware emits hook events (`PipelineStartEvent`, `StepCompleteEvent`, …)
when it has a `HookManager`. Bridge them to WebSocket clients:

```python
from taskiq_flow import HookManager, PipelineMiddleware
from taskiq_flow.hooks import setup_websocket_bridge

hooks = HookManager()
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking, hook_manager=hooks))
setup_websocket_bridge(hooks)

pipeline = Pipeline(broker, load).with_hooks(hooks).with_tracking(tracking)
```

See the [WebSocket Guide]({{ '/en/guides/websocket/' | relative_url }}) for the FastAPI endpoint.

---

## 7. Metrics

Tracking does not aggregate statistics. Use Prometheus metrics instead:

```python
from fastapi import FastAPI
from taskiq_flow.metrics import MetricsMiddleware
from taskiq_flow.metrics.exporters.prometheus import get_metrics_endpoint

MetricsMiddleware(hooks)  # records pipeline/step counters from hook events

app = FastAPI()
app.get("/metrics")(get_metrics_endpoint())
```

Success rate, durations and failure counts are then PromQL queries over
`taskiq_flow_pipeline_executions_total`, `taskiq_flow_task_duration_seconds`, etc.

---

## 8. Reacting to Events

`PipelineTrackingManager` has no listener API. Register callbacks on the
`HookManager` used by the middleware:

```python
async def alert_on_failure(event):
    await send_alert(f"Pipeline {event.pipeline_id} failed")

hooks.register("PipelineErrorEvent", alert_on_failure)
```

---

## 9. Exporting Status

```python
status = await tracking.get_status(pipeline_id)
payload = status.model_dump(mode="json")   # dict ready for an API response
```

Serve it from your own endpoint; the [visualization API]({{ '/en/guides/api/' | relative_url }})
serves DAG structure, not tracking status.

---

## 10. Production Best Practices

1. **Use Redis** when several workers run pipelines.
2. **Set `ttl_seconds`** to how long you need history (Redis expires keys itself).
3. **Add `PipelineMiddleware(tracking_manager=...)` on the workers' broker**: that is where steps run.
4. **Schedule `cleanup()`** for in-memory storage in long-lived processes.

---

## 11. Troubleshooting

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| `get_status()` returns `None` | Wrong id (a new one is generated per `kiq()`), or tracking not enabled | Read `pipeline.pipeline_id` after `kiq()`; call `with_tracking(tracking)` |
| Status stays `pending` | No `PipelineMiddleware` on the workers | `broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))` |
| Status differs between workers | In-memory storage | Use `RedisPipelineStorage` |

---

## 12. Summary

| Need | API |
|------|-----|
| Create | `PipelineTrackingManager().with_auto_storage(broker)` |
| Enable | `pipeline.with_tracking(tracking)` + `PipelineMiddleware(tracking_manager=tracking)` |
| Query | `get_status(id)`, `list_recent(limit)` |
| Cleanup | `cleanup(ttl_seconds)` |
| Live / alerts | `HookManager` + `setup_websocket_bridge` / `register` |
| Metrics | `MetricsMiddleware` + `get_metrics_endpoint` |

---

## Next Steps

- **[WebSocket Guide]({{ '/en/guides/websocket/' | relative_url }})** — Stream events to clients
- **[Tracking API]({{ '/en/api/tracking/' | relative_url }})** — Full reference
- **[Execution Guide]({{ '/en/guides/execution/' | relative_url }})** — Error modes and timeouts
