---
permalink: /en/api/tracking/
title: 'API Reference: Tracking & Monitoring'
nav_order: 33
color_scheme: dark
---
# API Reference: Tracking & Monitoring

**PipelineTrackingManager, storage backends, and status models**

> **Version**: {{ site.version }} | **Module**: `taskiq_flow.tracking`, `taskiq_flow.tracking.models`

---

## PipelineTrackingManager

Records and returns the execution status of sequential `Pipeline` runs.

```python
from taskiq_flow import PipelineTrackingManager
from taskiq_flow.tracking import InMemoryPipelineStorage

tracking = PipelineTrackingManager(InMemoryPipelineStorage())
# or pick the storage from the broker type
tracking = PipelineTrackingManager().with_auto_storage(broker)
```

**Constructor**: `PipelineTrackingManager(storage=None)`. `storage` is a `PipelineStorage`
or any `BaseStorageAdapter` (see [Storage]({{ '/en/api/storage/' | relative_url }})).

**Storage selection** (`with_auto_storage(broker, redis_url=None, ttl_seconds=3600)`):

| Broker | Selected storage |
|--------|------------------|
| Redis broker | `RedisPipelineStorage` (URL taken from the broker when not given) |
| RabbitMQ / Kafka | `RedisPipelineStorage` if `redis_url` is given, else in-memory |
| Other (`InMemoryBroker`, …) | `InMemoryPipelineStorage` |

---

## Attaching to a Pipeline

Tracking needs two things: the pipeline must create the record, and the
`PipelineMiddleware` must update it as steps run.

```python
from taskiq_flow import Pipeline, PipelineMiddleware

broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))

pipeline = Pipeline(broker, first_task).call_next(second_task)
pipeline.with_tracking(tracking)  # or with_tracking(manager=tracking)

task = await pipeline.kiq(data)
status = await tracking.get_status(pipeline.pipeline_id)
```

---

## Methods

### Querying

```python
status = await tracking.get_status(pipeline_id)        # PipelineStatusInfo | None
recent = await tracking.list_recent(limit=10)          # list[PipelineStatusInfo]
```

### Recording (called by `PipelineMiddleware`, rarely by hand)

```python
await tracking.initiate(pipeline_id, total_steps)
await tracking.mark_pipeline_started(pipeline_id)
await tracking.mark_step_started(pipeline_id, step_index, task_id, task_name)
await tracking.mark_step_completed(pipeline_id, step_index)
await tracking.mark_step_failed(pipeline_id, step_index, error)
await tracking.mark_pipeline_completed(pipeline_id, result)
await tracking.mark_pipeline_failed(pipeline_id, error)
```

### Maintenance

```python
removed = await tracking.cleanup(ttl_seconds=3600)  # number of records removed
```

### Reacting to events

The manager has no listener API. To react to pipeline events, register
callbacks on a `HookManager` (see [WebSocket]({{ '/en/api/websocket/' | relative_url }})):

```python
from taskiq_flow.hooks import HookManager

hooks = HookManager()

async def on_failed(event):
    await send_alert(event.pipeline_id)

hooks.register("PipelineErrorEvent", on_failed)  # or EventType.PIPELINE_ERROR
broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking, hook_manager=hooks))
```

---

## Storage Backends

### InMemoryPipelineStorage

```python
from taskiq_flow.tracking import InMemoryPipelineStorage

storage = InMemoryPipelineStorage(ttl_seconds=3600)
```

- Zero configuration, no I/O
- **Not shared between workers**, lost on restart
- Records older than `ttl_seconds` are purged
- Good for development, tests, single process

### RedisPipelineStorage

```python
from taskiq_flow.tracking import RedisPipelineStorage

storage = RedisPipelineStorage(redis_url="redis://localhost:6379", ttl_seconds=3600)
# or reuse an existing client
storage = RedisPipelineStorage(redis_client=my_redis_client)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `redis_url` | `str` | `"redis://localhost:6379"` | Used when no client is given |
| `ttl_seconds` | `int` | `3600` | Key expiry |
| `redis_client` | `Redis \| None` | `None` | Shared client (see [Cache]({{ '/en/api/cache/' | relative_url }})) |

Shared across workers and persistent: use it in production.

---

## Data Models

### PipelineStatusInfo

Returned by `get_status()` and `list_recent()` (Pydantic model).

| Attribute | Type | Description |
|-----------|------|-------------|
| `pipeline_id` | `str` | Unique identifier |
| `status` | `PipelineStatus` | `pending`, `running`, `completed`, `failed` |
| `total_steps` | `int` | Expected number of steps |
| `current_step` | `int` | Index of the running step |
| `created_at` | `datetime` | Record creation (UTC) |
| `started_at` | `datetime \| None` | First start |
| `finished_at` | `datetime \| None` | End time |
| `result` | `Any` | Final value when completed |
| `error` | `str \| None` | Error message when failed |
| `steps` | `list[StepStatusInfo]` | Per-step status |

### StepStatusInfo

| Attribute | Type | Description |
|-----------|------|-------------|
| `step_index` | `int` | 0-based position in the pipeline |
| `task_name` | `str` | Task name |
| `task_id` | `str` | TaskIQ task id |
| `status` | `StepStatus` | `pending`, `running`, `completed`, `failed` |
| `started_at` / `finished_at` | `datetime \| None` | Timestamps |
| `retries` | `int` | Retry attempts |
| `error` | `str \| None` | Error message |

```python
from taskiq_flow.tracking.models import PipelineStatus, PipelineStatusInfo

if status and status.status is PipelineStatus.FAILED:
    print(status.error)
```

---

## Custom Storage

Subclass `PipelineStorage` and implement its async methods:

```python
from taskiq_flow.tracking import PipelineStorage
from taskiq_flow.tracking.models import PipelineStatusInfo

class PostgresStorage(PipelineStorage):
    async def create_pipeline(self, pipeline_id: str, total_steps: int) -> None: ...
    async def start_pipeline(self, pipeline_id: str) -> None: ...
    async def complete_pipeline(self, pipeline_id: str, result) -> None: ...
    async def fail_pipeline(self, pipeline_id: str, error: str) -> None: ...
    async def start_step(self, pipeline_id, step_index, task_id, task_name) -> None: ...
    async def complete_step(self, pipeline_id: str, step_index: int) -> None: ...
    async def fail_step(self, pipeline_id: str, step_index: int, error: str) -> None: ...
    async def get_pipeline_status(self, pipeline_id: str) -> PipelineStatusInfo | None: ...
    async def list_pipelines(self, limit: int = 10) -> list[PipelineStatusInfo]: ...
    async def cleanup_old(self, ttl_seconds: int = 3600) -> int: ...

tracking = PipelineTrackingManager(PostgresStorage())
```

A generic `BaseStorageAdapter` (memory, Redis, SQLite) is also accepted and wrapped automatically.

---

## Troubleshooting

| Issue | Likely cause | Fix |
|-------|--------------|-----|
| `get_status()` returns `None` | No `PipelineMiddleware` on the broker | `broker.add_middlewares(PipelineMiddleware(tracking_manager=tracking))` |
| Status stuck in `pending` | Middleware not registered on the worker broker | Add the middleware where workers run |
| Statuses not shared between workers | In-memory storage | Use `RedisPipelineStorage` |

---

*Combine with [WebSocket]({{ '/en/api/websocket/' | relative_url }}) for real-time streaming. See [Tracking Guide]({{ '/en/guides/tracking/' | relative_url }}) for usage patterns.*
