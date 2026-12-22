---
permalink: /en/api/websocket/
title: 'API Reference: WebSocket Integration'
nav_order: 34
color_scheme: dark
---
# API Reference: WebSocket Integration

**HookManager, WebSocket bridge, and real-time event transport via FastAPI**

> **Version**: {{ site.version }} | **Module**: `taskiq_flow.hooks`, `taskiq_flow.integration.websocket`

---

## HookManager

Central event bus: `PipelineMiddleware` and `Pipeline.kiq()` dispatch events to it,
it calls your callbacks and forwards events to transports (WebSocket bridge).

```python
from taskiq_flow import PipelineMiddleware
from taskiq_flow.hooks import HookManager

hook_manager = HookManager()
broker.add_middlewares(PipelineMiddleware(hook_manager=hook_manager))
pipeline = Pipeline(broker, first_task).with_hooks(hook_manager)
```

**Events emitted**: `PipelineStartEvent`, `StepStartEvent`, `StepCompleteEvent`,
`StepErrorEvent`, `StepRetryEvent`, `PipelineCompleteEvent`, `PipelineErrorEvent`.

### Registering Callbacks

```python
async def on_step_complete(event):
    print(f"{event.task_name} finished in {event.duration:.2f}s")

hook_manager.register("StepCompleteEvent", on_step_complete)

# Optional filter, applied to this callback only
hook_manager.register(
    "PipelineErrorEvent",
    alert,
    filter_fn=lambda e: e.pipeline_id.startswith("billing-"),
)
```

`register(event_type, callback, filter_fn=None)` accepts sync or async callables.
`event_type` is the event class name (or `EventType.STEP_COMPLETE`, …).

---

## Event Types

All events derive from `PipelineEvent` (Pydantic) and share
`pipeline_id: str`, `timestamp: datetime` (UTC) and `event_type: EventType`.

| Event | Extra fields |
|-------|--------------|
| `PipelineStartEvent` | `task_count` |
| `StepStartEvent` | `step_index`, `task_name`, `task_id`, `attempt` |
| `StepCompleteEvent` | `step_index`, `task_name`, `task_id`, `result`, `duration` (s), `attempt` |
| `StepErrorEvent` | `step_index`, `task_name`, `task_id`, `error`, `attempt`, `max_attempts` |
| `StepRetryEvent` | `step_index`, `task_name`, `task_id`, `error`, `attempt`, `max_attempts`, `wait_time` |
| `PipelineCompleteEvent` | `result`, `duration` (s), `success_rate` |
| `PipelineErrorEvent` | `error`, `failed_steps` |

```python
from taskiq_flow.hooks import PipelineErrorEvent, StepErrorEvent

event = StepErrorEvent(
    pipeline_id="my_pipeline",
    step_index=1,
    task_name="failing_task",
    task_id="abc",
    error="ValueError: invalid input",
)
await hook_manager.dispatch(event)
```

---

## WebSocket Integration (FastAPI)

Taskiq-Flow uses a **FastAPI-only** WebSocket integration. WebSocket events are served via a FastAPI `WebSocket` route at `/ws/{pipeline_id}` in your application.

### setup_websocket_bridge

Connects the `HookManager` event system to the WebSocket transport layer:

```python
from taskiq_flow.hooks import HookManager, setup_websocket_bridge

hook_manager = HookManager()
setup_websocket_bridge(hook_manager)
# Now all pipeline events are forwarded to the WebSocket transport
```

Once the bridge is active, mount the FastAPI WebSocket endpoint in your application:

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

Clients connect to `ws://<host>:<port>/ws/<pipeline_id>` and receive real-time pipeline events. The `pipeline_id` in the URL path is used to subscribe the client to that specific pipeline's event channel.

### get_fastapi_ws_manager

Get the singleton FastAPIWebSocketManager instance:

```python
from taskiq_flow.integration.websocket.fastapi_ws import get_fastapi_ws_manager

manager = get_fastapi_ws_manager()
print(f"Active channels: {manager.get_channel_ids()}")
print(f"Client count: {manager.get_client_count('pipeline_1')}")
```

### fastapi_websocket_endpoint

The FastAPI WebSocket route handler. Use it as a route callback:

```python
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

The endpoint:
- Accepts the WebSocket connection
- Subscribes the client to the `pipeline_id` channel
- Tracks the connection metric
- Disconnects cleanly on client disconnect

---

### Standalone Server (removed)

The picows-based `PipelineWebSocketServer` was removed in v1.1. Mount the
FastAPI endpoint above instead.

---

## Event Filtering

- **Per pipeline**: clients connect to `/ws/{pipeline_id}` and only receive
  that pipeline's events.
- **Per callback**: `hook_manager.register(event_type, callback, filter_fn=...)`.
- **Client side**: ignore unwanted `event_type` values in the browser.

There is no global filter on what the WebSocket bridge broadcasts.

---

## WebSocket Protocol

### Connection

Clients connect via standard WebSocket to the FastAPI route:

```
ws://localhost:8000/ws/my_pipeline
```

For secure connections (WSS), terminate TLS at a reverse proxy (nginx, Traefik).

### Subscription

After connecting, the client is already subscribed to the pipeline identified by the URL path. Additional subscribe/unsubscribe messages can be sent:

```json
{
  "type": "subscribe",
  "pipeline_id": "my_pipeline"
}
```

Wildcard subscription (receive all events):

```json
{
  "type": "subscribe",
  "pipeline_id": "*"
}
```

Unsubscribe:

```json
{
  "type": "unsubscribe",
  "pipeline_id": "my_pipeline"
}
```

### Message Format (Server → Client)

All messages are JSON with a `type` field:

```json
{
  "type": "StepCompleteEvent",
  "pipeline_id": "pipeline_123",
  "task_name": "process_data",
  "timestamp": "2026-05-05T16:30:00Z"
}
```

Full field reference in the [WebSocket Guide]({{ '/en/guides/websocket/' | relative_url }}).

---

## FastAPI Route Reference

### Mounting the WebSocket Endpoint

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

### Querying Connected Clients

```python
from taskiq_flow.integration.websocket.fastapi_ws import get_fastapi_ws_manager

manager = get_fastapi_ws_manager()
client_count = manager.get_client_count("pipeline_1")
```

Full REST endpoints for querying clients and pipelines are available in the API routes module:

```python
from taskiq_flow.api.routes.websocket import router as ws_router
app.include_router(ws_router, prefix="/api")
```

---

## Multi-Worker Coordination

For multiple workers sharing event state via Redis:

```python
from taskiq_flow.transport import RedisPubSubTransport
from taskiq_flow.hooks.bridge import setup_websocket_bridge
import redis

redis_client = redis.Redis(host="localhost", port=6379)
transport = RedisPubSubTransport(redis_client)
setup_websocket_bridge(hook_manager, use_fastapi=True)
```

All workers subscribe to the same Redis pub/sub channel; events from any worker are broadcast to all WebSocket clients connected to any worker. WebSocket connections are always served through the FastAPI application.

> **Prerequisite**: Install the `[brokers]` extra: `pip install "taskiq-flow[brokers]"` for Redis support.

---

## Production Considerations

### Connection Limits

```python
import asyncio

# Limit concurrent WebSocket connections
MAX_CONNECTIONS = 1000
semaphore = asyncio.Semaphore(MAX_CONNECTIONS)

# In your connection handler:
async def handle_connection(websocket):
    if not semaphore.acquire(blocking=False):
        await websocket.close(code=1013, reason="Too many connections")
        return
    try:
        await websocket_service.handle(websocket)
    finally:
        semaphore.release()
```

### Graceful Shutdown

```python
async def shutdown():
    manager = get_fastapi_ws_manager()
    await manager.close_all()
```

### Monitoring

Expose metrics via the built-in metrics endpoint:

```python
@app.get("/ws/metrics")
async def ws_metrics():
    manager = get_fastapi_ws_manager()
    return {
        "channels": manager.get_channel_ids(),
    }
```

### SSL/TLS

Terminate TLS at a reverse proxy (nginx, Traefik) — never inline in the application:

```nginx
server {
    listen 443 ssl;
    location /ws {
        proxy_pass http://localhost:8000;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
    }
}
```

> **Note**: The legacy `PipelineWebSocketServer` with inline SSL (`ssl_cert`/`ssl_key` parameters) was removed in v1.1. Use a reverse proxy for TLS termination.

---

## Troubleshooting

| Issue | Diagnosis | Fix |
|-------|-----------|-----|
| Clients not receiving events | `setup_websocket_bridge()` not called | Call before pipeline starts |
| Connection refused | FastAPI app not running | Start with `uvicorn app:app` |
| Events delayed | Event filter blocking | Check filter configuration |
| High CPU | Too many connections | Enforce connection limits |

---

## Summary

| Component | Role |
|-----------|------|
| `HookManager` | Collect events from pipelines |
| `BaseEvent` subclasses | Structured event data |
| `register(..., filter_fn=)` | Filter events per callback |
| `setup_websocket_bridge()` | Connects HookManager to WebSocket transport |
| `FastAPIWebSocketManager` | WebSocket client management (singleton) |
| `fastapi_websocket_endpoint()` | FastAPI WebSocket route handler |
| `FastAPI route /ws/{pipeline_id}` | Client-facing WebSocket endpoint |

**Minimum FastAPI setup**:

```python
from fastapi import FastAPI, WebSocket
from taskiq_flow.integration.websocket.fastapi_ws import fastapi_websocket_endpoint
from taskiq_flow.hooks import HookManager, setup_websocket_bridge

hook_manager = HookManager()
setup_websocket_bridge(hook_manager)
pipeline = Pipeline(broker).with_hooks(hook_manager)

app = FastAPI()

@app.websocket("/ws/{pipeline_id}")
async def ws_endpoint(websocket: WebSocket, pipeline_id: str):
    await fastapi_websocket_endpoint(websocket, pipeline_id)
```

---

*For client implementation details, see the [WebSocket Guide]({{ '/en/guides/websocket/' | relative_url }}). For event filtering strategies, see that guide's Section 7.*
