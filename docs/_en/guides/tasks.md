---
title: Tasks Guide
nav_order: 21
---
# Tasks Guide

**Defining tasks, decorators, metadata, and resource management**

> **Version**: {{ site.version }} | **Related**: [Pipelines Guide]({{ '/en/guides/pipelines/' | relative_url }}), [Execution Guide]({{ '/en/guides/execution/' | relative_url }})

---

## Overview

Tasks are the fundamental building blocks of Taskiq-Flow pipelines. This guide covers:

- Task definition with `@broker.task`
- The `@pipeline_task` decorator for dataflow pipelines
- Task metadata and annotations
- Resource profiles and constraints
- Retry configuration
- Input/output specification

---

## 1. What Is a Task?

A **Task** is an asynchronous function that can be executed by a Taskiq broker, optionally with retry logic, timeouts, and metadata for pipeline orchestration.

### Minimal Task Definition

```python
from taskiq import InMemoryBroker

broker = InMemoryBroker()

@broker.task
async def my_task(value: int) -> int:
    return value * 2
```

**Requirements**:
- Must be an `async def` function (or regular `def` for sync tasks)
- Must be decorated with `@broker.task` (or `@broker.task(...)` with options)
- Can accept any serializable parameters
- Must return a JSON-serializable value

---

## 2. Task Decorators

### 2.1. `@broker.task` — Basic Task

```python
@broker.task
def add(a: int, b: int) -> int:
    return a + b
```

**Options**:

```python
@broker.task(
    timeout=30,           # Seconds before task times out
    retry_policy=None,    # Custom RetryPolicy (see Retry Guide)
    max_retries=3,        # Override global default
    queue="default",      # Route to specific queue
    labels={"type": "cpu"} # Custom metadata labels
)
async def slow_task():
    await asyncio.sleep(10)
    return "done"
```

### 2.2. `@pipeline_task` — Dataflow Annotation

For `DataflowPipeline`, use `@pipeline_task(output=...)` to declare what the task produces:

```python
from taskiq_flow import pipeline_task

@broker.task
@pipeline_task(output="features")
def extract(data: list[str]) -> dict:
    return {"features": compute_features(data)}

# Downstream task automatically receives 'features' parameter:
@broker.task
@pipeline_task(output="tags")
def tag(features: dict) -> list[str]:
    # 'features' is automatically passed from extract_task
    return generate_tags(features)
```

**Parameters**:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `output` | `str` | required | Output key name |
| `inputs` | `list[str] \| None` | inferred | Input keys (inferred from the function parameters when omitted) |
| `retries` | `int` | `0` | Extra attempts after the first one |
| `retry_delay` | `float` | `1.0` | First retry delay (seconds) |
| `retry_backoff` | `float` | `2.0` | Delay multiplier per attempt |
| `retry_jitter` | `bool` | `True` | ±10 % random jitter on each delay |
| `max_retry_time` | `int` | `300` | Upper bound for all retries (seconds) |
| `resources` | `dict \| None` | `None` | Resource hints, e.g. `{"estimated_memory_mb": 500}` |

For several outputs use [`@pipeline_task_multi_output`](#23-pipeline_task_multi_output--alternative).

### 2.3. `@pipeline_task_multi_output` — Alternative

Declares several outputs; the task returns a dict keyed by output name:

```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"x": int, "y": int})
def split(value: int) -> dict[str, int]:
    return {"x": value // 2, "y": value % 2}
```

---

## 3. Task Metadata

### 3.1. Name and Labels

Name and labels belong to taskiq's `@broker.task(task_name=None, **labels)`:

```python
@broker.task(task_name="process_audio_track", category="audio_processing", priority="high")
async def process_track(track_id: str) -> dict:
    return {"track": track_id, "status": "processed"}
```

### 3.2. Reading Pipeline Metadata

```python
from taskiq_flow import get_pipeline_metadata

meta = get_pipeline_metadata(extract_spectrogram)
# {"output": "spectrogram", "inputs": [...], "retries": 0, "is_pipeline_task": True, ...}
```

Use the function docstring for human-readable descriptions.

---

## 4. Resource Hints (experimental)

`@pipeline_task(resources=...)` stores CPU/RAM estimates in the task metadata:

```python
@broker.task
@pipeline_task(
    output="features",
    resources={"estimated_memory_mb": 2048, "estimated_cpu_cores": 2.0},
)
def heavy_computation(data): ...
```

They are only used by `ExecutionEngine(resource_aware=True, resource_profiles=...)`,
which is experimental and does not route tasks to specific workers. See the
[Performance Guide]({{ '/en/guides/performance/' | relative_url }}).

---

## 5. Input/Output Specification

### 5.1. Type Hints for Documentation

```python
@broker.task
async def process(
    text: str,                   # Required input
    max_length: int = 100,       # Optional with default
    *,
    strict: bool = False         # Keyword-only argument
) -> dict:
    return {"processed": text[:max_length]}
```

### 5.2. Pydantic Models (Recommended for Complex Data)

```python
from pydantic import BaseModel

class AudioFeatures(BaseModel):
    duration: float
    tempo: float
    key: str

@broker.task
async def extract_features(audio_path: str) -> AudioFeatures:
    # Pydantic validates and serializes automatically
    return AudioFeatures(duration=180.0, tempo=120.0, key="C")
```

### 5.3. Output Multiple Values

Tasks can return any JSON-serializable type. To publish several named outputs,
return a dict and declare them with `@pipeline_task_multi_output`:

```python
@broker.task
@pipeline_task_multi_output(outputs={"head": str, "tail": str})
def split(data: str) -> dict[str, str]:
    return {"head": data[:10], "tail": data[10:]}
# Produces two outputs: "head" and "tail"
```

---

## 6. Retry Configuration

### 6.1. Decorator-Level Retry

```python
@broker.task
@pipeline_task(
    output="payload",
    retries=3,          # extra attempts after the first one
    retry_delay=5.0,    # first delay, seconds
    retry_backoff=2.0,  # exponential multiplier
)
async def flaky_task():
    # Retried up to 3 times, delays about 5s, 10s, 20s (±10% jitter)
    possibly_fails()
```

### 6.2. Pipeline-Level Retry

There is no pipeline-wide retry policy: declare `retries` on each task with
`@pipeline_task(retries=..., retry_delay=..., retry_backoff=...)` (see the
[Retry Guide]({{ '/en/guides/retry/' | relative_url }})).

### 6.3. Conditional Retry

Only retry on specific exceptions：

```python
from taskiq.exceptions import RetryException

@broker.task
async def task_with_conditional_retry():
    try:
        call_external_api()
    except NetworkError:
        raise RetryException("Network error, retry allowed")
    except ValidationError:
        raise  # No retry, fail immediately
```

Detailed retry strategies covered in [Retry Guide]({{ '/en/guides/retry/' | relative_url }}).

---

## 7. Task Discovery & Registry

### 7.1. Automatic Discovery

`DataflowPipeline.from_tasks()` automatically detects dependencies via type hints and `@pipeline_task` decorators.

### 7.2. Manual Registration

For dynamic pipelines, use `DataflowRegistry`:

```python
from taskiq_flow import DataflowRegistry, get_pipeline_metadata

registry = DataflowRegistry()

# Register with explicit I/O mapping
registry.register_task(
    task=process_data,
    output="processed",
    inputs=["raw"]  # depends on task that outputs "raw"
)

# Discover from module
import my_tasks
for task in my_tasks.ALL_TASKS:
    meta = get_pipeline_metadata(task)
    registry.register_task(task, output=meta["output"], inputs=meta["inputs"])
```

See `examples/registry_discovery_example.py`.

---

## 8. Writing Testable Tasks

Tasks should be pure functions for easy testing:

```python
@broker.task
def process(data: dict) -> dict:
    # Pure function: output depends only on input
    return {"result": data["value"] * 2}

# Unit test
def test_process():
    assert process({"value": 5}) == {"result": 10}
```

**Testing with broker**:

```python
import pytest
from taskiq import InMemoryBroker

@pytest.fixture
def test_broker():
    return InMemoryBroker(await_inplace=True)

async def test_task_execution(test_broker):
    @test_broker.task
    async def my_task(x: int) -> int:
        return x + 1

    result = await my_task.kiq(5)
    value = await result.wait_result()
    assert value.return_value == 6
```

---

## 9. Common Patterns

### 9.1. Idempotency

Design tasks to be safely re-runnable:

```python
@broker.task
@pipeline_task(output="user_processed")
def process_user(user_id: str) -> dict:
    # Check if already processed
    if cache.get(f"processed:{user_id}"):
        return {"status": "already_done"}
    # Perform processing
    result = heavy_compute(user_id)
    cache.set(f"processed:{user_id}", result, ttl=3600)
    return result
```

### 9.2. Composability

Break complex logic into small, reusable tasks:

```python
@broker.task
def validate(data): ...

@broker.task
def transform(data): ...

@broker.task
def enrich(data): ...

# Compose in multiple pipelines
pipeline1 = Pipeline(broker).call_next(validate).call_next(transform)
pipeline2 = Pipeline(broker).call_next(validate).call_next(enrich)
```

### 9.3. Progress Reporting

For long-running tasks, report progress via callbacks or logging：

```python
@broker.task
async def long_task(items: list, progress_callback=None):
    for i, item in enumerate(items):
        result = process(item)
        if progress_callback:
            await progress_callback(i / len(items))
    return "done"
```

---

## 10. Anti-Patterns to Avoid

| Anti-pattern | Why it's bad | Better approach |
|--------------|--------------|-----------------|
| Side effects in tasks | Makes testing/hard to reason about | Keep tasks pure; use `.call_after()` for side effects |
| Large return values | High memory, slow serialization | Store large results externally (DB, S3); return reference |
| Shared mutable state | Race conditions in parallel | Each task independent; pass data via return values |
| Blocking I/O without async | Blocks event loop | Use async libraries (aiohttp, asyncpg, etc.) |
| Tasks doing too much | Hard to reuse, test, debug | Break into smaller, focused tasks |

---

## 11. Summary

Taskiq-Flow tasks are:

- **Flexible** — Regular Python functions with `@broker.task`
- **Observable** — Metadata, labels, and tracking
- **Resilient** — Retry policies, timeouts, error handling
- **Composable** — Small functions combine into complex workflows
- **Resource-aware** — CPU/RAM profiles for optimized scheduling

---

## Next Steps

- **[Pipeline Types]({{ '/en/guides/pipelines/' | relative_url }})** — Building workflows with tasks
- **[Execution Guide]({{ '/en/guides/execution/' | relative_url }})** — Running pipelines and handling results
- **[Retry Guide]({{ '/en/guides/retry/' | relative_url }})** — Robust error recovery strategies

---

*Tasks are your workflow atoms. Learn to compose them in [Pipelines]({{ '/en/guides/pipelines/' | relative_url }}).*
