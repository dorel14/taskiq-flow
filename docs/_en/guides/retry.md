---
title: Retry & Error Handling Guide
nav_order: 26
---
# Retry & Error Handling Guide

**Per-task retries with exponential backoff, and pipeline error modes**

> **Version**: {{ site.version }} | **Related**: [Execution Guide]({{ '/en/guides/execution/' | relative_url }}), [Scheduling Guide]({{ '/en/guides/scheduling/' | relative_url }})

---

## Overview

Taskiq-Flow retries failed tasks inside the execution engine used by
`DataflowPipeline`. Retries are declared **per task** with the
`@pipeline_task` decorator; the pipeline then decides what happens once a task
has exhausted its retries (stop, continue, or skip).

This guide covers:

- When a retry makes sense
- Task-level retry parameters and the resulting delays
- Pipeline error modes (`fail_fast`, `continue_on_error`, `skip_failed`)
- Broker-level retries provided by taskiq itself
- Best practices and common pitfalls

> **Scope**: retries described here apply to `DataflowPipeline` execution.
> `PipelineRetryMiddleware` is **experimental** and not wired into execution
> (it emits an `ExperimentalFeatureWarning`); do not rely on it.

---

## 1. When to Retry

**Good candidates for retry**:

- Network timeouts (external API unavailable)
- Database connection errors (transient)
- Rate limit hits
- Temporary resource exhaustion

**Do NOT retry**:

- Validation errors (bad input won't fix itself)
- Programming errors (bug in code)
- Missing data (won't reappear)
- Permanent failures (404 Not Found, 401 Unauthorized)

---

## 2. Task-Level Retries

Declare retries on the task with `@pipeline_task`:

```python
from taskiq_flow import pipeline_task


@broker.task
@pipeline_task(
    output="payload",
    retries=3,           # Extra attempts after the first one (default: 0)
    retry_delay=5.0,     # Delay before the first retry, in seconds (default: 1.0)
    retry_backoff=2.0,   # Delay multiplier per attempt (default: 2.0)
    retry_jitter=True,   # Randomize each delay by ±10% (default: True)
    max_retry_time=60,   # Retry budget in seconds; 0 disables it (default: 300)
)
async def fetch_payload(url: str) -> dict:
    return await call_external_api(url)
```

The delay before retry *n* (starting at 0) is:

```
delay = min(retry_delay * retry_backoff ** n, 60)   # then ±10% if retry_jitter
```

**Retry sequence** for the example above (without jitter):

| Attempt | Delay before it | Cumulative wait |
|---------|-----------------|-----------------|
| 1 (initial) | 0s | 0s |
| 2 (retry 1) | 5s | 5s |
| 3 (retry 2) | 10s | 15s |
| 4 (retry 3) | 20s | 35s |

Notes:

- A single wait never exceeds **60 seconds**, whatever the backoff.
- `max_retry_time` is a budget for the whole retry sequence: if the next wait
  would go past it, the engine gives up and the task fails.
- Every attempt is logged, so retries are visible in the application logs.

---

## 3. What Happens After the Last Retry

Once a task has used all its retries, the pipeline error mode decides what
happens next. Set it with `with_options()`:

```python
from taskiq_flow import DataflowPipeline

pipeline = DataflowPipeline.from_tasks(broker, [fetch_payload, transform, store])

# Default: stop at the first task that fails for good
pipeline.with_options(fail_fast=True)

# Keep running the tasks that do not depend on the failed one
pipeline.with_options(fail_fast=False, continue_on_error=True)

# Mark failed tasks as skipped and finish without raising
pipeline.with_options(fail_fast=False, skip_failed=True)
```

| Mode | Behaviour after a definitive failure |
|------|--------------------------------------|
| `fail_fast` (default) | The pipeline stops and the error is raised |
| `continue_on_error` | Independent tasks keep running; dependants of the failed task do not run |
| `skip_failed` | Failed tasks are marked as skipped; the pipeline does not raise |

`fail_fast` takes precedence, so pass `fail_fast=False` to select another mode.

### Stopping a pipeline on purpose

Raise `AbortPipeline` from a task to stop the whole pipeline immediately,
without retries. Results of tasks already finished in the same wave are kept:

```python
from taskiq_flow import AbortPipeline  # keyword arguments only


@broker.task
@pipeline_task(output="checked")
async def check(data: dict) -> dict:
    if not data:
        raise AbortPipeline(reason="empty input")
    return data
```

---

## 4. Broker-Level Retries (taskiq)

Retries at the broker level, for tasks sent outside a pipeline, are a taskiq
feature, not a Taskiq-Flow one. See the taskiq documentation for its retry
middleware and task labels. Avoid combining them with `@pipeline_task(retries=...)`
on the same task: the two retry loops would multiply each other.

---

## 5. Best Practices

- **Bound retries**: a few attempts (2–5) cover most transient failures.
- **Keep backoff on**: `retry_backoff=2.0` spreads attempts out; a constant
  delay (`retry_backoff=1.0`) can overload a struggling service.
- **Keep jitter on**: it prevents synchronized retry storms when many tasks fail
  at once. Disable it (`retry_jitter=False`) only when you need exact timings.
- **Set a budget**: use `max_retry_time` so a task never retries for longer than
  its caller is willing to wait.
- **Make retried tasks idempotent**: a retry re-runs the whole task with the same
  inputs.
- **Separate transient from permanent errors**: catch permanent errors inside
  the task and return or raise `AbortPipeline` instead of letting them be retried.

---

## 6. Common Pitfalls

| Pitfall | Consequence | Solution |
|---------|-------------|----------|
| Retrying validation errors | Wasted resources | Handle permanent errors in the task |
| No backoff (`retry_backoff=1.0`, short delay) | Service overwhelmed | Use exponential backoff |
| `max_retry_time` shorter than the delays | Retries stop early | Check the delay sequence against the budget |
| Retries on non-idempotent tasks | Duplicate side effects | Make tasks idempotent or limit retries |
| Broker retries plus `pipeline_task` retries | Multiplied attempts | Choose one retry layer per task |

---

## 7. Summary

| Setting | Where | Default |
|---------|-------|---------|
| Number of retries | `@pipeline_task(retries=N)` | `0` |
| First delay | `@pipeline_task(retry_delay=...)` | `1.0` s |
| Backoff multiplier | `@pipeline_task(retry_backoff=...)` | `2.0` |
| Jitter (±10%) | `@pipeline_task(retry_jitter=...)` | `True` |
| Retry budget | `@pipeline_task(max_retry_time=...)` | `300` s |
| Longest single wait | Engine | `60` s |
| Error mode | `pipeline.with_options(fail_fast=..., continue_on_error=..., skip_failed=...)` | `fail_fast` |

---

## Next Steps

- **[Performance Guide]({{ '/en/guides/performance/' | relative_url }})** — Optimize task execution and resource usage
- **[Scheduling Guide]({{ '/en/guides/scheduling/' | relative_url }})** — Run pipelines on a schedule
- **[Tracking Guide]({{ '/en/guides/tracking/' | relative_url }})** — Follow pipeline and step status
