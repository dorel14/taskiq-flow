---
title: Pipeline Scheduling Guide
nav_order: 25
---
# Pipeline Scheduling Guide

**Cron-based, interval, and one-off pipeline scheduling**

> **Version**: {{ site.version }} | **Related**: [Execution Guide]({{ '/en/guides/execution/' | relative_url }}), [Tracking Guide]({{ '/en/guides/tracking/' | relative_url }})

---

## Overview

Taskiq-Flow offers two schedulers:

| Scheduler | Engine | Runs where | Use it when |
|-----------|--------|------------|-------------|
| `PipelineScheduler` | APScheduler, inside your process | The process that calls `start()` | You want cron/interval/one-off jobs managed from Python |
| `LabelBasedScheduler` | taskiq's own scheduler (`LabelScheduleSource`) | The `taskiq scheduler` process | You already run `taskiq scheduler` |

Both only **enqueue** the pipeline (`pipeline.kiq()`): the steps run on your workers.

---

## 1. Quick Start

> **Prerequisite**: Install the `scheduler` extra:
> `pip install "taskiq-flow[scheduler]"`
> Without it, `PipelineScheduler` raises `ImportError` at construction time.

```python
from taskiq_flow import Pipeline, PipelineScheduler

pipeline = Pipeline(broker, my_task).call_next(another_task)
pipeline.pipeline_id = "my-pipeline"  # stable id, see section 4

scheduler = PipelineScheduler(broker)  # requires taskiq-flow[scheduler]

job_id = await scheduler.schedule(
    pipeline,
    cron="* * * * *",       # every minute
    args=("some", "data"),  # passed to pipeline.kiq()
)

await scheduler.start()     # runs in the background of this event loop
# ... keep the application running ...
await scheduler.shutdown()
```

---

## 2. PipelineScheduler

### 2.1. Initialization

```python
PipelineScheduler(broker, scheduler=None, job_store_url=None)
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `broker` | required | Broker used to enqueue the pipeline |
| `scheduler` | new `AsyncIOScheduler()` | Bring your own APScheduler instance |
| `job_store_url` | `"sqlite:///./scheduler_jobs.db"` | Where jobs are persisted |

**Job stores** (selected from the URL scheme):

| URL | Store | Needs |
|-----|-------|-------|
| `sqlite:///path.db` (default) | APScheduler `SQLAlchemyJobStore` | `sqlalchemy` |
| `postgresql://…`, `mysql://…` | APScheduler `SQLAlchemyJobStore` | `sqlalchemy` + a sync DB driver |
| `redis://`, `rediss://`, `unix://` | APScheduler `RedisJobStore` | `redis` |

If the backend package is missing, the scheduler falls back to an in-memory
store and logs a warning: jobs are then lost on restart. Any other scheme
raises `ValueError`.

> Persistent stores pickle jobs: only use a database or Redis instance that
> untrusted clients cannot write to.

### 2.2. Starting & Stopping

```python
await scheduler.start()
await scheduler.shutdown(wait=True)  # wait for running jobs
```

Call `start()` from a running event loop (for example a FastAPI lifespan or
your worker start-up hook).

---

## 3. Scheduling Methods

Every method returns the APScheduler job id.

### 3.1. Cron

```python
await scheduler.schedule(
    pipeline,
    cron="0 9 * * 1-5",      # 09:00 Monday to Friday
    args=(), kwargs=None,
    timezone="Europe/Paris",  # default "UTC"
    misfire_grace_time=300,   # seconds a late run is still allowed
    jitter=30,                # random delay up to 30 s
)
```

The expression has the five classic fields: `minute hour day month day_of_week`.

| Expression | Meaning |
|------------|---------|
| `* * * * *` | Every minute |
| `*/15 * * * *` | Every 15 minutes |
| `0 2 * * *` | Every day at 02:00 |
| `0 0 1 * *` | First day of each month |

### 3.2. Interval

```python
await scheduler.schedule_interval(pipeline, hours=0, minutes=5, seconds=0, jitter=None)
```

### 3.3. One-Off (Run At)

```python
from datetime import datetime, timedelta, timezone

await scheduler.schedule_at(pipeline, run_at=datetime.now(timezone.utc) + timedelta(minutes=10))
```

`schedule_at` and `schedule_interval` accept the same `args`, `kwargs`,
`timezone` and `misfire_grace_time` parameters as `schedule`.

### 3.4. Trigger Helpers

`taskiq_flow.scheduling` also exports APScheduler trigger factories, handy
if you drive APScheduler yourself (`scheduler.scheduler`):

```python
from taskiq_flow.scheduling import create_cron_trigger, every_day, in_minutes

trigger = create_cron_trigger("0 9 * * *", timezone="UTC")
daily = every_day(hour=2)
soon = in_minutes(5)
```

---

## 4. Pipelines Are Stored by Id

Job stores keep the pipeline **id**, not the pipeline object (a pipeline holds
its broker, which cannot be persisted). When a job fires, the pipeline is
looked up in the `Pipeline` registry of the running process.

- With the in-memory store nothing else is needed.
- With a persistent store, give the pipeline a **stable** `pipeline_id` and
  create it again at start-up, before `scheduler.start()`. A job whose
  pipeline is not registered logs an error and raises `LookupError`.

```python
def build_pipelines() -> None:
    etl = Pipeline(broker, extract).call_next(load)
    etl.pipeline_id = "daily-etl"
    Pipeline.register_pipeline(etl)  # also done by schedule()
```

> When tracking is enabled, `kiq()` gives each run a new `pipeline_id` for the
> tracking record. The scheduler keeps using the id captured at scheduling time.

---

## 5. Job Management

```python
jobs = scheduler.list_jobs()          # APScheduler Job objects (not awaitable)
for job in jobs:
    print(job.id, job.trigger, job.next_run_time)

await scheduler.pause_job(job_id)     # True if found
await scheduler.resume_job(job_id)
await scheduler.remove_job(job_id)
```

For anything else (inspect, reschedule, modify), use the underlying
APScheduler instance, `scheduler.scheduler`:

```python
from taskiq_flow.scheduling import create_cron_trigger

job = scheduler.scheduler.get_job(job_id)
scheduler.scheduler.reschedule_job(job_id, trigger=create_cron_trigger("0 */2 * * *"))
```

---

## 6. Tracking Scheduled Executions

A scheduled run is a normal `pipeline.kiq()`, so tracking works as usual:

```python
tracking = PipelineTrackingManager().with_auto_storage(broker)
pipeline.with_tracking(tracking)

await scheduler.schedule(pipeline, cron="*/5 * * * *")

recent = await tracking.list_recent(limit=20)
for run in recent:
    print(run.pipeline_id, run.status, run.started_at)
```

See the [Tracking API]({{ '/en/api/tracking/' | relative_url }}).

---

## 7. Missed Executions

- **`misfire_grace_time`** (per job, default 300 s): a run that is late by
  more than this is skipped.
- APScheduler's defaults apply otherwise: `coalesce=True` (several missed
  runs collapse into one) and `max_instances=1`. To change them, pass your own scheduler:

```python
from apscheduler.schedulers.asyncio import AsyncIOScheduler

scheduler = PipelineScheduler(
    broker,
    scheduler=AsyncIOScheduler(job_defaults={"coalesce": False, "max_instances": 2}),
)
```

---

## 8. Timezones

Each scheduling method takes `timezone=` (an IANA name, default `"UTC"`).
`CronTrigger(hour=9)` in your own code uses the scheduler timezone.

---

## 9. Error Handling

The scheduler only enqueues the pipeline; task failures happen on workers.

- **Enqueue errors** (broker down, unknown pipeline id) are logged by
  `taskiq_flow.scheduling.scheduler` and re-raised to APScheduler, which logs
  them and keeps the schedule.
- **Task failures and retries** are handled by the pipeline: declare retries
  on tasks with `@pipeline_task(retries=...)` (see [Retry Guide]({{ '/en/guides/retry/' | relative_url }})).
- **Dead letter queues** depend on your broker (for example `taskiq-aio-pika`
  or `taskiq-redis`, installed with `taskiq-flow[brokers]`).

To be notified of failed jobs, use an APScheduler listener:

```python
from apscheduler.events import EVENT_JOB_ERROR

def on_job_error(event):
    logger.error("Job %s failed: %s", event.job_id, event.exception)

scheduler.scheduler.add_listener(on_job_error, EVENT_JOB_ERROR)
```

---

## 10. Monitoring

```python
def scheduler_health() -> dict:
    jobs = scheduler.list_jobs()
    next_runs = [j.next_run_time for j in jobs if j.next_run_time]
    return {
        "running": scheduler.scheduler.running,
        "scheduled_jobs": len(jobs),
        "next_run": min(next_runs) if next_runs else None,
    }
```

Logs go to the `taskiq_flow.scheduling.scheduler` logger ("Executing scheduled
pipeline", "Scheduled pipeline enqueued").

---

## 11. Production Considerations

- **Run a single scheduler process.** APScheduler 3 does not coordinate several
  schedulers sharing one job store: each would fire the same jobs. Start
  `PipelineScheduler` in one dedicated process (not in every worker).
- **Persist jobs** with SQLite (single host), PostgreSQL/MySQL or Redis, and
  re-create pipelines with stable ids at start-up (section 4).
- **Long-running pipelines** are not a scheduler concern: the scheduler only
  enqueues. Bound task duration with taskiq's `timeout` label.

### 11.1. Job Persistence Manager (optional)

`JobPersistenceManager` is a separate, async SQLAlchemy store for your own job
metadata and execution history. `PipelineScheduler` does not use it.

```python
from datetime import datetime, timezone
from taskiq_flow.scheduling import JobPersistenceManager, PipelineExecution, SchedulerJob

storage = JobPersistenceManager(db_url="sqlite+aiosqlite:///jobs.db")

await storage.save_job(SchedulerJob(id="job_001", pipeline_id="daily-etl", label="Daily ETL", cron="0 2 * * *"))
jobs = await storage.load_jobs()

await storage.save_execution_history(
    "job_001",
    PipelineExecution(job_id="job_001", pipeline_id="daily-etl", status="success",
                      completed_at=datetime.now(timezone.utc), duration_seconds=45.2),
)
history = await storage.get_execution_history("job_001", limit=10)
```

---

## 12. LabelBasedScheduler (taskiq scheduler)

`LabelBasedScheduler` writes the schedule into task labels that taskiq's
`LabelScheduleSource` reads; the `taskiq scheduler` process then sends the run.

```python
from taskiq.scheduler.scheduler import TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource
from taskiq_flow.scheduling import LabelBasedScheduler

label_scheduler = LabelBasedScheduler(broker)
await label_scheduler.schedule_with_label(pipeline, label="daily-report", cron="0 9 * * *")
# or interval_seconds=3600 instead of cron

taskiq_scheduler = TaskiqScheduler(broker, sources=[LabelScheduleSource(broker)])
```

- Register the schedules in **every** process that imports the broker (the
  scheduler process and the workers), at import time, with the same
  `pipeline_id` values: the scheduled task is named after the pipeline id.
- `list_schedules()`, `get_schedule(label)`, `enable_schedule(label)`,
  `disable_schedule(label)` and `remove_schedule(label)` manage the schedules
  of this process; `taskiq scheduler` picks changes up at start-up.

`DataflowPipeline.schedule_with_cron(scheduler, label, cron, **inputs)` and
`schedule_with_interval(...)` are shortcuts to the same scheduler.

---

## 13. Common Patterns

### 13.1. Daily ETL

```python
etl = Pipeline(broker, extract).call_next(transform).call_next(load)
etl.pipeline_id = "daily-etl"
await scheduler.schedule(etl, cron="0 2 * * *", timezone="Europe/Paris")
```

### 13.2. Periodic Health Check

```python
await scheduler.schedule_interval(health_pipeline, minutes=5)
```

### 13.3. Dynamic Scheduling

```python
job_id = await scheduler.schedule(pipeline, cron="*/10 * * * *")
...
await scheduler.remove_job(job_id)
```

### 13.4. Chained Pipelines

Schedule the first pipeline and let it trigger the next one from its last
task (`await next_pipeline.kiq(result)`), rather than guessing a second cron time.

---

## 14. Troubleshooting

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| Jobs never run | `start()` not called, or the loop stopped | Call `await scheduler.start()` in a long-lived process |
| `LookupError: Pipeline '…' is not registered` | Persistent store, pipeline not re-created after restart | Re-create it with the same `pipeline_id` before `start()` |
| Jobs run twice | Several scheduler processes on one job store | Run a single scheduler |
| Jobs lost on restart | Fallback to memory store (missing `sqlalchemy`/`redis`) | Install the package; check the start-up warning |
| Wrong hour | Default timezone is UTC | Pass `timezone=` |

---

## 15. Summary

| Need | API |
|------|-----|
| Cron | `await scheduler.schedule(pipeline, cron="* * * * *")` |
| Interval | `await scheduler.schedule_interval(pipeline, minutes=5)` |
| One-off | `await scheduler.schedule_at(pipeline, run_at=dt)` |
| Manage | `list_jobs()`, `pause_job()`, `resume_job()`, `remove_job()` |
| Persistence | `job_store_url=` SQLite / PostgreSQL / MySQL / Redis |
| taskiq scheduler | `LabelBasedScheduler.schedule_with_label()` |

---

## Next Steps

- **[Retry Guide]({{ '/en/guides/retry/' | relative_url }})** — Error recovery and retry policies
- **[Performance Guide]({{ '/en/guides/performance/' | relative_url }})** — Optimize scheduled pipeline performance
- **[Tracking Guide]({{ '/en/guides/tracking/' | relative_url }})** — Monitor scheduled job history
