"""PipelineScheduler with the real APScheduler and a persistent SQLite job store."""

from pathlib import Path
from typing import Any

import pytest
from taskiq import InMemoryBroker

pytest.importorskip("apscheduler")
pytest.importorskip("sqlalchemy")

from taskiq_flow import Pipeline
from taskiq_flow.scheduling.scheduler import (
    PipelineScheduler,
    _run_pipeline,
)

broker = InMemoryBroker()


@broker.task
async def add_one(value: int = 0) -> int:
    return value + 1


@pytest.mark.anyio
async def test_cron_schedule_on_sqlite_store(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'jobs.db'}"
    scheduler = PipelineScheduler(broker, job_store_url=url)
    await scheduler.start()
    try:
        pipeline: Pipeline[Any, Any] = Pipeline(broker, add_one)
        pipeline.pipeline_id = "every-five-minutes"
        job_id = await scheduler.schedule(pipeline, cron="*/5 * * * *")
        (job,) = scheduler.list_jobs()
        assert job.id == job_id
        assert str(job.trigger.fields[6]) == "*/5"  # minute field, not year
        assert job.args[0] == "every-five-minutes"
    finally:
        await scheduler.shutdown(wait=False)


@pytest.mark.anyio
async def test_run_pipeline_by_id() -> None:
    pipeline: Pipeline[Any, Any] = Pipeline(broker, add_one)
    pipeline_id = Pipeline.register_pipeline(pipeline)
    task = await _run_pipeline(pipeline_id, (1,), {})
    assert (await task.wait_result()).return_value == 2
    with pytest.raises(LookupError):
        await _run_pipeline("never-registered", (), {})
