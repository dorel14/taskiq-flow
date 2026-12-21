"""LabelBasedScheduler schedules are read and run by taskiq's LabelScheduleSource."""

from typing import Any

import pytest
from taskiq import InMemoryBroker, ScheduledTask
from taskiq.schedule_sources import LabelScheduleSource

from taskiq_flow import Pipeline
from taskiq_flow.scheduling.scheduler import LabelBasedScheduler

broker = InMemoryBroker()


@broker.task
async def double(value: int) -> int:
    return value * 2


async def _schedules() -> list[ScheduledTask]:
    source = LabelScheduleSource(broker)
    await source.startup()
    return await source.get_schedules()


@pytest.mark.anyio
async def test_label_schedule_runs_the_pipeline() -> None:
    scheduler = LabelBasedScheduler(broker)
    first: Pipeline[Any, Any] = Pipeline(broker, double)
    second: Pipeline[Any, Any] = Pipeline(broker, double)
    await scheduler.schedule_with_label(first, label="a", cron="* * * * *", args=(2,))
    await scheduler.schedule_with_label(second, label="b", cron="0 * * * *", args=(5,))

    by_id = {s.schedule_id: s for s in await _schedules()}
    assert set(by_id) >= {"a", "b"}
    assert by_id["a"].task_name != by_id["b"].task_name  # one task per pipeline

    scheduled = by_id["a"]
    task = broker.find_task(scheduled.task_name)
    assert task is not None
    started = await task.kiq(*scheduled.args, **scheduled.kwargs)
    pipeline_task = (await started.wait_result()).return_value
    assert (await pipeline_task.wait_result()).return_value == 4


@pytest.mark.anyio
async def test_disable_and_remove_update_labels() -> None:
    scheduler = LabelBasedScheduler(broker)
    await scheduler.schedule_with_label(
        Pipeline(broker, double),
        label="c",
        cron="* * * * *",
        args=(1,),
    )
    assert "c" in {s.schedule_id for s in await _schedules()}
    scheduler.disable_schedule("c")
    assert "c" not in {s.schedule_id for s in await _schedules()}
    scheduler.enable_schedule("c")
    assert "c" in {s.schedule_id for s in await _schedules()}
    scheduler.remove_schedule("c")
    assert "c" not in {s.schedule_id for s in await _schedules()}
