"""Tests for the opt-in event-driven ("eager") scheduling of ExecutionEngine."""

import asyncio
from typing import Any

import pytest
from taskiq import InMemoryBroker

from taskiq_flow import AbortPipeline, DataflowRegistry, pipeline_task
from taskiq_flow.dataflow.dag import DAG, DAGNode
from taskiq_flow.execution_engine import ExecutionEngine, TaskState


def _dag(broker: InMemoryBroker, spec: dict[str, list[str]]) -> DAG:
    """Build a DAG from {task_name: [input names]}; each task outputs `<name>_out`."""
    registry = DataflowRegistry()
    for name, inputs in spec.items():

        async def _task(**kwargs: Any) -> Any:
            return kwargs

        _task.__name__ = name
        decorated = broker.task(task_name=name)(_task)
        task = pipeline_task(output=f"{name}_out")(decorated)
        registry.register_task(task, output=f"{name}_out", inputs=inputs)
    return registry.build_dag()


# a is slow; c only depends on the fast b.
SPEC = {"a": ["x"], "b": ["x"], "c": ["b_out"]}
DURATIONS = {"a": 0.5, "b": 0.01, "c": 0.01}


def _timed_step(log: dict[str, float]) -> Any:
    loop_start = asyncio.get_running_loop().time

    async def step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
        log[f"{task.task_name}_start"] = loop_start()
        await asyncio.sleep(DURATIONS[task.task_name])
        log[f"{task.task_name}_end"] = loop_start()
        return task.task_name

    return step


class TestEagerScheduling:
    """``scheduling="eager"`` starts tasks as soon as their dependencies finish."""

    @pytest.mark.asyncio
    async def test_eager_starts_dependents_before_slow_sibling_finishes(self) -> None:
        """Task c starts right after b, without waiting for the slow a."""
        broker = InMemoryBroker()
        engine = ExecutionEngine(broker, _dag(broker, SPEC), scheduling="eager")
        log: dict[str, float] = {}
        engine._execute_task_step = _timed_step(log)  # type: ignore[method-assign]

        outputs = await engine.execute({"x": 1})

        assert log["c_start"] < log["a_end"]
        assert {"a_out", "b_out", "c_out"} <= set(outputs)

    @pytest.mark.asyncio
    async def test_waves_remain_the_default(self) -> None:
        """Default mode still waits for the whole wave (unchanged behaviour)."""
        broker = InMemoryBroker()
        engine = ExecutionEngine(broker, _dag(broker, SPEC))
        log: dict[str, float] = {}
        engine._execute_task_step = _timed_step(log)  # type: ignore[method-assign]

        await engine.execute({"x": 1})

        assert engine.scheduling == "waves"
        assert log["c_start"] >= log["a_end"]

    @pytest.mark.asyncio
    async def test_same_outputs_as_waves(self) -> None:
        """Both modes produce the same outputs on a multi-level DAG."""
        spec = {"a": ["x"], "b": ["a_out"], "c": ["a_out"], "d": ["b_out", "c_out"]}
        results = []
        for mode in ("waves", "eager"):
            broker = InMemoryBroker()
            engine = ExecutionEngine(broker, _dag(broker, spec), scheduling=mode)

            async def step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
                return sorted(inputs)

            engine._execute_task_step = step  # type: ignore[method-assign,assignment]
            results.append(await engine.execute({"x": 1}))

        assert results[0] == results[1]

    @pytest.mark.asyncio
    async def test_max_parallel_enforced_in_eager_mode(self) -> None:
        """max_parallel bounds in-flight tasks in eager mode too."""
        broker = InMemoryBroker()
        spec = {f"t{i}": ["x"] for i in range(6)}
        engine = ExecutionEngine(
            broker,
            _dag(broker, spec),
            scheduling="eager",
            max_parallel=2,
        )
        in_flight = 0
        peak = 0

        async def step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            return 1

        engine._execute_task_step = step  # type: ignore[method-assign,assignment]
        await engine.execute({"x": 1})

        assert peak == 2
        assert len(engine.completed_tasks) == 6

    @pytest.mark.asyncio
    async def test_abort_cancels_in_flight_tasks(self) -> None:
        """AbortPipeline propagates and remaining in-flight tasks are cancelled."""
        broker = InMemoryBroker()
        engine = ExecutionEngine(broker, _dag(broker, SPEC), scheduling="eager")
        cancelled: list[str] = []

        async def step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            if task.task_name == "b":
                raise AbortPipeline(reason="stop")
            try:
                await asyncio.sleep(1)
            except asyncio.CancelledError:
                cancelled.append(task.task_name)
                raise
            return 1

        engine._execute_task_step = step  # type: ignore[method-assign,assignment]

        with pytest.raises(AbortPipeline):
            await engine.execute({"x": 1})
        assert cancelled == ["a"]
        assert not engine.running_tasks
        assert all(
            state.state is not TaskState.RUNNING
            for state in engine.task_states.values()
        )

    @pytest.mark.asyncio
    async def test_fail_fast_starts_no_new_task(self) -> None:
        """After a fail_fast failure, dependents never start; siblings finish."""
        broker = InMemoryBroker()
        engine = ExecutionEngine(broker, _dag(broker, SPEC), scheduling="eager")
        started: list[str] = []

        async def step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            started.append(task.task_name)
            if task.task_name == "b":
                raise RuntimeError("boom")
            await asyncio.sleep(0.05)
            return 1

        engine._execute_task_step = step  # type: ignore[method-assign,assignment]

        with pytest.raises(Exception, match=r"boom|failed"):
            await engine.execute({"x": 1})
        assert "c" not in started
        assert "a" in started

    def test_unknown_scheduling_rejected(self) -> None:
        """An unknown scheduling mode is a configuration error."""
        broker = InMemoryBroker()
        with pytest.raises(ValueError, match="scheduling"):
            ExecutionEngine(broker, _dag(broker, SPEC), scheduling="fast")


@pytest.mark.asyncio
async def test_dataflow_pipeline_forwards_max_parallel_and_scheduling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """with_options(max_parallel=..., scheduling=...) reaches the engine."""
    import taskiq_flow.pipeline as pipeline_module  # noqa: PLC0415
    from taskiq_flow import DataflowPipeline  # noqa: PLC0415

    captured: dict[str, Any] = {}

    class FakeEngine:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

        async def execute(self, **kwargs: Any) -> dict[str, Any]:
            return {}

    monkeypatch.setattr(pipeline_module, "ExecutionEngine", FakeEngine)

    broker = InMemoryBroker()

    @pipeline_task(output="out")
    @broker.task
    async def only(x: int) -> int:
        return x

    pipeline = DataflowPipeline(broker)
    pipeline.with_options(
        max_parallel=3,
        scheduling="eager",
        skip_failed=True,
        retries=2,
        timeout=30,
    )
    pipeline.add_dataflow_task(only)
    await pipeline.kiq_dataflow(x=1)

    assert captured["max_parallel"] == 3
    assert captured["scheduling"] == "eager"
    assert captured["skip_failed"] is True
    assert captured["default_retries"] == 2
    assert captured["default_timeout"] == 30
