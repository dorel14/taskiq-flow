"""Regression tests for ExecutionEngine scheduling and abort semantics."""

import asyncio
from typing import Any

import pytest
from taskiq import InMemoryBroker

from taskiq_flow import AbortPipeline, DataflowRegistry, pipeline_task
from taskiq_flow.dataflow.dag import DAG, DAGNode
from taskiq_flow.execution_engine import ExecutionEngine


def _independent_dag(broker: InMemoryBroker, count: int) -> DAG:
    """Build a DAG of ``count`` tasks without dependencies between them."""
    registry = DataflowRegistry()
    for i in range(count):

        async def _task(x: int) -> int:
            return x

        _task.__name__ = f"task_{i}"
        decorated = broker.task(task_name=f"task_{i}")(_task)
        task = pipeline_task(output=f"out_{i}")(decorated)
        registry.register_task(task, output=f"out_{i}", inputs=["x"])
    return registry.build_dag()


class TestMaxParallel:
    """B2: ``max_parallel`` must bound the number of concurrently running tasks."""

    @pytest.mark.asyncio
    async def test_max_parallel_is_enforced(self) -> None:
        """Never more than ``max_parallel`` steps in flight at once."""
        broker = InMemoryBroker()
        dag = _independent_dag(broker, 5)
        engine = ExecutionEngine(broker, dag, max_parallel=2)

        in_flight = 0
        peak = 0

        async def fake_step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            return task.task_name

        engine._execute_task_step = fake_step  # type: ignore[method-assign,assignment]

        outputs = await engine.execute({"x": 1})

        assert peak <= 2
        assert len(engine.completed_tasks) == 5
        assert {f"out_{i}" for i in range(5)} <= set(outputs)

    @pytest.mark.asyncio
    async def test_unlimited_parallel_runs_all_ready_tasks_together(self) -> None:
        """Without ``max_parallel``, all ready tasks start together (unchanged)."""
        broker = InMemoryBroker()
        dag = _independent_dag(broker, 4)
        engine = ExecutionEngine(broker, dag)

        in_flight = 0
        peak = 0

        async def fake_step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            return 1

        engine._execute_task_step = fake_step  # type: ignore[method-assign,assignment]

        await engine.execute({"x": 1})

        assert peak == 4


class TestAbortPipeline:
    """B4: ``AbortPipeline`` raised by a task must abort, not count as a failure."""

    @pytest.mark.asyncio
    async def test_abort_pipeline_propagates(self) -> None:
        """AbortPipeline from a step reaches the caller of ``execute``."""
        broker = InMemoryBroker()
        dag = _independent_dag(broker, 2)
        engine = ExecutionEngine(broker, dag, fail_fast=False, continue_on_error=True)

        async def fake_step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            if task.task_name == "task_0":
                raise AbortPipeline(reason="stop")
            return 1

        engine._execute_task_step = fake_step  # type: ignore[method-assign,assignment]

        with pytest.raises(AbortPipeline):
            await engine.execute({"x": 1})

        # The sibling task's result is still recorded before aborting.
        assert len(engine.completed_tasks) == 1
        assert not engine.running_tasks
        # The aborting task is not left RUNNING.
        assert all(
            state.state.value != "running" for state in engine.task_states.values()
        )
