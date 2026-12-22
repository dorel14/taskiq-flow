"""Regression tests for ExecutionEngine scheduling and abort semantics."""

import asyncio
from typing import Any

import pytest
from taskiq import InMemoryBroker

from taskiq_flow import AbortPipeline, DataflowRegistry, pipeline_task
from taskiq_flow.dataflow.dag import DAG, DAGNode
from taskiq_flow.execution_engine import ExecutionEngine, compute_retry_delay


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


def _single_task_dag(broker: InMemoryBroker, **retry_options: Any) -> DAG:
    """Build a one-task DAG whose task carries the given retry options."""
    registry = DataflowRegistry()

    async def flaky(x: int) -> int:
        return x

    decorated = broker.task(task_name="flaky")(flaky)
    task = pipeline_task(output="out", **retry_options)(decorated)
    registry.register_task(task, output="out", inputs=["x"])
    return registry.build_dag()


class _FakeTime:
    """Deterministic clock + sleep pair recording requested waits."""

    def __init__(self) -> None:
        self.now = 0.0
        self.waits: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += seconds


def _engine_with_fake_time(
    dag: DAG,
    broker: InMemoryBroker,
    fail_times: int,
) -> tuple[ExecutionEngine, _FakeTime, list[int]]:
    engine = ExecutionEngine(broker, dag)
    fake = _FakeTime()
    engine._clock = fake.clock  # type: ignore[method-assign]
    engine._sleep = fake.sleep  # type: ignore[method-assign,assignment]
    calls: list[int] = []

    async def fake_step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
        calls.append(1)
        if len(calls) <= fail_times:
            raise RuntimeError("transient")
        return "ok"

    engine._execute_task_step = fake_step  # type: ignore[method-assign,assignment]
    return engine, fake, calls


class TestRetryParameters:
    """P2: retry_delay / retry_backoff / retry_jitter / max_retry_time are honoured."""

    @pytest.mark.asyncio
    async def test_delay_and_backoff_are_used(self) -> None:
        """Waits follow retry_delay * retry_backoff ** attempt."""
        broker = InMemoryBroker()
        dag = _single_task_dag(
            broker,
            retries=3,
            retry_delay=0.5,
            retry_backoff=3.0,
            retry_jitter=False,
        )
        engine, fake, calls = _engine_with_fake_time(dag, broker, fail_times=3)

        outputs = await engine.execute({"x": 1})

        assert outputs["out"] == "ok"
        assert len(calls) == 4
        assert fake.waits == [0.5, 1.5, 4.5]

    @pytest.mark.asyncio
    async def test_defaults_keep_previous_schedule_with_jitter(self) -> None:
        """Defaults stay 1 s x2 capped at 60 s, with the documented +/-10 % jitter."""
        broker = InMemoryBroker()
        dag = _single_task_dag(broker, retries=3, max_retry_time=0)
        engine, fake, _ = _engine_with_fake_time(dag, broker, fail_times=3)

        await engine.execute({"x": 1})

        for wait, base in zip(fake.waits, [1.0, 2.0, 4.0], strict=True):
            assert base * 0.9 <= wait <= base * 1.1

    @pytest.mark.asyncio
    async def test_wait_is_capped_at_sixty_seconds(self) -> None:
        """A large delay never exceeds the 60 s cap (unchanged behaviour)."""
        broker = InMemoryBroker()
        dag = _single_task_dag(
            broker,
            retries=1,
            retry_delay=500.0,
            retry_jitter=False,
            max_retry_time=0,
        )
        engine, fake, _ = _engine_with_fake_time(dag, broker, fail_times=1)

        await engine.execute({"x": 1})

        assert fake.waits == [60.0]

    def test_jittered_wait_never_exceeds_cap(self) -> None:
        """Jitter is applied before the cap, so +10 % cannot push past 60 s."""
        metadata = {"retry_delay": 500.0, "retry_jitter": True}
        waits = [compute_retry_delay(metadata, 0) for _ in range(200)]
        assert max(waits) <= 60.0

    @pytest.mark.asyncio
    async def test_max_retry_time_stops_retrying(self) -> None:
        """No retry is scheduled once it would exceed max_retry_time."""
        broker = InMemoryBroker()
        dag = _single_task_dag(
            broker,
            retries=5,
            retry_delay=1.0,
            retry_backoff=2.0,
            retry_jitter=False,
            max_retry_time=4,
        )
        engine, fake, calls = _engine_with_fake_time(dag, broker, fail_times=10)

        with pytest.raises(Exception, match=r"transient|failed"):
            await engine.execute({"x": 1})

        # waits 1 + 2 = 3 s fit in the 4 s budget; the next 4 s wait does not.
        assert fake.waits == [1.0, 2.0]
        assert len(calls) == 3


def test_fail_fast_error_names_the_failed_task() -> None:
    """fail_fast must not relabel the failed task as skipped (empty error)."""
    broker = InMemoryBroker()
    dag = _single_task_dag(broker)
    engine, _, _ = _engine_with_fake_time(dag, broker, fail_times=1)

    with pytest.raises(Exception, match="flaky: transient"):
        asyncio.run(engine.execute({"x": 1}))
    (state,) = engine.task_states.values()
    assert state.state.value == "failed"


class TestPipelineDefaults:
    """with_options(retries=, timeout=) reach the engine as defaults."""

    @pytest.mark.asyncio
    async def test_default_retries_apply_to_tasks_without_their_own(self) -> None:
        """A task without its own retries uses the pipeline default."""
        broker = InMemoryBroker()
        dag = _single_task_dag(broker, retry_jitter=False)
        engine, _, calls = _engine_with_fake_time(dag, broker, fail_times=2)
        engine.default_retries = 2

        assert (await engine.execute({"x": 1}))["out"] == "ok"
        assert len(calls) == 3

    @pytest.mark.asyncio
    async def test_task_retries_win_over_default(self) -> None:
        """A task's own retries count is kept over the pipeline default."""
        broker = InMemoryBroker()
        dag = _single_task_dag(broker, retries=1, retry_jitter=False)
        engine, _, calls = _engine_with_fake_time(dag, broker, fail_times=5)
        engine.default_retries = 4

        with pytest.raises(Exception, match="flaky: transient"):
            await engine.execute({"x": 1})
        assert len(calls) == 2

    @pytest.mark.asyncio
    async def test_timeout_fails_a_slow_attempt(self) -> None:
        """An attempt longer than the timeout fails with TimeoutError."""
        broker = InMemoryBroker()
        dag = _single_task_dag(broker)
        engine = ExecutionEngine(broker, dag, default_timeout=0.05)

        async def slow_step(task: Any, inputs: dict[str, Any], node: DAGNode) -> Any:
            await asyncio.sleep(5)

        engine._execute_task_step = slow_step  # type: ignore[method-assign,assignment]

        with pytest.raises(Exception, match="failed"):
            await engine.execute({"x": 1})
        (state,) = engine.task_states.values()
        assert isinstance(state.error, TimeoutError)

    def test_invalid_defaults_are_rejected(self) -> None:
        """Negative retries and non-positive timeouts are refused."""
        broker = InMemoryBroker()
        dag = _single_task_dag(broker)
        with pytest.raises(ValueError, match="default_retries"):
            ExecutionEngine(broker, dag, default_retries=-1)
        with pytest.raises(ValueError, match="default_timeout"):
            ExecutionEngine(broker, dag, default_timeout=0)


class TestExperimentalWarnings:
    """P2: not-yet-wired features warn instead of silently doing nothing."""

    def test_resource_aware_warns(self) -> None:
        """resource_aware=True emits ExperimentalFeatureWarning."""
        from taskiq_flow.exceptions import ExperimentalFeatureWarning  # noqa: PLC0415

        broker = InMemoryBroker()
        dag = _independent_dag(broker, 1)
        with pytest.warns(ExperimentalFeatureWarning):
            ExecutionEngine(broker, dag, resource_aware=True)

    def test_retry_middleware_warns(self) -> None:
        """PipelineRetryMiddleware emits ExperimentalFeatureWarning."""
        from taskiq_flow.exceptions import ExperimentalFeatureWarning  # noqa: PLC0415
        from taskiq_flow.middlewares.retry import (  # noqa: PLC0415
            PipelineRetryMiddleware,
        )

        with pytest.warns(ExperimentalFeatureWarning):
            PipelineRetryMiddleware()


def test_old_error_record_name_still_works_with_deprecation() -> None:
    """errors.PipelineError is a deprecated alias of PipelineErrorRecord."""
    from taskiq_flow import errors  # noqa: PLC0415

    with pytest.warns(DeprecationWarning, match="PipelineErrorRecord"):
        alias = errors.PipelineError
    assert alias is errors.PipelineErrorRecord
