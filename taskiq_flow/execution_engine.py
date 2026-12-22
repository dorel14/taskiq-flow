"""
Execution engine for DAG-based pipelines.

Executes tasks respecting dependencies, running in parallel when possible.
Handles retries, error modes (fail_fast, continue_on_error, skip_failed),
and data caching.

Author: SoniqueBay Team
Version: 1.0.2
"""

import asyncio
import logging
import random
import time
import warnings
from dataclasses import dataclass
from enum import Enum
from typing import Any

from taskiq import AsyncBroker

from taskiq_flow.dataflow.cache import DataCache
from taskiq_flow.dataflow.dag import DAG, DAGNode
from taskiq_flow.dataflow.registry import DataflowRegistry
from taskiq_flow.decorators import get_pipeline_metadata
from taskiq_flow.errors import ErrorHandlingMode, PipelineErrorAggregator
from taskiq_flow.exceptions import AbortPipeline, ExperimentalFeatureWarning
from taskiq_flow.optimization.parallel import ResourceAwareExecutor

logger = logging.getLogger(__name__)


class TaskState(Enum):
    """State of a task in the execution engine."""

    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class TaskExecution:
    """Tracks execution state of a task."""

    node: DAGNode
    state: TaskState = TaskState.PENDING
    result: Any | None = None
    error: Exception | None = None
    task_id: str | None = None
    attempts: int = 0


#: Scheduling strategies accepted by ExecutionEngine(scheduling=...).
SCHEDULING_MODES = frozenset({"waves", "eager"})

#: Defaults mirror pipeline_task(): 1 s, x2 per attempt, capped at 60 s.
DEFAULT_RETRY_DELAY = 1.0
DEFAULT_RETRY_BACKOFF = 2.0
MAX_RETRY_WAIT = 60.0


def compute_retry_delay(metadata: dict[str, Any], attempt: int) -> float:
    """
    Wait before retry number ``attempt + 1`` (``attempt`` starts at 0).

    ``retry_delay * retry_backoff ** attempt`` with +/-10 % jitter when
    ``retry_jitter`` is true (the documented default), then capped at
    MAX_RETRY_WAIT so a jittered wait never exceeds the cap.
    """
    delay = float(metadata.get("retry_delay", DEFAULT_RETRY_DELAY))
    backoff = float(metadata.get("retry_backoff", DEFAULT_RETRY_BACKOFF))
    wait = delay * backoff**attempt
    if metadata.get("retry_jitter", True):
        wait *= 1 + random.uniform(-0.1, 0.1)  # noqa: S311 - not cryptographic
    return max(0.0, min(wait, MAX_RETRY_WAIT))


class ExecutionEngine:
    """
    Moteur d'exécution pour pipelines basés sur un DAG.

    Gère l'exécution ordonnée et parallèle des tâches en respectant
    les dépendances de données. Le moteur:
    - Identifie les tâches prêtes (dépendances satisfaites)
    - Exécute les tâches prêtes en parallèle (limite configurable)
    - Gère les retentements selon les métadonnées de chaque tâche
    - Propage les résultats dans le cache de données
    - Gère les modes d'erreur (fail_fast, continue_on_error, skip_failed)
    - Supporte le parallélisme basé sur les ressources

    Exemple d'utilisation:
        engine = ExecutionEngine(
            broker=broker,
            dag=dag,
            fail_fast=True,
            max_parallel=10
        )
        outputs = await engine.execute(inputs={"data": [...]})

    Attributes:
        broker: Broker TaskIQ pour soumettre les tâches
        dag: DAG des tâches à exécuter
        fail_fast: Arrête au premier échec
        continue_on_error: Continue malgré les erreurs
        skip_failed: Ignore les tâches échouées
        max_parallel: Limite de tâches simultanées
        error_mode: Mode de gestion des erreurs
        resource_aware: Utiliser le parallélisme basé sur les ressources

    """

    def __init__(
        self,
        broker: AsyncBroker,
        dag: DAG,
        registry: DataflowRegistry | None = None,
        fail_fast: bool = True,
        continue_on_error: bool = False,
        skip_failed: bool = False,
        max_parallel: int | None = None,
        error_mode: ErrorHandlingMode | None = None,
        error_callback: Any = None,
        resource_aware: bool = False,
        resource_profiles: dict[str, Any] | None = None,
        adaptive_parallelism: bool = False,
        scheduling: str = "waves",
        default_retries: int | None = None,
        default_timeout: float | None = None,
    ) -> None:
        """
        Initialize the execution engine.

        Args:
            broker: TaskIQ broker for task execution
            dag: DAG to execute
            fail_fast: If True, stop on first error
            continue_on_error: If True, skip failed tasks and continue
            skip_failed: If True, skip failed tasks without retrying
            max_parallel: Maximum number of parallel tasks (None = unlimited)
            error_mode: Error handling mode
            (overrides fail_fast/continue_on_error/skip_failed)
            error_callback: Optional callback for error handling
            resource_aware: Use resource-aware parallelism
            resource_profiles: Task resource profiles for parallelism calculation
            adaptive_parallelism: Calculate parallelism dynamically per level
            scheduling: "waves" (default) runs ready tasks batch by batch, each
                batch awaited in full; "eager" starts a task as soon as its
                dependencies complete (lower latency, same error semantics).
            default_retries: Retries for tasks whose ``@pipeline_task`` sets none
                (their ``retries`` is 0); a task's own value always wins.
            default_timeout: Seconds allowed for each attempt of every task
                (None = no limit). A timed-out attempt fails with TimeoutError
                and is retried like any other failure.

        """
        if default_retries is not None and default_retries < 0:
            raise ValueError(f"default_retries must be >= 0, got {default_retries}")
        if default_timeout is not None and default_timeout <= 0:
            raise ValueError(f"default_timeout must be > 0, got {default_timeout}")
        self.default_retries = default_retries
        self.default_timeout = default_timeout
        self.broker = broker
        self.dag = dag
        self.fail_fast = fail_fast
        self.continue_on_error = continue_on_error
        self.skip_failed = skip_failed
        self.max_parallel = max_parallel
        self.error_mode = error_mode
        self.error_callback = error_callback
        self.resource_aware = resource_aware
        self.resource_profiles = resource_profiles or {}
        self.adaptive_parallelism = adaptive_parallelism
        if scheduling not in SCHEDULING_MODES:
            raise ValueError(
                f"scheduling must be one of {sorted(SCHEDULING_MODES)}, "
                f"got {scheduling!r}",
            )
        self.scheduling = scheduling
        if resource_aware or adaptive_parallelism:
            warnings.warn(
                "resource_aware / adaptive_parallelism are experimental and do "
                "not change scheduling yet; use max_parallel to bound concurrency.",
                ExperimentalFeatureWarning,
                stacklevel=2,
            )

        # Clock and sleep used for retries (overridable in tests)
        self._clock = time.monotonic
        self._sleep = asyncio.sleep

        # Determine effective error mode
        if error_mode is None:
            if fail_fast:
                self.error_mode = ErrorHandlingMode.FAIL_FAST
            elif continue_on_error:
                self.error_mode = ErrorHandlingMode.CONTINUE_ON_ERROR
            elif skip_failed:
                self.error_mode = ErrorHandlingMode.SKIP_FAILED
            else:
                self.error_mode = ErrorHandlingMode.FAIL_FAST

        # Execution state - use task as key since DAGNode is not hashable
        self.task_states: dict[Any, TaskExecution] = {
            node.task: TaskExecution(node=node) for node in dag.nodes
        }
        self.data_cache = DataCache()
        self.completed_tasks: set[Any] = set()
        self.failed_tasks: set[Any] = set()
        self.running_tasks: set[Any] = set()

        # Pipeline context
        self.pipeline_id: str | None = None
        self.step_counter: int = 0

        # Error aggregator
        self.error_aggregator = PipelineErrorAggregator()

        # Resource executor
        if resource_aware or adaptive_parallelism:
            self.resource_executor = ResourceAwareExecutor(
                max_parallel=max_parallel or 10,
            )
        else:
            self.resource_executor = None  # type: ignore[assignment]

    def _log(
        self,
        level: int,
        message: str,
        task_node: DAGNode | None = None,
        **kwargs: Any,
    ) -> None:
        """
        Log a message with pipeline and task context.

        Args:
            level: Logging level
            message: Log message
            task_node: Task node for context
            **kwargs: Additional context to include in log

        """
        extra = {
            "pipeline_id": self.pipeline_id,
            **kwargs,
        }
        if task_node:
            extra["task_name"] = task_node.task.task_name
            extra["step_index"] = self._get_step_index(task_node)
        logger.log(level, message, extra=extra)

    def _get_step_index(self, task_node: DAGNode) -> int:
        """
        Get step index for a task node.

        Args:
            task_node: Task node

        Returns:
            Step index

        """
        # Find index in topological order
        try:
            sorted_nodes = self.dag.topological_sort()
            return sorted_nodes.index(task_node)
        except (ValueError, RuntimeError):
            return -1

    async def execute(
        self,
        inputs: dict[str, Any],
        pipeline_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Exécute le DAG avec les données d'entrée fournies.

        Args:
            inputs: Dictionnaire des données externes fournies au pipeline.
                    Les clés doivent correspondre aux inputs des tâches
                    sans producteur interne.
            pipeline_id: Optionnel, identifiant pour tracking et logging

        Returns:
            Dictionnaire de toutes les sorties produites, indexées
            par leur nom de flux.

        Raises:
            PipelineError: Si l'exécution échoue (selon mode d'erreur)
            AbortPipeline: Si le pipeline est abandonné via raise AbortPipeline

        Algorithm:
            1. Stocke les inputs externes dans le cache de données
            2. Tant que toutes les tâches ne sont pas terminées:
               - Identifie les tâches prêtes (dépendances complétées)
               - Exécute les tâches prêtes en parallèle (limité par max_parallel)
               - Gère les résultats (succès, échec, retry)
            3. Collecte toutes les sorties des tâches complétées
            4. Retourne le dictionnaire de sorties

        """
        self.pipeline_id = pipeline_id

        # Store external inputs
        self.data_cache.update(inputs)

        self._log(
            logging.INFO,
            "Start pipeline execution",
            task_count=len(self.dag.nodes),
        )

        try:
            if self.scheduling == "eager":
                await self._run_eager()
            # Main execution loop (waves; no-op once eager mode has finished)
            while self.scheduling == "waves" and not self._is_complete():
                # Get ready tasks
                ready_tasks = self._get_ready_tasks()

                if not ready_tasks:
                    # No ready tasks but not complete
                    if self._has_pending_tasks():
                        # Check for deadlock
                        if self.running_tasks:
                            # Wait for running tasks to complete
                            await self._wait_for_any_task()
                        else:
                            # Deadlock - circular dependency or missing input
                            raise self._create_deadlock_error()
                    else:
                        # All tasks completed
                        break

                # Execute ready tasks
                await self._execute_tasks(ready_tasks)

            # Check for failures
            if self.failed_tasks and not self.continue_on_error:
                if self.skip_failed:
                    # In skip_failed mode, we don't raise an error
                    self._log(
                        logging.WARNING,
                        "Pipeline completed with skipped tasks",
                        failed_count=len(self.failed_tasks),
                    )
                else:
                    raise self._create_execution_error()

            # Collect all outputs
            outputs = self._collect_outputs()

            self._log(logging.INFO, "Pipeline execution completed successfully")

            return outputs

        except AbortPipeline:
            self._log(logging.INFO, "Pipeline execution aborted")
            raise
        except Exception as e:
            self._log(
                logging.ERROR,
                "Pipeline execution error",
                error=str(e),
            )
            raise

    def _is_complete(self) -> bool:
        """Check if all tasks are completed or failed."""
        total = len(self.dag.nodes)
        completed = len(self.completed_tasks)
        failed = len(self.failed_tasks)

        # In skip_failed mode, failed tasks are marked as skipped
        if self.skip_failed:
            skipped = sum(
                1
                for state in self.task_states.values()
                if state.state == TaskState.SKIPPED
            )
            return completed + skipped >= total

        return completed + failed >= total

    def _has_pending_tasks(self) -> bool:
        """Check if there are pending tasks."""
        return any(
            state.state == TaskState.PENDING for state in self.task_states.values()
        )

    def _get_ready_tasks(self) -> list[DAGNode]:
        """
        Get tasks that are ready to execute.

        A task is ready if:
        1. It's in PENDING state
        2. All its dependencies are completed
        3. Max parallel limit not reached
        """
        ready: list[DAGNode] = []

        for node in self.dag.nodes:
            state = self.task_states.get(node.task)
            if state is None or state.state != TaskState.PENDING:
                continue

            # Check if all dependencies are completed
            deps_completed = all(
                dep.task in self.completed_tasks for dep in node.dependencies
            )

            if not deps_completed:
                continue

            # Check max parallel limit (running tasks + tasks selected so far)
            if self.max_parallel is not None:
                current_parallel = len(self.running_tasks) + len(ready)
                if current_parallel >= self.max_parallel:
                    break

            ready.append(node)

        return ready

    async def _get_parallelism_for_level(self, level_tasks: list[DAGNode]) -> int:
        """
        Determine optimal parallelism for a level of tasks.

        Considers resource profiles and current system load.
        """
        if not self.resource_aware or self.resource_executor is None:
            return self.max_parallel or 10

        # Calculate aggregate resource needs
        total_memory = 0
        total_cpu: float = 0.0

        for task_node in level_tasks:
            profile = self.resource_profiles.get(task_node.task.task_name, {})
            if profile:
                total_memory += int(profile.get("estimated_memory_mb", 100))
                total_cpu += float(profile.get("estimated_cpu_cores", 0.5))
            else:
                total_memory += 100  # Default
                total_cpu += 0.5

        avg_memory = int(total_memory / len(level_tasks)) if level_tasks else 100
        avg_cpu = float(total_cpu) / len(level_tasks) if level_tasks else 0.5

        return self.resource_executor.get_optimal_parallelism(
            task_memory_estimate=avg_memory,
            task_cpu_estimate=avg_cpu,
        )

    async def _execute_tasks(self, tasks: list[DAGNode]) -> None:
        """
        Execute multiple tasks in parallel.

        Args:
            tasks: List of tasks to execute

        """
        # Mark tasks as running
        for task_node in tasks:
            self.task_states[task_node.task].state = TaskState.RUNNING
            self.running_tasks.add(task_node.task)

        # Execute in parallel
        results = await asyncio.gather(
            *[self._execute_task(task_node) for task_node in tasks],
            return_exceptions=True,
        )

        # Process results. AbortPipeline is collected first and re-raised after
        # the sibling results are recorded: gather(return_exceptions=True)
        # returns it as a value, and it must abort the pipeline rather than be
        # treated as an ordinary task failure.
        abort: AbortPipeline | None = None
        for task_node, result in zip(tasks, results, strict=False):
            if isinstance(result, AbortPipeline):
                self.running_tasks.discard(task_node.task)
                self.task_states[task_node.task].error = result
                self.task_states[task_node.task].state = TaskState.FAILED
                if abort is None:
                    abort = result
                continue
            await self._handle_task_result(task_node, result)

        if abort is not None:
            raise abort

    async def _run_eager(self) -> None:
        """
        Event-driven loop: start each task as soon as its dependencies are done.

        Results go through the same _handle_task_result as the waves loop, so
        error modes behave identically. After a fail_fast failure no new task
        starts and in-flight ones finish, as siblings of a wave would.
        AbortPipeline cancels the remaining in-flight tasks and propagates.
        """
        in_flight: dict[asyncio.Task[Any], DAGNode] = {}
        try:
            while True:
                for task_node in self._get_ready_tasks():
                    self.task_states[task_node.task].state = TaskState.RUNNING
                    self.running_tasks.add(task_node.task)
                    in_flight[asyncio.create_task(self._execute_task(task_node))] = (
                        task_node
                    )

                if not in_flight:
                    if not self._is_complete() and self._has_pending_tasks():
                        raise self._create_deadlock_error()
                    return

                done, _ = await asyncio.wait(
                    in_flight,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                abort: AbortPipeline | None = None
                for finished in done:
                    task_node = in_flight.pop(finished)
                    error = finished.exception()
                    result = error if error is not None else finished.result()
                    if isinstance(result, AbortPipeline):
                        self.running_tasks.discard(task_node.task)
                        self.task_states[task_node.task].error = result
                        self.task_states[task_node.task].state = TaskState.FAILED
                        abort = abort or result
                        continue
                    await self._handle_task_result(task_node, result)
                if abort is not None:
                    raise abort
        finally:
            for pending in in_flight:
                pending.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)
            # Cancelled tasks never finished: leave no task marked RUNNING
            for task_node in in_flight.values():
                self.running_tasks.discard(task_node.task)
                self.task_states[task_node.task].state = TaskState.SKIPPED

    async def _execute_task(self, task_node: DAGNode) -> Any:
        """
        Execute a single task.

        Args:
            task_node: Task to execute

        Returns:
            Task result

        """
        execution = self.task_states[task_node.task]
        task = task_node.task

        # Get task metadata
        metadata = self._get_task_metadata(task)
        output_name = metadata.get("output", task.task_name)
        retries = metadata.get("retries", 0) or self.default_retries or 0

        # Prepare inputs
        inputs = self._prepare_inputs(task_node)

        self._log(
            logging.INFO,
            "Task execution started",
            task_node=task_node,
            inputs=list(inputs.keys()),
            retries=retries,
        )

        # Execute with retries
        last_error = None
        start_time = time.time()
        retry_started = self._clock()
        max_retry_time = metadata.get("max_retry_time", 300)

        for attempt in range(retries + 1):
            try:
                execution.attempts = attempt + 1

                # Create kicker and execute (timeout None = no limit)
                async with asyncio.timeout(self.default_timeout):
                    result = await self._execute_task_step(
                        task,
                        inputs,
                        task_node,
                    )

                duration = time.time() - start_time

                self._log(
                    logging.INFO,
                    "Task execution completed successfully",
                    task_node=task_node,
                    output_name=output_name,
                    duration=duration,
                    attempt=attempt + 1,
                )

                # Cache result
                self.data_cache.set(output_name, result)

                return result

            except AbortPipeline:
                raise
            except Exception as e:
                last_error = e
                duration = time.time() - start_time

                self._log(
                    logging.WARNING,
                    "Task execution attempt failed",
                    task_node=task_node,
                    attempt=attempt + 1,
                    max_attempts=retries + 1,
                    error=str(e),
                    duration=duration,
                )

                if attempt < retries:
                    wait_time = compute_retry_delay(metadata, attempt)
                    elapsed = self._clock() - retry_started
                    if max_retry_time and elapsed + wait_time > max_retry_time:
                        self._log(
                            logging.WARNING,
                            "Retry time budget exhausted, giving up",
                            task_node=task_node,
                            max_retry_time=max_retry_time,
                            elapsed=elapsed,
                        )
                        break

                    self._log(
                        logging.INFO,
                        "Task will be retried",
                        task_node=task_node,
                        wait_time=wait_time,
                        next_attempt=attempt + 2,
                    )

                    await self._sleep(wait_time)

        # All retries exhausted
        raise last_error or Exception(f"Task {task.task_name} failed")

    async def _wait_for_any_task(self) -> None:
        """Wait for any running task to complete."""
        # Simple implementation - wait a short time
        # In a real implementation, this would use asyncio.Event or similar
        await asyncio.sleep(0.1)

    def _get_task_metadata(self, task: Any) -> dict[str, Any]:
        """Get metadata for a task."""
        # Check if task is an AsyncTaskiqDecoratedTask (has original_function attribute)
        if hasattr(task, "original_function"):
            original = getattr(task, "original_function", None)
            if original is not None:
                # Get metadata from the original function
                metadata = get_pipeline_metadata(original)
                if metadata:
                    return metadata

        # Check if task has attached metadata (legacy support)
        if hasattr(task, "_pipeline_metadata"):
            meta = task._pipeline_metadata
            return {
                "output": meta.output,
                "inputs": meta.inputs,
                "retries": meta.retries,
                "retry_delay": getattr(meta, "retry_delay", DEFAULT_RETRY_DELAY),
                "retry_backoff": getattr(meta, "retry_backoff", DEFAULT_RETRY_BACKOFF),
                "retry_jitter": getattr(meta, "retry_jitter", True),
                "max_retry_time": getattr(meta, "max_retry_time", 300),
            }

        return {}

    def _prepare_inputs(self, task_node: DAGNode) -> dict[str, Any]:
        """Prepare inputs for a task from cached data."""
        inputs = {}
        for dep in task_node.dependencies:
            # Get output name from producer task
            producer = dep.task
            metadata = self._get_task_metadata(producer)
            output_name = metadata.get("output", producer.task_name)
            if self.data_cache.has(output_name):
                inputs[output_name] = self.data_cache.get(output_name)

        # Also include external inputs for tasks with no dependencies
        # This allows the first task in a pipeline to receive external inputs
        if not task_node.dependencies:
            # Get all inputs that were passed to execute()
            for key in self.data_cache.keys:
                if key not in inputs:
                    inputs[key] = self.data_cache.get(key)

        return inputs

    async def _execute_task_step(
        self,
        task: Any,
        inputs: dict[str, Any],
        task_node: DAGNode,
    ) -> Any:
        """Execute a single task step."""
        # Create kicker and execute
        kicker = task.kicker()
        result = await kicker.kiq(**inputs)
        # Wait for the result
        task_result = await result.wait_result()
        return task_result.return_value

    async def _handle_task_result(
        self,
        task_node: DAGNode,
        result: Any,
    ) -> None:
        """
        Handle the result of a task execution.

        Args:
            task_node: Task that completed
            result: Result or exception

        """
        execution = self.task_states[task_node.task]

        self.running_tasks.discard(task_node.task)

        if isinstance(result, Exception):
            execution.state = TaskState.FAILED
            execution.error = result
            self.failed_tasks.add(task_node.task)

            self._log(
                logging.ERROR,
                "Task execution failed",
                task_node=task_node,
                error=str(result),
            )

            if self.fail_fast:
                # Cancel all pending tasks
                for node in self.dag.nodes:
                    if (
                        node.task not in self.completed_tasks
                        and node.task not in self.failed_tasks
                    ):
                        self.task_states[node.task].state = TaskState.SKIPPED
                        self._log(
                            logging.WARNING,
                            "Task skipped due to fail_fast",
                            task_node=node,
                        )
            elif self.skip_failed:
                # Skip failed task and mark as skipped
                execution.state = TaskState.SKIPPED
                self.failed_tasks.discard(task_node.task)
                self._log(
                    logging.WARNING,
                    "Task skipped due to skip_failed mode",
                    task_node=task_node,
                )
            elif self.continue_on_error:
                # Continue execution, mark task as failed but don't stop
                self._log(
                    logging.WARNING,
                    "Task failed but continuing execution",
                    task_node=task_node,
                )
        else:
            execution.state = TaskState.COMPLETED
            execution.result = result
            self.completed_tasks.add(task_node.task)

            self._log(
                logging.INFO,
                "Task result processed successfully",
                task_node=task_node,
            )

    def _create_deadlock_error(self) -> Exception:
        """Create a deadlock error."""
        pending = [
            task.task_name
            for task, state in self.task_states.items()
            if state.state == TaskState.PENDING
        ]
        error_msg = (
            f"Deadlock detected. Pending tasks: {pending}. "
            "Missing data dependencies or circular dependency."
        )

        self._log(
            logging.ERROR,
            "Deadlock detected in pipeline execution",
            pending_tasks=pending,
        )

        return ValueError(error_msg)

    def _create_execution_error(self) -> Exception:
        """Create an execution error."""
        errors = [
            f"{task.task_name}: {state.error}"
            for task, state in self.task_states.items()
            if state.state == TaskState.FAILED
        ]

        if self.skip_failed:
            error_msg = (
                f"Pipeline execution completed with skipped tasks. "
                f"Errors: {'; '.join(errors) if errors else 'None'}"
            )
        else:
            error_msg = f"Pipeline execution failed. Errors: {'; '.join(errors)}"

        self._log(
            logging.ERROR,
            "Pipeline execution failed",
            errors=errors,
        )

        return Exception(error_msg)

    def _collect_outputs(self) -> dict[str, Any]:
        """
        Collect all outputs from the pipeline.

        Returns:
            Dictionary mapping output names to values

        """
        outputs = {}

        for task, state in self.task_states.items():
            if state.state == TaskState.COMPLETED:
                # task is the AsyncTaskiqDecoratedTask
                metadata = self._get_task_metadata(task)
                output_name = metadata.get("output", task.task_name)
                outputs[output_name] = state.result

        self._log(
            logging.INFO,
            "Pipeline outputs collected",
            output_count=len(outputs),
            outputs=list(outputs.keys()),
        )

        return outputs

    def get_execution_report(self) -> dict[str, Any]:
        """
        Get a report of the execution.

        Returns:
            Dictionary with execution statistics

        """
        total = len(self.dag.nodes)
        completed = len(self.completed_tasks)
        failed = len(self.failed_tasks)
        running = len(self.running_tasks)
        pending = total - completed - failed - running

        return {
            "total_tasks": total,
            "completed": completed,
            "failed": failed,
            "running": running,
            "pending": pending,
            "success_rate": completed / total if total > 0 else 0,
            "data_cache_size": len(self.data_cache),
        }
