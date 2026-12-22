---
permalink: /en/api/execution/
title: 'API Reference: Execution Engine'
nav_order: 32
color_scheme: dark
---
# API Reference: Execution Engine

**ExecutionEngine, DAG, map-reduce utilities, and error handling**

> **Version**: {{ site.version }} | **Module**: `taskiq_flow.execution_engine`, `taskiq_flow.dataflow.dag`, `taskiq_flow.map_reduce`

---

## ExecutionEngine

Low-level engine that runs a DAG directly, without the Pipeline abstraction.

```python
from taskiq_flow import DataflowRegistry, ExecutionEngine

registry = DataflowRegistry()
registry.register_external_input("source")  # else build_dag() raises ValueError
registry.register_task(load, output="raw", inputs=["source"])
registry.register_task(process, output="clean", inputs=["raw"])
registry.register_task(save, output="saved", inputs=["clean"])

dag = registry.build_dag()

engine = ExecutionEngine(broker, dag, registry=registry)
results = await engine.execute({"source": "data.csv"})
# results: produced outputs keyed by name ("raw", "clean", "saved")
```

**Constructor** (main parameters):

```python
ExecutionEngine(
    broker,
    dag,
    registry=None,
    fail_fast=True,
    continue_on_error=False,
    skip_failed=False,
    max_parallel=None,
    error_mode=None,
    error_callback=None,
    resource_aware=False,        # experimental
    resource_profiles=None,
    adaptive_parallelism=False,
    scheduling=None,
)
```

**Methods**:

| Method | Description |
|--------|-------------|
| `await execute(inputs: dict, pipeline_id: str \| None = None) -> dict` | Run the DAG; returns every produced output keyed by name |
| `get_execution_report() -> dict` | Counts of the last run: `total_tasks`, `completed`, `failed`, ... |

There is no `execute_async`, `cancel` or `on_step_complete` callback. To follow progress, use hooks
([WebSocket API]({{ '/en/api/websocket/' | relative_url }})) or tracking.

---

## DAG (Directed Acyclic Graph)

Dataclass holding the execution graph. You normally get one from `registry.build_dag()` or
`DAGBuilder.from_tasks(...)` rather than building it by hand.

```python
from taskiq_flow.dataflow import DAG, DAGNode

dag = DAG()
a, b = DAGNode(task=load), DAGNode(task=process)
dag.add_node(a)
dag.add_node(b)
dag.add_edge(a, b)       # b depends on a
dag.compute_levels()
```

**Fields**: `nodes: list[DAGNode]`, `edges: list[tuple[DAGNode, DAGNode]]`, `levels: list[list[DAGNode]]`.

**Methods**:

| Method | Description |
|--------|-------------|
| `add_node(node)` | Add a node |
| `add_edge(from_node, to_node)` | Add a dependency |
| `get_node_by_task(task)` | Find the node of a task |
| `topological_sort() -> list[DAGNode]` | Execution order (raises on cycles) |
| `compute_levels()` | Fill `levels` (nodes that can run in parallel) |
| `get_ready_tasks(completed: set[DAGNode]) -> list[DAGNode]` | Nodes whose dependencies are done |

Validation and display live elsewhere: `DAGBuilder.validate_dag(dag)` and
`DAGVisualizer.print_ascii(dag)`.

---

## DAGNode

One task in the DAG. Its inputs and output come from the task metadata (`@pipeline_task` or the registry), not from the node.

| Field | Type | Description |
|-------|------|-------------|
| `task` | `Any` | The taskiq task |
| `dependencies` | `list[DAGNode]` | Nodes this node depends on |
| `dependents` | `list[DAGNode]` | Nodes depending on this one |
| `level` | `int` | Topological level (0 = no dependencies) |
| `task_name` | `str` (property) | Name of the task |

---

## DAGBuilder

Static helpers that build a DAG from `@pipeline_task` functions (no instance, no `add_task`).

```python
from taskiq_flow import DAGBuilder, pipeline_task

@pipeline_task(output="raw")
async def load() -> list: ...

@pipeline_task(output="clean", inputs=["raw"])
async def process(raw: list) -> list: ...

dag = DAGBuilder.from_tasks([load, process])

# Raises ValueError on cycles or missing inputs (from_tasks already calls it)
DAGBuilder.validate_dag(dag)

# List the inputs that no task produces
missing = DAGBuilder.analyze_missing_dependencies([process], registry)
```

---

## MapReduce

Static helpers for parallel map and reduce. They return values, not tasks.

### MapReduce.map

```python
from taskiq_flow import MapReduce
from taskiq_flow.map_reduce import ChunkConfig

result = await MapReduce.map(
    broker,
    task,                      # taskiq task applied to each item
    items,                     # list
    output="mapped",           # required
    param_name=None,           # kwarg name receiving the item
    max_parallel=None,
    chunk_config=None,         # ChunkConfig(chunk_size=100, ...)
    progress_callback=None,    # callable(done, total)
)
# result: MapResult with .results, .errors, .items_processed, .duration, .success_rate
```

`MapReduce.map_sweep(broker, task, param_values: dict[str, list], output, max_parallel=None)` runs the task on the Cartesian product of the parameter values.

### MapReduce.reduce

```python
total = await MapReduce.reduce(
    broker,
    task,                # reduce task
    inputs,              # list of values (e.g. result.results)
    output="reduced",    # required
    initial=None,
    chunk_size=None,     # chunked reduction for big lists
)
# total: the reduced value
```

### MapReduce.map_reduce (combined)

```python
final = await MapReduce.map_reduce(
    broker,
    map_task,
    reduce_task,          # second argument, before items
    items,
    map_output="mapped",
    reduce_output="reduced",
    map_param_name=None,
    max_parallel=10,
    reduce_chunk_size=None,
)
```

---

## DataflowRegistry (Advanced)

Manual task registration for dynamic pipeline construction.

```python
from taskiq_flow import DataflowRegistry, ExecutionEngine

registry = DataflowRegistry()
registry.register_external_input("audio_files")
registry.register_task(extract, output="features", inputs=["audio_files"])
registry.register_task(tag, output="tags", inputs=["features"])

print("Outputs:", registry.get_outputs())
print("External inputs:", registry.get_external_inputs())

dag = registry.build_dag()
engine = ExecutionEngine(broker, dag, registry=registry)
results = await engine.execute({"audio_files": files})
```

**Methods**:

| Method | Description |
|--------|-------------|
| `register_task(task, output, inputs=None, **metadata)` | Declare what a task produces and consumes |
| `register_external_input(name)` | Declare an input given at execution time |
| `get_tasks()` | Registered tasks |
| `get_task_metadata(task)` | Metadata of one task |
| `get_outputs()` / `get_external_inputs()` | Output names / external input names |
| `get_producer(name)` / `get_consumers(name)` | Task producing / tasks consuming a data name |
| `build_dag()` | Build the DAG; raises `ValueError` on a missing producer or a cycle |
| `clear()` | Remove everything |

---

## Version Notes

- `DAG` and `DAGNode` are used internally by DataflowPipeline

---

## Next Steps

- **[Tracking API]({{ '/en/api/tracking/' | relative_url }})** — Monitor execution with PipelineTrackingManager
- **[WebSocket API]({{ '/en/api/websocket/' | relative_url }})** — HookManager and event system
- **[Core API]({{ '/en/api/core/' | relative_url }})** — Pipeline and middleware reference
- **[Dataflow Audio Pipeline Example]({{ '/en/examples/dataflow-audio-pipeline/' | relative_url }})** — See ExecutionEngine used in a real DAG pipeline
- **[Registry Discovery Example]({{ '/en/examples/registry-discovery/' | relative_url }})** — Manual DAG construction and ExecutionEngine usage

---

*For advanced use cases only. 95% of users should stick with Pipeline and DataflowPipeline abstractions.*
