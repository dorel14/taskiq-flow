---
permalink: /en/api/decorators/
title: 'API Reference: Decorators'
nav_order: 31
color_scheme: dark
---
# API Reference: Decorators

**Task decorators, pipeline_task, and utility decorators**

> **Version**: {{ site.version }} | **Module**: `taskiq_flow.decorators`

---

## Overview

The `@pipeline_task` decorator annotates taskiq tasks with output declarations, enabling automatic dependency resolution in DataflowPipeline.

---

## @pipeline_task

Marks a task with what it produces for downstream consumers.

{% raw %}
```python
from taskiq_flow import pipeline_task

@broker.task
@pipeline_task(output="features")
def extract(data: list[str]) -> dict:
    return compute_features(data)
```
{% endraw %}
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

For several outputs use [`@pipeline_task_multi_output`](#pipeline_task_multi_output).

**Usage patterns**:

### Single output (most common)

{% raw %}
```python
@broker.task
@pipeline_task(output="processed_data")
def process(raw_data: str) -> dict:
    return {"result": raw_data.upper()}
```
{% endraw %}
### Multiple outputs

{% raw %}
```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"features": dict, "metadata": dict})
def split_output(audio: np.ndarray) -> dict:
    return {
        "features": extract_features(audio),
        "metadata": extract_meta(audio),
    }  # each key becomes an output
```
{% endraw %}

Downstream tasks can consume either output:

{% raw %}
```python
@broker.task
@pipeline_task(output="tags")
def tag(features: dict): ...  # consumes 'features' output

@broker.task
@pipeline_task(output="info")
def describe(metadata: dict): ...  # consumes 'metadata' output
```
{% endraw %}
---

## @pipeline_task_multi_output

Declares several outputs. `outputs` maps each output name to its type; the task returns a dict with those keys:

{% raw %}
```python
from taskiq_flow import pipeline_task_multi_output

@broker.task
@pipeline_task_multi_output(outputs={"x": int, "y": int})
def split(value: int) -> dict[str, int]:
    return {"x": value // 2, "y": value % 2}
```
{% endraw %}
---

## Utility Functions

### get_task_outputs(task: Callable) -> list[str]

Get declared output keys for a task:

{% raw %}
```python
from taskiq_flow import get_task_outputs

outputs = get_task_outputs(extract_task)
print(outputs)  # ['features']
```
{% endraw %}
### get_pipeline_metadata(task: Callable) -> dict

Get declared input dependencies:

{% raw %}
```python
from taskiq_flow import get_pipeline_metadata

meta = get_pipeline_metadata(tag_task)
print(meta["inputs"])  # ['features']
print(meta["output"])  # 'tags'
```
{% endraw %}
### is_pipeline_task(task: Callable) -> bool

Check if a function has been decorated with `@pipeline_task`:

{% raw %}
```python
from taskiq_flow import is_pipeline_task

if is_pipeline_task(my_func):
    print("This is a pipeline task with output declarations")
```
{% endraw %}
### DAGBuilder.from_tasks(tasks: list[Callable]) -> DAG

Build a dependency map:

{% raw %}
```python
from taskiq_flow import DAGBuilder

dag = DAGBuilder.from_tasks([task_a, task_b, task_c])
deps = {n.task_name: [d.task_name for d in n.dependencies] for n in dag.nodes}
# {'task_a': [], 'task_b': ['task_a'], 'task_c': ['task_b']}
```
{% endraw %}
---

## Decorator Order

The decorator order matters: `@broker.task` must be outermost (applied last), `@pipeline_task` inner (applied first):

{% raw %}
```python
# CORRECT
@broker.task
@pipeline_task(output="result")
def my_task(): ...

# INCORRECT (will fail)
@pipeline_task(output="result")
@broker.task
def my_task(): ...
```
{% endraw %}
Why: `@broker.task` wraps the function; `@pipeline_task` attaches metadata to the original function. Python applies decorators bottom-to-top.

---

## Type Hints & Static Analysis

Type hints help IDEs and static checkers understand dataflow:

{% raw %}
```python
from typing import TypedDict

class AudioFeatures(TypedDict):
    duration: float
    tempo: float

@broker.task
@pipeline_task(output="features")
def extract(path: str) -> AudioFeatures:
    return {"duration": 180.0, "tempo": 120.0}

@broker.task
@pipeline_task(output="tags")
def tag(features: AudioFeatures) -> list[str]:  # type-safe
    return ["fast", "electronic"]
```
{% endraw %}
Using `TypedDict` or Pydantic models provides better IDE autocomplete and mypy checking.

---

## Versioning & Metadata

Labels and the task name go on `@broker.task` (taskiq API: `task_name=` and keyword labels):

{% raw %}
```python
@broker.task(task_name="extract_features_v2", version="2.0.0")
@pipeline_task(output="features")
def extract(path: str) -> dict:
    """Extract audio features (v2 with improved tempo estimation)."""
    ...
```
{% endraw %}
---

## Common Pitfalls

| Pitfall | Consequence | Fix |
|----------|-------------|-----|
| Missing `@broker.task` | Task not registered with broker | Add decorator |
| `output` not set | No downstream consumers can depend on it | Always declare `output` for dataflow tasks |
| Output name mismatch | Downstream task doesn't receive input | Ensure downstream parameter name matches upstream `output` |
| Using `@pipeline_task` on SequentialPipeline tasks | No effect but unnecessary | Only needed for DataflowPipeline |

---

## Example: Complete Dataflow Pipeline

{% raw %}
```python
from taskiq import InMemoryBroker
from taskiq_flow import DataflowPipeline, pipeline_task

broker = InMemoryBroker()

@broker.task
@pipeline_task(output="raw")
def load(source: str) -> dict:
    return {"data": read_file(source)}

@broker.task
@pipeline_task(output="clean")
def clean(raw: dict) -> dict:
    return {"data": preprocess(raw["data"])}

@broker.task
@pipeline_task(output="stats")
def analyze(clean: dict) -> dict:
    return compute_stats(clean["data"])

# Build
pipeline = DataflowPipeline.from_tasks(broker, [load, clean, analyze])

# Execute
results = await pipeline.kiq_dataflow(source="data.csv")
# results = {"raw": {...}, "clean": {...}, "stats": {...}}
```
{% endraw %}
---

*For the full task API, see [Tasks Guide]({{ '/en/guides/tasks/' | relative_url }}). For writing custom decorators, extend `BaseTaskDecorator` from `taskiq_flow.decorators`.*
