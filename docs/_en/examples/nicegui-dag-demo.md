---
title: 'Example: nicegui_dag_demo.py'
nav_order: 48
color_scheme: dark
---
# Example: nicegui_dag_demo.py

**Live DAG view with NiceGUI: a fake e-commerce pipeline running in a loop**

> **Version**: {{ site.version }} | **File**: `examples/nicegui_dag_demo.py`

---

## Overview

This example builds the DAG of a fake e-commerce analytics pipeline with
`DataflowPipeline`, then shows it in a NiceGUI web page with the components of
`taskiq_flow.integration.nicegui`. A simulated run makes the task statuses
progress in a loop, so you can watch the diagram, the table and the progress
bar update live.

No task is really executed: the statuses are simulated. Plug the same page on
real statuses (your tracking storage, hooks...) through `status_source`.

![Live DAG view with NiceGUI]({{ '/assets/nicegui-demo.png' | relative_url }})

---

## What This Example Shows

- A 9-task DAG with parallel branches, declared with `@pipeline_task`
- `DataflowPipeline.from_tasks()` to build the DAG without executing it
- `LiveDAGPreview` refreshing the diagram and the table from a status source
- Task statuses as colours: pending, running, completed, failed, skipped
- A progress bar, the critical path and the parallel groups of the DAG

---

## Code Walkthrough

### 1. The pipeline

Each task declares the data it reads (`inputs`) and the data it produces
(`output`). The bodies return fake data: only the inputs and outputs shape the DAG.

```python
@broker.task
@pipeline_task(output="orders", inputs=["source"])
async def fetch_orders(source: str) -> list[dict[str, Any]]:
    return [{"id": i, "customer": i % 7, "amount": 20 + i} for i in range(50)]


@broker.task
@pipeline_task(output="enriched_orders", inputs=["valid_orders", "customers"])
async def join_customers(valid_orders, customers): ...
```

The full DAG, in 5 levels:

```
source ─┬─ fetch_orders ── clean_orders ──┐
        ├─ fetch_customers ───────────────┴─ join_customers ─┬─ revenue_report ─┬─ publish_dashboard ── dashboard
        └─ fetch_products ── compute_prices ─────────────────│──────────────────┘
                                                             └─ churn_model ─────┘
```

### 2. Building the DAG (without execution)

```python
pipeline = DataflowPipeline.from_tasks(broker, TASKS)
pipeline._build_dataflow_dag()
dag = pipeline._dag
```

> **Note**: `_build_dataflow_dag()` is internal. For a public API, build the
> DAG with `DataflowRegistry` (see the
> [Registry Discovery Example]({{ '/en/examples/registry-discovery/' | relative_url }})).

### 3. Simulated runs

`simulate_runs()` walks the levels in order. The tasks of a level run together
for 1 to 3 seconds, then end `completed`, or `failed` 8 % of the time
(`FAIL_RATE`). A task whose dependencies did not all complete is `skipped`.
After a pause, the next run starts.

```python
async def run_task(node):
    statuses[name] = "running"
    await asyncio.sleep(rng.uniform(*TASK_SECONDS))
    statuses[name] = "failed" if rng.random() < FAIL_RATE else "completed"
```

### 4. The live page

```python
preview = LiveDAGPreview(update_interval=0.5, status_source=lambda: dict(statuses))
preview.dag = dag

with ui.card():
    progress = ui.linear_progress(value=0)
    preview.render_mermaid()        # dataflow diagram, coloured by status
with ui.card():
    preview.render_table()          # one row per task, status badges
with ui.card():
    preview.render_critical_path()  # longest dependency chain
with ui.card():
    preview.render_parallel_groups()

preview.start(dag)                  # refresh every 0.5 s from status_source
```

The viewer only redraws when a status changes. Click a task in the diagram
to see its inputs, output and status.

---

## NiceGUI Components

`taskiq_flow.integration.nicegui` (extra: `pip install "taskiq-flow[nicegui]"`)
ships ready-made components; call them inside a `@ui.page`:

| Component | What it renders |
|-----------|-----------------|
| `view_dag(dag, interactive=True)` | Diagram + details table in one call; returns the `DAGViewer` |
| `DAGViewer(dag).render_mermaid()` | Dataflow diagram: short task names, data on the arrows, inputs and results as pills |
| `DAGViewer.render_table()` | Task table with coloured status badges |
| `DAGViewer.render_graph()` | Zoomable graph (ECharts), one column per level; `render_with_cytoscape()` is an alias |
| `DAGViewer.render_critical_path()` / `render_parallel_groups()` | Longest dependency chain / tasks runnable together |
| `DAGViewer.set_status_data({"task": "running"})` | Colours tasks: pending, running, completed, failed, skipped |
| `LiveDAGPreview(update_interval=1.0, status_source=fn).start(dag)` | Same view, refreshed on a timer from `status_source` (sync or async) |

---

## Running the Demo

```bash
pip install "taskiq-flow[nicegui]"
python examples/nicegui_dag_demo.py
```

The script builds the DAG, starts NiceGUI and opens `http://127.0.0.1:8080` in
your browser. Stop it with Ctrl+C.

**Console**:
```
=== Taskiq-Flow NiceGUI DAG Visualization Demo ===
DAG has 9 nodes and 9 edges
Open http://127.0.0.1:8080 to watch the simulated runs
```

**Browser**: the pipeline title with its size (9 tasks · 9 dependencies ·
5 levels), then the run number and a progress bar above the diagram. Below
them come the task table, the critical path and the parallel groups. Tasks
turn blue while running, green when done, red on failure and yellow when
skipped.

Tune the simulation with `FAIL_RATE`, `TASK_SECONDS` and `PAUSE_BETWEEN_RUNS`
at the top of the file.

---

## Key Points

- **One DAG, many views**: the diagram, the table, the graph and the
  statistics all come from the same `DAGViewer`.
- **Live by polling**: `LiveDAGPreview` calls `status_source` on a timer.
  Return `{task_name: status}` from anything: tracking storage, hooks, a cache.
- **`ui.run()` must run under `if __name__ in {"__main__", "__mp_main__"}`**:
  NiceGUI re-imports the script in its server process.

| Tool | Use case |
|------|----------|
| `MermaidGenerator` | Static diagrams (docs, wikis, README) |
| `DAGVisualizer` | NetworkX analysis, JSON/DOT/Cytoscape exports |
| `DAGViewer` / `LiveDAGPreview` (NiceGUI) | Web pages with live status colours |

---

## Learning Path

After this example:

1. **[DAG Visualization Demo]({{ '/en/examples/dag-visualization-demo/' | relative_url }})** — NetworkX critical path, multiple export formats
2. **[Dataflow Guide]({{ '/en/guides/dataflow/' | relative_url }})** — DAG construction and inspection
3. **[Dataflow Audio Pipeline]({{ '/en/examples/dataflow-audio-pipeline/' | relative_url }})** — Full audio pipeline with parallelism
4. **[Pipelines Guide]({{ '/en/guides/pipelines/' | relative_url }})** — All pipeline types and patterns

---

*This example shows how to combine Taskiq-Flow with NiceGUI for a live pipeline view.*
