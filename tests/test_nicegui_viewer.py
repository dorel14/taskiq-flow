"""Tests for the NiceGUI DAG viewer components."""

from typing import Any

import pytest
from taskiq import InMemoryBroker

from taskiq_flow import DataflowRegistry, pipeline_task
from taskiq_flow.dataflow.dag import DAG
from taskiq_flow.execution_engine import TaskState

pytest.importorskip("nicegui")

from nicegui import ui
from nicegui.testing.user_simulation import user_simulation

from taskiq_flow.integration.nicegui import (
    DAGViewer,
    LiveDAGPreview,
    MermaidGenerator,
    view_dag,
)


def _dag() -> DAG:
    """Build load -> clean -> report, with stats in parallel to clean."""
    broker = InMemoryBroker()
    registry = DataflowRegistry()
    specs = [
        ("load", "raw", ["source"]),
        ("clean", "cleaned", ["raw"]),
        ("stats", "numbers", ["raw"]),
        ("report", "doc", ["cleaned"]),
    ]
    for name, output, inputs in specs:

        async def _task(**_: Any) -> None:
            return None

        decorated = broker.task(task_name=name)(_task)
        task = pipeline_task(output=output, inputs=inputs)(decorated)
        registry.register_task(task, output=output, inputs=inputs)
    return registry.build_dag()


def test_package_exports_mermaid_generator() -> None:
    """The package import used to fail on a missing nicegui.mermaid module."""
    assert MermaidGenerator.__module__ == "taskiq_flow.visualization.mermaid"


def test_mermaid_code_colours_nodes_by_status() -> None:
    """Known tasks with a known status get a status class; others are ignored."""
    viewer = DAGViewer(_dag())
    viewer.status_data = {
        "load": TaskState.COMPLETED,
        "clean": "FAILED",
        "ghost": "completed",
        "report": "unknown",
    }
    code = viewer.mermaid_code()
    ids = viewer._node_ids()

    assert f"class {ids['load']} st_completed" in code
    assert f"class {ids['clean']} st_failed" in code
    assert "classDef st_completed" in code
    assert "ghost" not in code
    assert "st_unknown" not in code


def test_mermaid_code_is_a_readable_dataflow() -> None:
    """Safe ids, short names, data on edges, inputs and results as pills."""
    broker = InMemoryBroker()
    registry = DataflowRegistry()
    for name, output, inputs in [
        ("pkg.mod:load", "raw", ["source"]),
        ("pkg.mod:clean", "cleaned", ["raw"]),
    ]:

        async def _task(**_: Any) -> None:
            return None

        task = pipeline_task(output=output, inputs=inputs)(
            broker.task(task_name=name)(_task),
        )
        registry.register_task(task, output=output, inputs=inputs)
    viewer = DAGViewer(registry.build_dag())
    code = viewer.mermaid_code()
    ids = viewer._node_ids()

    assert "pkg.mod:" not in code  # '.' and ':' break Mermaid ids
    assert f'{ids["pkg.mod:load"]}("load"):::task' in code
    assert f'{ids["pkg.mod:load"]} -->|"raw"| {ids["pkg.mod:clean"]}' in code
    assert 'in0(["source"]):::data' in code
    assert 'out0(["cleaned"]):::result' in code


def test_rows_describe_each_task() -> None:
    """One row per task, sorted by level, pending when no status is known."""
    viewer = DAGViewer(_dag())
    viewer.status_data = {"clean": "running"}
    rows = {row["task"]: row for row in viewer.rows()}

    assert rows["clean"] == {
        "id": "clean",
        "task": "clean",
        "level": 1,
        "inputs": "raw",
        "output": "cleaned",
        "status": "running",
    }
    assert rows["report"]["status"] == "pending"
    assert viewer.rows()[0]["task"] == "load"


def test_graph_options_place_nodes_by_level() -> None:
    """Each level is a column; status colours the node."""
    viewer = DAGViewer(_dag())
    viewer.status_data = {"load": "completed"}
    series = viewer.graph_options()["series"][0]
    nodes = {node["name"]: node for node in series["data"]}

    assert nodes["load"]["x"] == 0
    assert nodes["report"]["x"] == 480
    assert {nodes["clean"]["y"], nodes["stats"]["y"]} == {0, 90}
    assert nodes["load"]["itemStyle"]["color"] == "#dcfce7"
    assert nodes["load"]["itemStyle"]["borderColor"] == "#22c55e"
    assert {"source": "load", "target": "clean"} in series["links"]


def test_identical_statuses_do_not_redraw() -> None:
    """Live refreshes with unchanged statuses must not re-render (flicker)."""
    viewer = DAGViewer(_dag())
    redraws: list[int] = []
    viewer.refresh = lambda: redraws.append(1)  # type: ignore[method-assign]

    viewer.set_status_data({"load": "running"})
    viewer.set_status_data({"load": "running"})
    viewer.set_status_data({"load": "completed"})

    assert len(redraws) == 2


def test_missing_dag_and_bad_interval_are_rejected() -> None:
    """Rendering without a DAG and a non-positive interval raise clearly."""
    with pytest.raises(ValueError, match="No DAG"):
        DAGViewer().mermaid_code()
    with pytest.raises(ValueError, match="update_interval"):
        LiveDAGPreview(update_interval=0)


@pytest.mark.asyncio
async def test_viewer_renders_in_a_page() -> None:
    """Every render_* method works inside a NiceGUI page."""
    dag = _dag()

    def root() -> None:
        viewer = view_dag(dag)
        viewer.render_graph()
        viewer.render_with_cytoscape()  # alias, same graph
        viewer.render_critical_path()
        viewer.render_parallel_groups()

    async with user_simulation(root) as user:
        await user.open("/")
        await user.should_see("report")
        await user.should_see("Level 1")
        assert len(user.find(ui.mermaid).elements) == 1
        assert len(user.find(ui.table).elements) == 1
        assert len(user.find(ui.echart).elements) == 2


@pytest.mark.asyncio
async def test_live_preview_pulls_statuses() -> None:
    """tick() reads the async status source and redraws diagram and table."""
    dag = _dag()
    preview = LiveDAGPreview(update_interval=60)

    async def statuses() -> dict[str, str]:
        return {"load": "completed", "clean": "running"}

    preview.status_source = statuses

    def root() -> None:
        preview.start(dag)

    async with user_simulation(root) as user:
        await user.open("/")
        await preview.tick()
        (mermaid,) = user.find(ui.mermaid).elements
        assert f"class {preview._node_ids()['clean']} st_running" in mermaid.content
        (table,) = user.find(ui.table).elements
        assert {"task": "load", "status": "completed"}.items() <= next(
            row for row in table.rows if row["task"] == "load"
        ).items()
        preview.stop()
        assert preview._timer is None


@pytest.mark.asyncio
async def test_graph_follows_status_changes() -> None:
    """set_status_data() recolours the ECharts graph, not only the diagram."""
    viewer = DAGViewer(_dag())

    async with user_simulation(viewer.render_graph) as user:
        await user.open("/")
        viewer.set_status_data({"load": "failed"})
        (chart,) = user.find(ui.echart).elements
        nodes = {n["name"]: n for n in chart.options["series"][0]["data"]}
        assert nodes["load"]["itemStyle"]["color"] == "#fee2e2"
