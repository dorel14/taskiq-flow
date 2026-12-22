"""
NiceGUI components to display taskiq-flow DAGs.

Needs the ``nicegui`` extra: ``pip install "taskiq-flow[nicegui]"``.

- :class:`DAGViewer` renders a DAG as a Mermaid diagram coloured by task
  status, plus a details table, an ECharts graph, the critical path and the
  parallel groups.
- :class:`LiveDAGPreview` is a DAGViewer refreshed on a timer, optionally
  pulling statuses from a callable (sync or async).
- :func:`view_dag` creates a DAGViewer and renders it in one call.

Call the ``render_*`` methods inside a NiceGUI page, as any ``ui`` element.
"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from taskiq_flow.visualization.dag_visualizer import DAGVisualizer
from taskiq_flow.visualization.mermaid import MermaidGenerator

try:
    from nicegui import ui
except ImportError as exc:  # pragma: no cover - depends on the extra
    raise ImportError(
        "taskiq_flow.integration.nicegui needs NiceGUI: "
        'pip install "taskiq-flow[nicegui]"',
    ) from exc

#: Mermaid styles per task status (TaskState / StepStatus values).
STATUS_STYLES: dict[str, str] = {
    "pending": "fill:#eeeeee,stroke:#9e9e9e",
    "running": "fill:#bbdefb,stroke:#0d47a1",
    "completed": "fill:#c8e6c9,stroke:#1b5e20",
    "failed": "fill:#ffcdd2,stroke:#b71c1c",
    "skipped": "fill:#fff9c4,stroke:#f57f17",
}

StatusSource = Callable[[], dict[str, Any] | Awaitable[dict[str, Any]]]


def _status_key(status: Any) -> str:
    """Normalise a status given as a string or an enum member."""
    return str(getattr(status, "value", status)).lower()


class DAGViewer:
    """NiceGUI component for interactive DAG display."""

    def __init__(self, dag: Any | None = None, orientation: str = "LR") -> None:
        """
        Create a viewer; nothing is rendered until a ``render_*`` call.

        Args:
            dag: DAG to display (can be set later with :meth:`set_dag`)
            orientation: Mermaid direction: "LR", "RL", "TB" or "BT"

        """
        self.dag = dag
        self.orientation = orientation
        self.status_data: dict[str, Any] = {}
        self._mermaid: Any = None
        self._table: Any = None
        self._graph: Any = None

    # --- content -----------------------------------------------------------

    def _require_dag(self) -> Any:
        if self.dag is None:
            raise ValueError("No DAG to display: pass one or call set_dag()")
        return self.dag

    def mermaid_code(self) -> str:
        """Mermaid code of the DAG, nodes coloured by their current status."""
        dag = self._require_dag()
        code = MermaidGenerator(dag).to_mermaid_with_styling(self.orientation)
        names = {node.task.task_name for node in dag.nodes}
        used: set[str] = set()
        assignments = []
        for name, status in self.status_data.items():
            key = _status_key(status)
            if name in names and key in STATUS_STYLES:
                used.add(key)
                assignments.append(f"    class {name} st_{key}")
        styles = [
            f"    classDef st_{key} {STATUS_STYLES[key]},stroke-width:2px;"
            for key in sorted(used)
        ]
        return "\n".join([code, *styles, *assignments])

    def rows(self) -> list[dict[str, Any]]:
        """One row per task: name, level, inputs, output and status."""
        dag = self._require_dag()
        generator = MermaidGenerator(dag)
        rows = []
        for node in sorted(dag.nodes, key=lambda n: (n.level, n.task.task_name)):
            name = node.task.task_name
            metadata = generator._get_task_metadata(node.task)
            rows.append(
                {
                    "task": name,
                    "level": node.level,
                    "inputs": ", ".join(metadata.get("inputs", [])),
                    "output": metadata.get("output", name),
                    "status": _status_key(self.status_data.get(name, "pending")),
                },
            )
        return rows

    # --- state -------------------------------------------------------------

    def set_dag(self, dag: Any) -> None:
        """Replace the displayed DAG."""
        self.dag = dag
        self.refresh()

    def set_status_data(self, status_data: dict[str, Any]) -> None:
        """Set task statuses ({task_name: status}) and redraw."""
        self.status_data = dict(status_data)
        self.refresh()

    def refresh(self) -> None:
        """Redraw the rendered diagram, table and graph from the current state."""
        if self.dag is None:
            return
        if self._mermaid is not None:
            self._mermaid.set_content(self.mermaid_code())
        if self._table is not None:
            self._table.rows = self.rows()
            self._table.update()
        if self._graph is not None:
            self._graph.options.clear()
            self._graph.options.update(self.graph_options())
            self._graph.update()

    # --- rendering ---------------------------------------------------------

    def render_mermaid(self) -> Any:
        """Render the Mermaid diagram; return the ``ui.mermaid`` element."""
        self._mermaid = ui.mermaid(self.mermaid_code())
        return self._mermaid

    def render_interactive(self) -> Any:
        """Render the diagram and a details table; a node click shows its row."""
        with ui.column().classes("w-full") as column:
            self._mermaid = ui.mermaid(
                self.mermaid_code(),
                on_node_click=lambda e: self._notify_node(e.node_id),
            )
            self._table = ui.table(
                rows=self.rows(),
                row_key="task",
                columns=[
                    {"name": key, "label": key.capitalize(), "field": key}
                    for key in ("task", "level", "inputs", "output", "status")
                ],
            ).classes("w-full")
        return column

    def _notify_node(self, node_id: str) -> None:
        row = next((r for r in self.rows() if r["task"] == node_id), None)
        if row is not None:
            ui.notify(
                f"{row['task']}: {row['status']} "
                f"(inputs: {row['inputs'] or '-'}, output: {row['output']})",
            )

    def graph_options(self) -> dict[str, Any]:
        """ECharts options drawing the DAG, one column per level."""
        elements = DAGVisualizer.to_cytoscape_json(self._require_dag())
        per_level: dict[int, int] = {}
        nodes = []
        for element in elements["nodes"]:
            data = element["data"]
            index = per_level.get(data["level"], 0)
            per_level[data["level"]] = index + 1
            nodes.append(
                {
                    "name": data["id"],
                    "x": data["level"] * 200,
                    "y": index * 100,
                    "itemStyle": {"color": self._node_color(data["id"])},
                },
            )
        return {
            "tooltip": {},
            "series": [
                {
                    "type": "graph",
                    "layout": "none",
                    "roam": True,
                    "label": {"show": True},
                    "symbolSize": 40,
                    "edgeSymbol": ["none", "arrow"],
                    "data": nodes,
                    "links": [
                        {"source": e["data"]["source"], "target": e["data"]["target"]}
                        for e in elements["edges"]
                    ],
                },
            ],
        }

    def _node_color(self, name: str) -> str:
        key = _status_key(self.status_data.get(name, "pending"))
        style = STATUS_STYLES.get(key, STATUS_STYLES["pending"])
        return style.split(",")[0].removeprefix("fill:")

    def render_graph(self) -> Any:
        """
        Render a zoomable, draggable graph of the DAG, one column per level.

        Drawn with ECharts, which NiceGUI bundles.
        """
        self._graph = ui.echart(self.graph_options()).classes("w-full h-96")
        return self._graph

    def render_with_cytoscape(self) -> Any:
        """Alias of :meth:`render_graph` (the graph is drawn with ECharts)."""
        return self.render_graph()

    def render_critical_path(self) -> Any:
        """Render the longest dependency chain of the DAG."""
        path = DAGVisualizer.detect_critical_path(self._require_dag())
        return ui.label("Critical path: " + " → ".join(path))

    def render_parallel_groups(self) -> Any:
        """Render the groups of tasks that can run in parallel, by level."""
        groups = DAGVisualizer.find_parallelizable_groups(self._require_dag())
        with ui.column() as column:
            for level, group in enumerate(groups):
                ui.label(f"Level {level}: {', '.join(group)}")
        return column


class LiveDAGPreview(DAGViewer):
    """DAG viewer that refreshes itself on a timer."""

    def __init__(
        self,
        update_interval: float = 1.0,
        status_source: StatusSource | None = None,
        orientation: str = "LR",
    ) -> None:
        """
        Create a live preview.

        Args:
            update_interval: Seconds between refreshes
            status_source: Optional callable, sync or async, returning
                ``{task_name: status}``; called on every refresh
            orientation: Mermaid direction

        """
        if update_interval <= 0:
            raise ValueError(f"update_interval must be > 0, got {update_interval}")
        super().__init__(orientation=orientation)
        self.update_interval = update_interval
        self.status_source = status_source
        self._timer: Any = None

    def start(self, dag: Any) -> None:
        """Render the DAG (diagram + table) and start refreshing it."""
        self.dag = dag
        if self._mermaid is None:
            self.render_interactive()
        self.stop()
        self._timer = ui.timer(self.update_interval, self.tick)

    async def tick(self) -> None:
        """Pull statuses from ``status_source`` (if any) and redraw."""
        if self.status_source is None:
            self.refresh()
            return
        status = self.status_source()
        if inspect.isawaitable(status):
            status = await status
        self.set_status_data(status)

    def stop(self) -> None:
        """Stop refreshing; the last rendering stays on screen."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None


def view_dag(dag: Any, interactive: bool = True) -> DAGViewer:
    """Render ``dag`` in the current NiceGUI page and return its viewer."""
    viewer = DAGViewer(dag)
    if interactive:
        viewer.render_interactive()
    else:
        viewer.render_mermaid()
    return viewer


__all__ = ["STATUS_STYLES", "DAGViewer", "LiveDAGPreview", "view_dag"]
