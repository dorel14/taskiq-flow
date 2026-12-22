"""
NiceGUI components to display taskiq-flow DAGs.

Needs the ``nicegui`` extra: ``pip install "taskiq-flow[nicegui]"``.

- :class:`DAGViewer` renders a DAG as a Mermaid dataflow diagram coloured by
  task status, plus a details table, an ECharts graph, the critical path and
  the parallel groups.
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
    "pending": "fill:#f8fafc,stroke:#cbd5e1,color:#475569",
    "running": "fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a",
    "completed": "fill:#dcfce7,stroke:#22c55e,color:#14532d",
    "failed": "fill:#fee2e2,stroke:#ef4444,color:#7f1d1d",
    "skipped": "fill:#fef9c3,stroke:#eab308,color:#713f12",
}

#: Quasar badge colour per status, for the details table.
_BADGE_COLORS = {
    "running": "blue-6",
    "completed": "green-6",
    "failed": "red-6",
    "skipped": "amber-7",
}

#: Base classes of the diagram: tasks, external inputs and final results.
_CLASS_DEFS = (
    "    classDef task fill:#ffffff,stroke:#94a3b8,stroke-width:1.5px,color:#0f172a;",
    "    classDef data fill:#eff6ff,stroke:#93c5fd,stroke-width:1px,color:#1e3a8a;",
    "    classDef result fill:#ecfdf5,stroke:#6ee7b7,stroke-width:1px,color:#065f46;",
)

#: Passed to ``mermaid.initialize()``: neutral theme, readable font, curved edges.
MERMAID_CONFIG: dict[str, Any] = {
    "theme": "base",
    "themeVariables": {
        "fontFamily": "Inter, ui-sans-serif, system-ui, sans-serif",
        "fontSize": "15px",
        "lineColor": "#94a3b8",
        "textColor": "#334155",
        "edgeLabelBackground": "#ffffff",
    },
    "flowchart": {
        "curve": "basis",
        "nodeSpacing": 24,
        "rankSpacing": 36,
        "padding": 12,
        "useMaxWidth": True,
    },
}

#: Mermaid measures each render in a temporary <div id="d<svg id>"> appended to
#: <body>; out of the page flow it no longer makes the content below jump.
_MERMAID_TEMP_CSS = (
    'body > div[id^="d"][id$="_mermaid"] '
    "{ position: fixed !important; left: -100000px; top: 0; }"
)

_DIRECTIONS = {"TB": "TD", "BT": "BT", "LR": "LR", "RL": "RL"}

_STATUS_SLOT = (
    '<q-td :props="props">'
    # str() of the dict is a valid JS object literal (single-quoted keys)
    f"<q-badge rounded :color=\"{_BADGE_COLORS}[props.value] || 'grey-7'\" "
    f':outline="!{_BADGE_COLORS}[props.value]" :label="props.value" />'
    "</q-td>"
)

StatusSource = Callable[[], dict[str, Any] | Awaitable[dict[str, Any]]]


def _status_key(status: Any) -> str:
    """Normalise a status given as a string or an enum member."""
    return str(getattr(status, "value", status)).lower()


def short_name(task_name: str) -> str:
    """Function part of a taskiq task name: ``"pkg.mod:load"`` -> ``"load"``."""
    return task_name.rsplit(":", 1)[-1].rsplit(".", 1)[-1]


def _label(text: str) -> str:
    """Mermaid-safe quoted label."""
    return '"' + text.replace('"', "#quot;") + '"'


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

    def _node_ids(self) -> dict[str, str]:
        """Mermaid-safe id per task name (task names contain '.' and ':')."""
        return {
            node.task.task_name: f"t{index}"
            for index, node in enumerate(self._require_dag().nodes)
        }

    def _metadata(self) -> dict[str, dict[str, Any]]:
        dag = self._require_dag()
        generator = MermaidGenerator(dag)
        return {
            node.task.task_name: generator._get_task_metadata(node.task)
            for node in dag.nodes
        }

    def mermaid_code(self) -> str:
        """
        Mermaid dataflow diagram of the DAG.

        Tasks show their short name, edges carry the data passed between them,
        external inputs and final results are drawn as pills, and each task is
        coloured by its current status.
        """
        dag = self._require_dag()
        ids = self._node_ids()
        metadata = self._metadata()
        outputs = {name: meta.get("output", name) for name, meta in metadata.items()}
        consumed = {i for meta in metadata.values() for i in meta.get("inputs", [])}
        produced = set(outputs.values())

        lines = [f"flowchart {_DIRECTIONS.get(self.orientation, 'LR')}", *_CLASS_DEFS]
        external = sorted(consumed - produced)
        results = sorted(produced - consumed)
        for index, name in enumerate(external):
            lines.append(f"    in{index}([{_label(name)}]):::data")
        for name, node_id in ids.items():
            lines.append(f"    {node_id}({_label(short_name(name))}):::task")
        for index, name in enumerate(results):
            lines.append(f"    out{index}([{_label(name)}]):::result")

        for index, name in enumerate(external):
            for task_name, meta in metadata.items():
                if name in meta.get("inputs", []):
                    lines.append(f"    in{index} --> {ids[task_name]}")
        for from_node, to_node in dag.edges:
            source, target = from_node.task.task_name, to_node.task.task_name
            data = outputs[source]
            if data in metadata[target].get("inputs", []):
                lines.append(f"    {ids[source]} -->|{_label(data)}| {ids[target]}")
            else:
                lines.append(f"    {ids[source]} --> {ids[target]}")
        for index, name in enumerate(results):
            for task_name, output in outputs.items():
                if output == name:
                    lines.append(f"    {ids[task_name]} --> out{index}")

        used: set[str] = set()
        for name, status in self.status_data.items():
            key = _status_key(status)
            if name in ids and key in STATUS_STYLES:
                used.add(key)
                lines.append(f"    class {ids[name]} st_{key}")
        lines.extend(
            f"    classDef st_{key} {STATUS_STYLES[key]},stroke-width:2px;"
            for key in sorted(used)
        )
        return "\n".join(lines)

    def rows(self) -> list[dict[str, Any]]:
        """One row per task: id, short name, level, inputs, output, status."""
        dag = self._require_dag()
        metadata = self._metadata()
        rows = []
        for node in sorted(dag.nodes, key=lambda n: (n.level, n.task.task_name)):
            name = node.task.task_name
            meta = metadata[name]
            rows.append(
                {
                    "id": name,
                    "task": short_name(name),
                    "level": node.level,
                    "inputs": ", ".join(meta.get("inputs", [])),
                    "output": meta.get("output", name),
                    "status": _status_key(self.status_data.get(name, "pending")),
                },
            )
        return rows

    # --- state -------------------------------------------------------------

    def set_dag(self, dag: Any) -> None:
        """Replace the displayed DAG."""
        self.dag = dag
        self.refresh(keep_height=False)  # a new DAG may be smaller

    def set_status_data(self, status_data: dict[str, Any]) -> None:
        """Set task statuses ({task_name: status}) and redraw if they changed."""
        status_data = dict(status_data)
        if status_data == self.status_data:
            return  # redrawing identical content makes the page flicker
        self.status_data = status_data
        self.refresh()

    def refresh(self, *, keep_height: bool = True) -> None:
        """Redraw the diagram, table and graph; keep_height=False after a DAG change."""
        min_height = "e.offsetHeight + 'px'" if keep_height else "''"
        if self.dag is None:
            return
        if self._mermaid is not None:
            content = self.mermaid_code()
            if content != self._mermaid.content:
                # mermaid.render() removes the shown SVG first: pin the height so
                # the page below does not jump while the new SVG is drawn.
                self._mermaid.client.run_javascript(
                    f"const e = getHtmlElement({self._mermaid.id});"
                    f" if (e) e.style.minHeight = {min_height};",
                )
                self._mermaid.set_content(content)
        if self._table is not None:
            self._table.rows = self.rows()
            self._table.update()
        if self._graph is not None:
            self._graph.options.clear()
            self._graph.options.update(self.graph_options())
            self._graph.update()

    # --- rendering ---------------------------------------------------------

    def render_mermaid(self) -> Any:
        """Render the Mermaid diagram; a node click shows its details."""
        ids = {node_id: name for name, node_id in self._node_ids().items()}
        ui.add_css(_MERMAID_TEMP_CSS)
        self._mermaid = ui.mermaid(
            self.mermaid_code(),
            config=MERMAID_CONFIG,
            on_node_click=lambda e: self._notify_node(ids.get(e.node_id, "")),
        ).classes("w-full flex justify-center")
        return self._mermaid

    def render_table(self) -> Any:
        """Render the task details table, statuses as coloured badges."""
        self._table = (
            ui.table(
                rows=self.rows(),
                row_key="id",
                columns=[
                    {"name": key, "label": label, "field": key, "align": "left"}
                    for key, label in (
                        ("task", "Task"),
                        ("inputs", "Inputs"),
                        ("output", "Output"),
                        ("level", "Level"),
                        ("status", "Status"),
                    )
                ],
            )
            .props("flat bordered dense")
            .classes("w-full")
        )
        self._table.add_slot("body-cell-status", _STATUS_SLOT)
        return self._table

    def render_interactive(self) -> Any:
        """Render the diagram above the details table."""
        with ui.column().classes("w-full gap-4") as column:
            self.render_mermaid()
            self.render_table()
        return column

    def _notify_node(self, task_name: str) -> None:
        row = next((r for r in self.rows() if r["id"] == task_name), None)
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
            style = self._node_style(data["id"])
            nodes.append(
                {
                    "name": data["id"],
                    "x": data["level"] * 240,
                    "y": index * 90,
                    "itemStyle": {
                        "color": style["fill"],
                        "borderColor": style["stroke"],
                        "borderWidth": 1.5,
                    },
                    "label": {
                        "formatter": short_name(data["id"]),
                        "color": style["color"],
                    },
                },
            )
        return {
            "tooltip": {},
            "series": [
                {
                    "type": "graph",
                    "layout": "none",
                    "roam": True,
                    "symbol": "roundRect",
                    "symbolSize": [150, 44],
                    "label": {"show": True, "fontSize": 14},
                    "edgeSymbol": ["none", "arrow"],
                    "edgeSymbolSize": [0, 10],
                    "lineStyle": {"color": "#94a3b8", "width": 1.5, "opacity": 1},
                    "data": nodes,
                    "links": [
                        {"source": e["data"]["source"], "target": e["data"]["target"]}
                        for e in elements["edges"]
                    ],
                },
            ],
        }

    def _node_style(self, name: str) -> dict[str, str]:
        """Fill, stroke and text colours of a task, from its status."""
        key = _status_key(self.status_data.get(name, "pending"))
        style = STATUS_STYLES.get(key, STATUS_STYLES["pending"])
        return dict(part.split(":", 1) for part in style.split(","))

    def render_graph(self) -> Any:
        """
        Render a zoomable, draggable graph of the DAG, one column per level.

        Drawn with ECharts, which NiceGUI bundles.
        """
        self._graph = ui.echart(self.graph_options()).classes("w-full h-64")
        return self._graph

    def render_with_cytoscape(self) -> Any:
        """Alias of :meth:`render_graph` (the graph is drawn with ECharts)."""
        return self.render_graph()

    def render_critical_path(self) -> Any:
        """Render the longest dependency chain of the DAG as chips."""
        path = DAGVisualizer.detect_critical_path(self._require_dag())
        with ui.row().classes("items-center gap-1") as row:
            for index, name in enumerate(path):
                if index:
                    ui.icon("arrow_forward").classes("text-slate-400")
                ui.chip(short_name(name)).props("outline color=indigo-6")
        return row

    def render_parallel_groups(self) -> Any:
        """Render the tasks that can run together, one row per level."""
        groups = DAGVisualizer.find_parallelizable_groups(self._require_dag())
        with ui.column().classes("gap-1") as column:
            for level, group in enumerate(groups):
                with ui.row().classes("items-center gap-2"):
                    ui.label(f"Level {level}").classes(
                        "text-xs font-medium text-slate-500 w-14",
                    )
                    for name in group:
                        ui.chip(short_name(name)).props("dense color=slate-2")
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


__all__ = [
    "MERMAID_CONFIG",
    "STATUS_STYLES",
    "DAGViewer",
    "LiveDAGPreview",
    "short_name",
    "view_dag",
]
