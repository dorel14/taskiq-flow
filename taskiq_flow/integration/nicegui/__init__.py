"""
NiceGUI integration for taskiq-flow.

``MermaidGenerator`` works without NiceGUI. ``DAGViewer``, ``LiveDAGPreview``
and ``view_dag`` need the ``nicegui`` extra and are imported on first use.
"""

from typing import Any

from taskiq_flow.visualization.mermaid import MermaidGenerator

_VIEWER_NAMES = {"DAGViewer", "LiveDAGPreview", "view_dag", "STATUS_STYLES"}


def __getattr__(name: str) -> Any:
    if name in _VIEWER_NAMES:
        from taskiq_flow.integration.nicegui import dag_viewer  # noqa: PLC0415

        return getattr(dag_viewer, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "STATUS_STYLES",
    "DAGViewer",
    "LiveDAGPreview",
    "MermaidGenerator",
    "view_dag",
]
