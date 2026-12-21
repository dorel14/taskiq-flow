"""Parameters that are accepted but ignored must warn when used."""

import pytest

from taskiq_flow.dataflow.dag import DAG
from taskiq_flow.visualization.mermaid import MermaidGenerator


def test_mermaid_include_status_warns() -> None:
    with pytest.warns(DeprecationWarning, match="include_status"):
        MermaidGenerator(DAG()).to_mermaid_interactive(include_status=True)


def test_prometheus_include_defaults_warns() -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("prometheus_client")
    exporters = pytest.importorskip("taskiq_flow.metrics.exporters.prometheus")

    with pytest.warns(DeprecationWarning, match="include_defaults"):
        exporters.get_metrics_endpoint(include_defaults=True)
