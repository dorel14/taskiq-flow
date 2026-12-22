"""Names moved behind lazy imports stay importable from their historical paths."""

import pytest


def test_label_based_scheduler_from_pipeline() -> None:
    """taskiq_flow.pipeline re-exports LabelBasedScheduler lazily."""
    pytest.importorskip("apscheduler")
    from taskiq_flow.pipeline import LabelBasedScheduler  # noqa: PLC0415
    from taskiq_flow.scheduling.scheduler import (  # noqa: PLC0415
        LabelBasedScheduler as Original,
    )

    assert LabelBasedScheduler is Original


def test_pipeline_scheduler_from_package() -> None:
    """taskiq_flow re-exports PipelineScheduler lazily."""
    pytest.importorskip("apscheduler")
    from taskiq_flow import PipelineScheduler  # noqa: PLC0415

    assert PipelineScheduler.__name__ == "PipelineScheduler"


def test_sqlite_adapter_from_storage() -> None:
    """taskiq_flow.storage re-exports SQLiteStorageAdapter lazily."""
    pytest.importorskip("sqlalchemy")
    from taskiq_flow.storage import SQLiteStorageAdapter  # noqa: PLC0415

    assert SQLiteStorageAdapter.__name__ == "SQLiteStorageAdapter"


def test_unknown_attribute_still_raises() -> None:
    """The module __getattr__ does not swallow typos."""
    import taskiq_flow.pipeline as pipeline_module  # noqa: PLC0415

    with pytest.raises(AttributeError):
        _ = pipeline_module.DoesNotExist  # type: ignore[attr-defined]


def test_metrics_reexports_collector_and_middleware() -> None:
    """taskiq_flow.metrics re-exports MetricsCollector and MetricsMiddleware lazily."""
    from taskiq_flow.metrics import MetricsCollector, MetricsMiddleware  # noqa: PLC0415
    from taskiq_flow.metrics.collector import (  # noqa: PLC0415
        MetricsCollector as Collector,
    )
    from taskiq_flow.metrics.middleware import (  # noqa: PLC0415
        MetricsMiddleware as Middleware,
    )

    assert MetricsCollector is Collector
    assert MetricsMiddleware is Middleware


def test_nicegui_package_imports() -> None:
    """taskiq_flow.integration.nicegui imported a module that does not exist."""
    from taskiq_flow.integration.nicegui import MermaidGenerator  # noqa: PLC0415
    from taskiq_flow.visualization.mermaid import (  # noqa: PLC0415
        MermaidGenerator as Original,
    )

    assert MermaidGenerator is Original
