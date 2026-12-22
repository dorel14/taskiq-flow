"""Pipeline.with_tracking accepts the manager positionally, as the docs show."""

from typing import Any

from taskiq import InMemoryBroker

from taskiq_flow import Pipeline, PipelineTrackingManager
from taskiq_flow.tracking import InMemoryPipelineStorage


def test_with_tracking_positional_manager() -> None:
    tracking = PipelineTrackingManager(InMemoryPipelineStorage())
    pipeline: Pipeline[Any, Any] = Pipeline(InMemoryBroker()).with_tracking(tracking)
    assert pipeline.tracking_enabled is True
    assert pipeline.tracking_manager is tracking


def test_with_tracking_keyword_and_bool_unchanged() -> None:
    tracking = PipelineTrackingManager(InMemoryPipelineStorage())
    pipeline: Pipeline[Any, Any] = Pipeline(InMemoryBroker()).with_tracking(
        manager=tracking,
    )
    assert pipeline.tracking_enabled is True
    assert pipeline.tracking_manager is tracking
    assert Pipeline(InMemoryBroker()).with_tracking(False).tracking_enabled is False
