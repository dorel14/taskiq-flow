"""Each event gets its own creation time."""

import time

from taskiq_flow.hooks.events import PipelineStartEvent


def test_event_timestamp_is_per_instance() -> None:
    first = PipelineStartEvent(pipeline_id="p")
    time.sleep(0.01)
    second = PipelineStartEvent(pipeline_id="p")
    assert second.timestamp > first.timestamp
