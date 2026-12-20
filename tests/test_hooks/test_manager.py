"""Tests for hook manager."""

from unittest.mock import AsyncMock

import pytest

from taskiq_flow.hooks.events import PipelineStartEvent
from taskiq_flow.hooks.manager import HookManager


@pytest.fixture
def hook_manager() -> HookManager:
    """Create a hook manager instance."""
    return HookManager()


def test_hook_manager_creation() -> None:
    """Test HookManager creation."""
    manager = HookManager()
    assert manager._callbacks == {}
    assert manager._lock is not None


def test_register_callback(hook_manager: HookManager) -> None:
    """Test registering a callback."""

    def callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", callback)
    assert "PipelineStartEvent" in hook_manager._callbacks
    assert callback in hook_manager._callbacks["PipelineStartEvent"]


def test_register_async_callback(hook_manager: HookManager) -> None:
    """Test registering an async callback."""

    async def async_callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", async_callback)
    assert async_callback in hook_manager._callbacks["PipelineStartEvent"]


def test_unregister_callback(hook_manager: HookManager) -> None:
    """Test unregistering a callback."""

    def callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", callback)
    assert callback in hook_manager._callbacks["PipelineStartEvent"]

    hook_manager.unregister("PipelineStartEvent", callback)
    assert callback not in hook_manager._callbacks["PipelineStartEvent"]


def test_unregister_nonexistent_callback(hook_manager: HookManager) -> None:
    """Test unregistering a callback that doesn't exist."""

    def callback(event: object) -> None:
        pass

    def other_callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", callback)

    # Should not raise error
    hook_manager.unregister("PipelineStartEvent", other_callback)
    assert callback in hook_manager._callbacks["PipelineStartEvent"]


@pytest.mark.asyncio
async def test_dispatch_event(hook_manager: HookManager) -> None:
    """Test dispatching an event."""
    callback_mock = AsyncMock()
    hook_manager.register("PipelineStartEvent", callback_mock)

    event = PipelineStartEvent(pipeline_id="test_pipe")
    await hook_manager.dispatch(event)

    callback_mock.assert_called_once_with(event)


@pytest.mark.asyncio
async def test_dispatch_multiple_callbacks(hook_manager: HookManager) -> None:
    """Test dispatching to multiple callbacks."""
    callback1 = AsyncMock()
    callback2 = AsyncMock()

    hook_manager.register("PipelineStartEvent", callback1)
    hook_manager.register("PipelineStartEvent", callback2)

    event = PipelineStartEvent(pipeline_id="test_pipe")
    await hook_manager.dispatch(event)

    callback1.assert_called_once_with(event)
    callback2.assert_called_once_with(event)


@pytest.mark.asyncio
async def test_dispatch_no_callbacks(hook_manager: HookManager) -> None:
    """Test dispatching when no callbacks registered."""
    event = PipelineStartEvent(pipeline_id="test_pipe")

    # Should not raise error
    await hook_manager.dispatch(event)


@pytest.mark.asyncio
async def test_dispatch_failing_callback(hook_manager: HookManager) -> None:
    """Test dispatching when callback fails."""

    def failing_callback(event: object) -> None:
        raise ValueError("Callback failed")

    hook_manager.register("PipelineStartEvent", failing_callback)

    event = PipelineStartEvent(pipeline_id="test_pipe")

    # Should not raise error, should log exception
    await hook_manager.dispatch(event)


@pytest.mark.asyncio
async def test_dispatch_mixed_sync_async_callbacks(hook_manager: HookManager) -> None:
    """Test dispatching to mix of sync and async callbacks."""
    sync_callback = AsyncMock()  # Mock to make it awaitable

    async def async_callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", sync_callback)
    hook_manager.register("PipelineStartEvent", async_callback)

    event = PipelineStartEvent(pipeline_id="test_pipe")
    await hook_manager.dispatch(event)

    sync_callback.assert_called_once_with(event)


@pytest.mark.asyncio
async def test_dispatch_wrong_event_type(hook_manager: HookManager) -> None:
    """Test dispatching event with no matching callbacks."""
    callback_mock = AsyncMock()
    hook_manager.register("StepStartEvent", callback_mock)

    event = PipelineStartEvent(pipeline_id="test_pipe")
    await hook_manager.dispatch(event)

    # Should not call callback for different event type
    callback_mock.assert_not_called()


# --- B8 regressions: filters belong to their own callback ---------------------


@pytest.mark.asyncio
async def test_filter_only_applies_to_its_own_callback(
    hook_manager: HookManager,
) -> None:
    """A filter registered with one callback must not hide the event from others."""
    received: list[str] = []

    def filtered(event: object) -> None:
        received.append("filtered")

    def unfiltered(event: object) -> None:
        received.append("unfiltered")

    hook_manager.register(
        "PipelineStartEvent",
        filtered,
        filter_fn=lambda e: e.pipeline_id == "other",
    )
    hook_manager.register("PipelineStartEvent", unfiltered)

    await hook_manager.dispatch(PipelineStartEvent(pipeline_id="test_pipe"))
    assert received == ["unfiltered"]

    received.clear()
    await hook_manager.dispatch(PipelineStartEvent(pipeline_id="other"))
    assert sorted(received) == ["filtered", "unfiltered"]


@pytest.mark.asyncio
async def test_filter_does_not_block_transports(hook_manager: HookManager) -> None:
    """Transports still receive events that a callback filter rejects."""
    transport = AsyncMock()
    transport.transport_type = "mock"
    hook_manager.add_transport(transport)

    def callback(event: object) -> None:
        pass

    hook_manager.register(
        "PipelineStartEvent",
        callback,
        filter_fn=lambda e: False,
    )
    event = PipelineStartEvent(pipeline_id="test_pipe")
    await hook_manager.dispatch(event)

    transport.broadcast.assert_awaited_once_with(event)


def test_unregister_releases_strong_reference_and_filters(
    hook_manager: HookManager,
) -> None:
    """Unregister drops the strong reference and filters (no leak)."""

    def callback(event: object) -> None:
        pass

    hook_manager.register("PipelineStartEvent", callback, filter_fn=lambda e: True)
    hook_manager.unregister("PipelineStartEvent", callback)

    assert hook_manager._strong_refs["PipelineStartEvent"] == []
    assert hook_manager._event_filters["PipelineStartEvent"] == []
    assert hook_manager.get_callback_count("PipelineStartEvent") == 0


def test_old_hook_transport_name_still_works_with_deprecation() -> None:
    """hooks.manager.TransportMiddleware is a deprecated alias of HookTransport."""
    from taskiq_flow.hooks import manager  # noqa: PLC0415

    with pytest.warns(DeprecationWarning, match="HookTransport"):
        alias = manager.TransportMiddleware
    assert alias is manager.HookTransport
