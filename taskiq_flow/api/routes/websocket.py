"""
WebSocket routes for real-time pipeline events.

This module provides FastAPI WebSocket endpoints for real-time
pipeline event streaming with authentication and authorization.

Author: SoniqueBay Team
Version: 1.0.2
"""

import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, WebSocket, status

from taskiq_flow.integration.websocket.fastapi_ws import (
    fastapi_websocket_endpoint,
    get_fastapi_ws_manager,
)
from taskiq_flow.security.dependencies import get_current_user

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/ws", tags=["websocket"])


@router.websocket("/{pipeline_id}")
async def websocket_endpoint(
    websocket: WebSocket,
    pipeline_id: str,
) -> None:
    """
    WebSocket endpoint for real-time pipeline events.

    Connect to stream pipeline events in real-time.
    Requires authentication (API key or JWT) and authorization
    (user must have read access to the pipeline).

    Args:
        websocket: The WebSocket connection
        pipeline_id: The pipeline ID to subscribe to

    Example:
        ```javascript
        const ws = new WebSocket("ws://localhost:8000/ws/my_pipeline");
        ws.onmessage = function(event) {
            console.log("Pipeline event:", JSON.parse(event.data));
        };
        ```

    """
    # HTTP middlewares (SecurityMiddleware) do not see WebSocket connections:
    # authenticate and authorize here, and refuse when security is not set up.
    state = websocket.app.state
    auth_provider = getattr(state, "auth_provider", None)
    authorization = getattr(state, "authorization", None)
    user = None
    if auth_provider is not None and authorization is not None:
        try:
            user = await auth_provider.verify(websocket)
        except HTTPException:
            user = None
        except Exception:
            # Fail closed: a broken custom provider must not let the socket through
            logger.exception("WebSocket auth provider failed")
            user = None
    if (
        user is None
        or authorization is None
        or not authorization.can_read(pipeline_id, user)
    ):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    manager = get_fastapi_ws_manager()
    await fastapi_websocket_endpoint(websocket, pipeline_id, manager)


@router.get("/clients/{pipeline_id}")
async def get_clients(
    pipeline_id: str,
    user: dict[str, Any] = Depends(get_current_user),  # noqa: B008
) -> dict[str, Any]:
    """
    Get the number of clients subscribed to a pipeline.

    Args:
        pipeline_id: The pipeline ID
        user: Authenticated user (injected)

    Returns:
        Dictionary with client count

    """
    manager = get_fastapi_ws_manager()
    return {
        "pipeline_id": pipeline_id,
        "client_count": manager.get_client_count(pipeline_id),
    }


@router.get("/pipelines")
async def list_pipelines(
    user: dict[str, Any] = Depends(get_current_user),  # noqa: B008
) -> dict[str, Any]:
    """
    List all pipelines with active WebSocket subscriptions.

    Args:
        user: Authenticated user (injected)

    Returns:
        Dictionary with list of pipeline IDs

    """
    manager = get_fastapi_ws_manager()
    return {"pipelines": manager.get_channel_ids()}


__all__ = ["router"]
