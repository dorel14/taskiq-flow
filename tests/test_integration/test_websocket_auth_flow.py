"""
Tests for WebSocket authentication and authorization.

The /ws/{pipeline_id} route is not covered by SecurityMiddleware (an HTTP
middleware never sees WebSocket connections), so the route checks the API
key and the pipeline ACL itself.
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from taskiq_flow.api.routes.websocket import router
from taskiq_flow.security import (
    APIKeyAuthProvider,
    Permission,
    PipelineAuthorization,
)


@pytest.fixture
def auth_provider() -> APIKeyAuthProvider:
    """Create an API key auth provider with test keys."""
    keys = {
        "admin-key": {
            "role": "admin",
            "pipeline_whitelist": ["*"],
            "permissions": ["read", "execute", "admin"],
        },
        "user-key": {
            "role": "user",
            "pipeline_whitelist": ["test-pipeline", "ws-pipeline"],
            "permissions": ["read", "execute"],
        },
        "readonly-key": {
            "role": "readonly",
            "pipeline_whitelist": ["readonly-pipeline"],
            "permissions": ["read"],
        },
        "no-ws-key": {
            "role": "user",
            "pipeline_whitelist": ["test-pipeline"],  # No WS pipeline
            "permissions": ["read", "execute"],
        },
    }
    return APIKeyAuthProvider(keys)


@pytest.fixture
def authorization() -> PipelineAuthorization:
    """Create pipeline authorization with test ACLs."""
    authz = PipelineAuthorization()
    # Admin can access all pipelines
    authz.set_acl("*", Permission.READ, ["admin"])
    authz.set_acl("*", Permission.EXECUTE, ["admin"])
    # User can read and execute specific pipelines
    authz.set_acl("test-pipeline", Permission.READ, ["user", "admin"])
    authz.set_acl("test-pipeline", Permission.EXECUTE, ["user", "admin"])
    authz.set_acl("ws-pipeline", Permission.READ, ["user", "admin"])
    authz.set_acl("ws-pipeline", Permission.EXECUTE, ["user", "admin"])
    # Read-only pipeline for readonly role
    authz.set_acl("readonly-pipeline", Permission.READ, ["readonly", "user", "admin"])
    return authz


@pytest.fixture
def client(
    auth_provider: APIKeyAuthProvider,
    authorization: PipelineAuthorization,
) -> TestClient:
    """App exposing the WebSocket router with security components in state."""
    app = FastAPI()
    app.state.auth_provider = auth_provider
    app.state.authorization = authorization
    app.include_router(router)
    return TestClient(app)


def _connects(client: TestClient, pipeline_id: str, key: str | None) -> bool:
    headers = {"X-API-Key": key} if key else {}
    try:
        with client.websocket_connect(f"/ws/{pipeline_id}", headers=headers) as ws:
            ws.send_text("ping")
    except WebSocketDisconnect:
        return False
    return True


def test_unauthenticated_ws_denied(client: TestClient) -> None:
    """No API key: the connection is closed."""
    assert not _connects(client, "ws-pipeline", None)


def test_invalid_api_key_ws_denied(client: TestClient) -> None:
    """Unknown API key: the connection is closed."""
    assert not _connects(client, "ws-pipeline", "wrong-key")


def test_valid_key_can_connect_ws(client: TestClient) -> None:
    """A role allowed to read the pipeline can subscribe."""
    assert _connects(client, "ws-pipeline", "user-key")


def test_role_without_read_acl_is_denied(client: TestClient) -> None:
    """Readonly has no READ ACL on ws-pipeline."""
    assert not _connects(client, "ws-pipeline", "readonly-key")


def test_wildcard_acl_grants_every_pipeline(client: TestClient) -> None:
    """The ACL set on "*" lets admin read a pipeline without its own ACL."""
    assert _connects(client, "other-pipeline", "admin-key")


def test_no_security_configured_is_denied() -> None:
    """Without auth components in app.state the route refuses (fail closed)."""
    app = FastAPI()
    app.include_router(router)
    assert not _connects(TestClient(app), "ws-pipeline", "user-key")
