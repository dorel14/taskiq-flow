"""Regression tests for the visualization API security setup."""

import pytest
from fastapi.testclient import TestClient
from taskiq import InMemoryBroker

from taskiq_flow.api.core import PipelineVisualizationAPI
from taskiq_flow.config import TaskiqFlowConfig
from taskiq_flow.security import APIKeyAuthProvider, PipelineAuthorization

KEY = {"X-API-Key": "k"}


def _client(**limits: str) -> TestClient:
    config = TaskiqFlowConfig(
        require_https=False,
        api_keys={"k": {"role": "user", "pipeline_whitelist": ["p"]}},
    )
    api = PipelineVisualizationAPI(InMemoryBroker(), config=config)
    api.app.state.rate_limiter.default_limits.update(limits)
    return TestClient(api.app, raise_server_exceptions=False)


def test_requests_do_not_fail_with_500() -> None:
    """SlowAPIMiddleware needs app.state.limiter: every request was a 500."""
    assert _client().get("/pipelines", headers=KEY).status_code == 200


def test_rate_limit_is_enforced() -> None:
    """Per-endpoint limits used to be silently ignored."""
    client = _client(list_pipelines="2/minute")
    codes = [client.get("/pipelines", headers=KEY).status_code for _ in range(3)]
    assert codes == [200, 200, 429]


@pytest.mark.asyncio
async def test_api_key_role_is_usable_by_acls() -> None:
    """API keys declare "role"; ACLs read "roles"."""

    class _Request:
        headers = KEY

    user = await APIKeyAuthProvider({"k": {"role": "user"}}).verify(_Request())  # type: ignore[arg-type]
    assert user is not None
    assert PipelineAuthorization({"p": {"read": ["user"]}}).can_read("p", user)


def test_wildcard_acl_applies_to_every_pipeline() -> None:
    """An ACL set on "*" was never consulted."""
    authz = PipelineAuthorization({"*": {"read": ["admin"]}})
    assert authz.can_read("any", {"roles": ["admin"]})
    assert not authz.can_read("any", {"roles": ["user"]})


def test_dead_pipeline_options_warn() -> None:
    """Plain Pipeline ignores with_options(retries=, timeout=) and says so."""
    import warnings  # noqa: PLC0415

    from taskiq_flow import DataflowPipeline, Pipeline  # noqa: PLC0415

    with pytest.warns(DeprecationWarning, match="timeout"):
        Pipeline(InMemoryBroker()).with_options(timeout=30)
    # DataflowPipeline enforces them: no warning
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        DataflowPipeline(InMemoryBroker()).with_options(retries=2, timeout=30)
