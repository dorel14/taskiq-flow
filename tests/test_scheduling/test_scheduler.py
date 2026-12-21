# mypy: disable-error-code=no-untyped-def
"""Tests for pipeline scheduler."""

from unittest.mock import patch

import pytest
from taskiq import InMemoryBroker

from taskiq_flow.scheduling.scheduler import PipelineScheduler


@pytest.fixture
def broker():
    """Create a test broker."""
    return InMemoryBroker()


def test_pipeline_scheduler_creation(broker):
    """Test PipelineScheduler creation."""
    try:
        scheduler = PipelineScheduler(broker)
        assert scheduler.broker == broker
        assert scheduler.scheduler is not None
    except ImportError:
        pytest.skip("APScheduler not available")


def test_pipeline_scheduler_with_custom_scheduler(broker):
    """Test PipelineScheduler with custom scheduler."""
    try:
        from apscheduler.schedulers.asyncio import AsyncIOScheduler  # noqa: PLC0415

        custom_scheduler = AsyncIOScheduler()
        scheduler = PipelineScheduler(broker, scheduler=custom_scheduler)
        assert scheduler.scheduler == custom_scheduler
    except ImportError:
        pytest.skip("APScheduler not available")


def test_pipeline_scheduler_job_store_sqlite(broker):
    """Test configuring SQLite job store."""
    try:
        scheduler = PipelineScheduler(broker, job_store_url="sqlite:///./test.db")
        assert scheduler.scheduler is not None
    except ImportError:
        pytest.skip("APScheduler not available")


def test_pipeline_scheduler_job_store_unsupported(broker):
    """Test configuring unsupported job store."""
    try:
        with pytest.raises(ValueError, match="Unsupported job store URL"):
            PipelineScheduler(broker, job_store_url="unsupported://url")
    except ImportError:
        pytest.skip("APScheduler not available")


@pytest.mark.asyncio
async def test_pipeline_scheduler_list_jobs(broker):
    """Test listing jobs."""
    try:
        scheduler = PipelineScheduler(broker)
        jobs = scheduler.list_jobs()
        assert isinstance(jobs, list)
    except ImportError:
        pytest.skip("APScheduler not available")


@pytest.mark.asyncio
async def test_pipeline_scheduler_remove_job(broker):
    """Test removing a job."""
    try:
        scheduler = PipelineScheduler(broker)
        # Try to remove non-existent job
        result = await scheduler.remove_job("nonexistent")
        assert result is False
    except ImportError:
        pytest.skip("APScheduler not available")


@pytest.mark.asyncio
async def test_pipeline_scheduler_pause_resume_job(broker):
    """Test pausing and resuming a job."""
    try:
        scheduler = PipelineScheduler(broker)
        # Try operations on non-existent job
        paused = await scheduler.pause_job("nonexistent")
        assert paused is False

        resumed = await scheduler.resume_job("nonexistent")
        assert resumed is False
    except ImportError:
        pytest.skip("APScheduler not available")


def test_pipeline_scheduler_import_error():
    """Test that ImportError is raised when APScheduler not available."""
    # The import happens at module level, so we need to patch the
    # AsyncIOScheduler in the scheduler module itself
    with (
        patch("taskiq_flow.scheduling.scheduler.AsyncIOScheduler", None),
        patch("taskiq_flow.scheduling.scheduler.CronTrigger", None),
        patch("taskiq_flow.scheduling.scheduler.DateTrigger", None),
        patch("taskiq_flow.scheduling.scheduler.IntervalTrigger", None),
        pytest.raises(ImportError),
    ):
        PipelineScheduler(InMemoryBroker())


@pytest.mark.asyncio
async def test_run_pipeline_logs_enqueue_not_completion(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """B9: kiq() only enqueues, so the log must not claim completion."""
    import logging  # noqa: PLC0415
    from types import SimpleNamespace  # noqa: PLC0415

    from taskiq_flow.scheduling.scheduler import _run_pipeline  # noqa: PLC0415

    async def kiq(*args: object, **kwargs: object) -> str:
        return "task-handle"

    pipeline = SimpleNamespace(pipeline_id="nightly", kiq=kiq)

    with caplog.at_level(logging.INFO, logger="taskiq_flow.scheduling.scheduler"):
        result = await _run_pipeline(pipeline, (), {})  # type: ignore[arg-type]

    assert result == "task-handle"
    assert "Scheduled pipeline enqueued: nightly" in caplog.text
    assert "completed" not in caplog.text


class TestRedisJobStore:
    """redis:// job store URLs are supported (was NotImplementedError)."""

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("redis://:pw@h:6380/3", ("Connection", {"host": "h", "db": 3})),
            ("rediss://h:6380/0", ("SSLConnection", {"host": "h", "port": 6380})),
            ("unix:///tmp/r.sock?db=2", ("UnixDomainSocketConnection", {"db": 2})),
        ],
    )
    def test_url_is_translated_to_connection_args(self, url, expected):
        """The URL is turned into the kwargs RedisJobStore passes to Redis()."""
        pytest.importorskip("apscheduler")
        pytest.importorskip("redis")
        from taskiq_flow.scheduling.scheduler import (  # noqa: PLC0415
            _create_redis_job_store,
        )

        connection_class, expected_kwargs = expected
        pool = _create_redis_job_store(url).redis.connection_pool
        assert pool.connection_class.__name__ == connection_class
        for key, value in expected_kwargs.items():
            assert pool.connection_kwargs[key] == value

    def test_scheduler_uses_redis_job_store(self, broker, redis_test_url):
        """PipelineScheduler accepts a redis:// job store URL."""
        pytest.importorskip("apscheduler")
        pytest.importorskip("redis")
        from apscheduler.jobstores.redis import RedisJobStore  # noqa: PLC0415

        scheduler = PipelineScheduler(broker, job_store_url=redis_test_url)
        assert isinstance(scheduler.scheduler._jobstores["default"], RedisJobStore)
