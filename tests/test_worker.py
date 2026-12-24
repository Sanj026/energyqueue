import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from broker.delivery import Claim
from jobs.base_job import JobResult
from scheduler.scheduler import SchedulingDecision as Decision
from worker.worker import Worker


@pytest.fixture
def worker():
    instance = Worker("test-1", MagicMock())
    instance.delivery = AsyncMock(lease_ms=30000)
    return instance


@pytest.fixture
def claim():
    return Claim(
        {"id": "job-1", "type": "fake", "payload": {}, "priority": "MEDIUM"}, 1
    )


@pytest.fixture
def job():
    fake = MagicMock(job_id="job-1")
    fake.execute = AsyncMock(return_value=JobResult("job-1", True))
    with patch("worker.worker.JOB_REGISTRY", {"fake": MagicMock(return_value=fake)}):
        yield fake


@pytest.mark.asyncio
async def test_worker_stops_when_running_false(worker):
    async def stop():
        await worker.stop()

    worker.delivery.claim.side_effect = stop
    with patch("worker.worker.asyncio.sleep", new_callable=AsyncMock):
        await asyncio.wait_for(worker.start(), timeout=1)
    assert not worker.running


@pytest.mark.asyncio
async def test_unknown_job_type_handled_gracefully(worker, claim, caplog):
    await worker._execute_job(claim)
    assert "Unknown job type" in caplog.text
    worker.delivery.fail.assert_awaited_once_with(
        claim, "Unknown job type", retry=False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("decision", [Decision.RUN, Decision.THROTTLE])
async def test_successful_job_logs_completion(worker, claim, job, decision, caplog):
    with (
        patch("worker.worker.Scheduler.decide", return_value=decision),
        caplog.at_level(logging.INFO),
    ):
        await worker._execute_job(claim)
    job.execute.assert_awaited_once()
    worker.delivery.complete.assert_awaited_once_with(claim, job.execute.return_value)
    assert "completed" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("raises", [True, False])
async def test_failed_job_logs_error(worker, claim, job, raises, caplog):
    if raises:
        job.execute.side_effect = ValueError("boom")
    else:
        job.execute.return_value = JobResult("job-1", False, error="boom")
    with patch("worker.worker.Scheduler.decide", return_value=Decision.RUN):
        await worker._execute_job(claim)
    worker.delivery.fail.assert_awaited_once_with(
        claim, "ValueError" if raises else "boom"
    )
    worker.delivery.complete.assert_not_awaited()
    assert "boom" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "decision,priority,seconds",
    [
        (Decision.STOP, "MEDIUM", 1),
        (Decision.DEFER, "LOW", 300),
        (Decision.THROTTLE, "LOW", 1),
    ],
)
async def test_delay_without_execution(worker, claim, job, decision, priority, seconds):
    claim.job["priority"] = priority
    with patch("worker.worker.Scheduler.decide", return_value=decision):
        await worker._execute_job(claim)
    worker.delivery.delay.assert_awaited_once_with(claim, seconds)
    job.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_expired_during_scheduling(worker, claim, job):
    worker.delivery.renew.return_value = False
    with patch("worker.worker.Scheduler.decide", return_value=Decision.RUN):
        await worker._execute_job(claim)
    job.execute.assert_not_awaited()
