"""Real Redis tests. Always start an isolated server with TCP disabled."""

import asyncio
import json
import os
import shutil
import sys
import tempfile
import time
from unittest.mock import patch

import pytest
import redis.asyncio as redis

from benchmarks.isolated import server
from broker.delivery import Delivery
from broker.queue_manager import QueueManager
from broker.redis_client import RedisClient
from jobs.base_job import JobResult
from jobs.dead_letter import DEAD_LETTER_KEY, MAX_RETRIES
from scheduler.energy_budget import BUDGET_KEY
from worker.worker import Worker

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not shutil.which("redis-server"), reason="install redis-server"),
]


@pytest.fixture
def socket_path():
    with (
        tempfile.TemporaryDirectory(dir="/tmp") as directory,
        server(directory) as (path, _),
    ):
        yield path


async def test_redis_restart_with_aof():
    from sdk.producer import EnergyQueue

    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        with server(directory) as (path, proc):
            async with EnergyQueue("unix://" + path) as sdk:
                jid = await sdk.submit("inference", {"batch_size": 1}, "high")
                assert (await sdk.queue_depths())["high"] == 1
                original = await Delivery(sdk._queue, 250).claim()
                assert original.job["id"] == jid
            proc.kill()
            proc.wait(timeout=5)
        await asyncio.sleep(0.3)
        with server(directory) as (path, _):
            queue = connect(path)
            async with queue.redis.client:
                replacement = await Delivery(queue).claim()
                assert replacement.job == original.job
                assert replacement.token > original.token


def connect(path):
    wrapper = RedisClient()
    wrapper.client = redis.Redis(unix_socket_path=path, decode_responses=True)
    return QueueManager(wrapper)


async def test_process_death_after_claim(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        jid = await queue.enqueue(job_type="inference", payload={})
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            """
import asyncio, sys
from broker.delivery import Delivery
from broker.queue_manager import QueueManager
from broker.redis_client import RedisClient
from redis.asyncio import Redis

async def run():
    wrapper = RedisClient()
    wrapper.client = Redis(unix_socket_path=sys.argv[1], decode_responses=True)
    claim = await Delivery(QueueManager(wrapper), 250).claim()
    print(claim.job["id"], flush=True)
    await asyncio.sleep(60)
asyncio.run(run())
""",
            socket_path,
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            assert (
                await asyncio.wait_for(child.stdout.readline(), 4)
            ).decode().strip() == jid
        finally:
            if child.returncode is None:
                child.kill()
            await child.wait()
        await asyncio.sleep(0.3)
        replacement = Worker("replacement", queue)
        with patch("worker.worker.Scheduler.decide", return_value="RUN"):
            claim = await replacement.delivery.claim()
            assert claim.job["id"] == jid
            await replacement._execute_job(claim)
        assert json.loads(await client.lindex("jobs:completed", 0))["job_id"] == jid
        assert not await client.zcard("eq:due")


async def test_concurrent_claim_expiry_and_duplicate_ack(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        jid = await queue.enqueue(job_type="inference", payload={"big": 2**60 + 1})
        delivery = Delivery(queue)
        claims = await asyncio.gather(*(delivery.claim() for _ in range(8)))
        (old,) = [c for c in claims if c]
        await client.zadd("eq:due", {jid: 0})
        assert not await delivery.renew(old)
        new = await delivery.claim()
        assert new.token > old.token
        assert new.job["payload"] == old.job["payload"]
        result = JobResult(jid, True, co2_grams=2)
        assert not await delivery.complete(old, result)
        assert not await delivery.fail(old, "late")
        assert await delivery.complete(new, result)
        assert not await delivery.complete(new, result)
        await client.lpush("queue:medium", json.dumps(new.job))
        assert await delivery.claim() is None
        assert await client.llen("jobs:completed") == 1
        assert float(await client.get(BUDGET_KEY)) == 2


async def test_retries_and_dead_letter(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        jid = await queue.enqueue(job_type="inference", payload={})
        delivery = Delivery(queue)
        for attempt in range(MAX_RETRIES + 1):
            claim = await delivery.claim()
            assert await delivery.fail(claim, "failure")
            assert await delivery.claim() is None
            if attempt < MAX_RETRIES:
                assert await client.zscore("eq:due", jid)
                await client.zadd("eq:due", {jid: 0})
        assert await client.llen(DEAD_LETTER_KEY) == 1
        assert json.loads(await client.lindex(DEAD_LETTER_KEY, 0))["id"] == jid
        assert not await client.llen("jobs:completed")


async def test_deferral_survives_worker_exit(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        jid = await queue.enqueue(job_type="inference", payload={})
        delivery = Delivery(queue)
        claim = await delivery.claim()
        assert await delivery.delay(claim, 300)
        assert not await delivery.renew(claim)
        assert await delivery.claim() is None
        await client.zadd("eq:due", {jid: 0})
        assert (await Delivery(queue).claim()).job == claim.job


async def test_renewal_during_long_job(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        await queue.enqueue(job_type="inference", payload={"batch_size": 45})
        worker = Worker("slow", queue)
        worker.delivery = Delivery(queue, 200)
        with patch("worker.worker.Scheduler.decide", return_value="RUN"):
            await worker._execute_job(await worker.delivery.claim())
        assert await client.llen("jobs:completed") == 1


@pytest.mark.skipif(not os.getenv("EQ_STRESS"), reason="opt in with EQ_STRESS=1")
async def test_replay_10000(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        delivery = Delivery(queue)
        submitted = set()
        for _ in range(100):
            submitted.update(
                await asyncio.gather(
                    *(
                        queue.enqueue(job_type="inference", payload={})
                        for _ in range(100)
                    )
                )
            )
        assert len(submitted) == 10000
        targets = set(sorted(submitted)[::100])
        abandoned = set()
        start = time.monotonic()

        async def consume():
            while claim := await delivery.claim():
                jid = claim.job["id"]
                if jid in targets and jid not in abandoned:
                    abandoned.add(jid)
                    # Simulate abandonment and advance only this lease to expiry.
                    await client.zadd("eq:due", {jid: 0})
                    continue
                assert await delivery.complete(claim, JobResult(jid, True))

        await asyncio.gather(*(consume() for _ in range(8)))
        records = await client.lrange("jobs:completed", 0, -1)
        print(
            f"abandoned={len(abandoned)} completed={len(records)} seconds={time.monotonic() - start:.2f}"
        )
        assert abandoned == targets
        assert len(records) == 10000
        assert {json.loads(x)["job_id"] for x in records} == submitted
        assert await client.zcard("eq:due") == 0
        assert await client.llen("queue:medium") == 0


async def test_worker_loop_drains_current_job_on_stop(socket_path):
    queue = connect(socket_path)
    async with queue.redis.client as client:
        jid = await queue.enqueue(job_type="inference", payload={})
        second = await queue.enqueue(job_type="inference", payload={})
        worker = Worker("drain", queue)

        async def stop_after_claim(job, **kwargs):
            await worker.stop()
            return "RUN"

        with patch("worker.worker.Scheduler.decide", side_effect=stop_after_claim):
            await asyncio.wait_for(worker.start(), timeout=3)
        assert json.loads(await client.lindex("jobs:completed", 0))["job_id"] == jid
        assert (await worker.delivery.claim()).job["id"] == second


async def test_atomic_capacity_across_lanes_leases_and_delays(socket_path):
    from broker.queue_manager import QueueFullError
    from sdk.producer import EnergyQueue

    async with EnergyQueue("unix://" + socket_path, max_pending=8) as sdk:
        outcomes = await asyncio.gather(
            *(
                sdk.submit("inference", {}, ("high", "medium", "low")[i % 3])
                for i in range(100)
            ),
            return_exceptions=True,
        )
        assert sum(isinstance(x, QueueFullError) for x in outcomes) == 92
        assert sum(isinstance(x, str) for x in outcomes) == 8
        delivery = Delivery(sdk._queue)
        first, second = await delivery.claim(), await delivery.claim()
        assert first.pending == second.pending == 8
        assert await delivery.delay(first, 300)
        with pytest.raises(QueueFullError):
            await sdk.submit("inference", {})
        assert await delivery.complete(second, JobResult(second.job["id"], True))
        assert await sdk.submit("inference", {})


async def test_deadline_order_window_and_legacy_barrier(socket_path):
    from broker.delivery import DEADLINE_WINDOW
    from sdk.producer import EnergyQueue

    async with EnergyQueue("unix://" + socket_path) as sdk:

        async def submit(seconds):
            return await sdk.submit(
                "inference", {}, deadline_at=seconds, estimated_seconds=5
            )

        ids = [await submit(1000 - i) for i in range(DEADLINE_WINDOW)]
        urgent = await submit(1)
        legacy = await sdk.submit("inference", {})
        last = await submit(2)
        delivery = Delivery(sdk._queue)
        order = [(await delivery.claim()).job["id"] for _ in range(len(ids) + 3)]
        assert order == [ids[-1], urgent, *reversed(ids[:-1]), legacy, last]


async def test_worker_defers_flexible_deadline_and_runs_urgent(socket_path):
    from sdk.producer import EnergyQueue

    async with EnergyQueue("unix://" + socket_path) as sdk:
        worker = Worker("deadline", sdk._queue)
        now = time.time()
        slow = await sdk.submit(
            "inference", {}, deadline_at=now + 7200, estimated_seconds=10
        )
        fast = await sdk.submit(
            "inference", {}, deadline_at=now + 5, estimated_seconds=10
        )
        with patch("worker.worker.CarbonClient.get_carbon_intensity", return_value=350):
            await worker._execute_job(await worker.delivery.claim())
            await worker._execute_job(await worker.delivery.claim())
        client = await sdk._redis.get_client()
        assert json.loads(await client.lindex("jobs:completed", 0))["job_id"] == fast
        assert await client.zscore("eq:due", slow) >= (now + 299) * 1000


async def test_python_inference_container_preserves_unsupported_jobs(
    socket_path, monkeypatch
):
    import worker.worker as module

    monkeypatch.setattr(module, "INFERENCE_ONLY", True)
    queue = connect(socket_path)
    async with queue.redis.client:
        jid = await queue.enqueue(job_type="ml_training", payload={})
        assert await Worker("inference", queue).delivery.claim() is None
        assert (await Delivery(queue).claim()).job["id"] == jid
