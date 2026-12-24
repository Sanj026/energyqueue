"""Cross-language checks against a private real Redis instance."""

import asyncio
import json
import os
import shutil
import tempfile
import time
from pathlib import Path

import pytest

from benchmarks.isolated import server
from broker.delivery import Delivery
from jobs.base_job import JobResult
from sdk.producer import EnergyQueue
from worker.worker import Worker

BINARY = os.getenv("EQ_GO_BIN")
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not BINARY or not shutil.which("redis-server"),
        reason="set EQ_GO_BIN and install redis-server",
    ),
]


@pytest.fixture
def socket_path():
    with (
        tempfile.TemporaryDirectory(dir="/tmp") as directory,
        server(directory) as (path, _),
    ):
        yield path


async def launch(path, *args):
    env = dict(
        os.environ,
        REDIS_URL="unix://" + path,
        GRID_ZONE="GB",
        ENERGY_BUDGET_GRAMS="500",
        EQ_DEFER_DEADLINE_JOBS="1",
        CARBON_RUN_THRESHOLD="150",
        CARBON_THROTTLE_THRESHOLD="250",
    )
    return await asyncio.create_subprocess_exec(
        str(Path(BINARY).resolve()), *args, env=env, stdout=asyncio.subprocess.PIPE
    )


async def drain(path, *args):
    child = await launch(path, "-drain", *args)
    try:
        data, _ = await asyncio.wait_for(child.communicate(), 6)
        assert child.returncode == 0
        return json.loads(data)
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()


async def test_python_to_go_and_stale_python_ack(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 100)
        jid = await sdk.submit("inference", {"batch_size": 2})
        delivery = Delivery(sdk._queue, 50)
        old = await delivery.claim()
        await asyncio.sleep(0.08)
        await drain(socket_path)
        assert not await delivery.complete(old, JobResult(jid, True))
        assert await db.llen("jobs:completed") == 1
        assert json.loads(await db.get("energy:" + jid))["energy_kwh"] == 0.002


async def wait_claim(db, jid):
    async with asyncio.timeout(3):
        while not await db.zscore("eq:due", jid):
            await asyncio.sleep(0.01)


async def test_killed_go_worker_recovered_by_python(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 100)
        jid = await sdk.submit("inference", {"batch_size": 50})
        child = await launch(socket_path, "-lease", "150ms")
        try:
            await wait_claim(db, jid)
            first = await db.zscore("eq:due", jid)
            await asyncio.sleep(0.21)
            assert await db.zscore("eq:due", jid) > first
        finally:
            if child.returncode is None:
                child.kill()
            await child.wait()
        await asyncio.sleep(0.2)
        worker = Worker("rescue", sdk._queue)
        claim = await worker.delivery.claim()
        assert claim.job["id"] == jid
        await worker._execute_job(claim)
        assert json.loads(await db.lindex("jobs:completed", 0))["job_id"] == jid
        assert await db.zcard("eq:due") == 0


async def test_go_leaves_python_work_and_respects_deferral(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 350)
        other = await sdk.submit("ml_training", {}, "high")
        delayed = await sdk.submit(
            "inference", {}, deadline_at=time.time() + 4000, estimated_seconds=2
        )
        urgent = await sdk.submit(
            "inference", {}, deadline_at=time.time() + 1, estimated_seconds=2
        )
        await drain(socket_path)
        assert json.loads(await db.lindex("jobs:completed", 0))["job_id"] == urgent
        assert await db.zscore("eq:due", delayed) > (time.time() + 290) * 1000
        assert (await Delivery(sdk._queue).claim()).job["id"] == other


async def test_go_retry_then_python_dead_letter(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 100)
        jid = await sdk.submit("inference", {"batch_size": "invalid"})
        await drain(socket_path)
        assert await db.hget("eq:job:" + jid, "failures") == "1"
        worker = Worker("retry", sdk._queue)
        for _ in range(3):
            await db.zadd("eq:due", {jid: 0})
            await worker._execute_job(await worker.delivery.claim())
        assert json.loads(await db.lindex("queue:dead_letter", 0))["id"] == jid
        assert await db.llen("jobs:completed") == 0


async def test_mixed_pool(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 100)
        expected = {await sdk.submit("inference", {}) for _ in range(100)}
        worker = Worker("py", sdk._queue)
        task = asyncio.create_task(drain(socket_path, "-workers", "2"))
        while claim := await worker.delivery.claim():
            await worker._execute_job(claim)
        go_count = len((await task)["samples"])
        assert 0 < go_count < 100
        rows = await db.lrange("jobs:completed", 0, -1)
        assert len(rows) == 100 and {json.loads(r)["job_id"] for r in rows} == expected
        assert await db.zcard("eq:due") == 0


async def test_sigterm_drains_current_job(socket_path):
    async with EnergyQueue("unix://" + socket_path) as sdk:
        db = await sdk._redis.get_client()
        await db.set("cache:carbon_intensity:GB", 100)
        first = await sdk.submit("inference", {"batch_size": 40})
        second = await sdk.submit("inference", {})
        child = await launch(socket_path)
        try:
            await wait_claim(db, first)
            await asyncio.sleep(0.05)
            child.terminate()
            assert await asyncio.wait_for(child.wait(), 4) == 0
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
        assert json.loads(await db.lindex("jobs:completed", 0))["job_id"] == first
        assert (await Delivery(sdk._queue).claim()).job["id"] == second
