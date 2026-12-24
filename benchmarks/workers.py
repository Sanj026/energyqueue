"""Run with python -m benchmarks.workers /path/to/eqworker."""

import asyncio
import csv
import json
import math
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import redis

from benchmarks.isolated import server


async def python_drain(count):
    from broker.queue_manager import QueueManager
    from broker.redis_client import RedisClient
    from worker.worker import Worker

    db = RedisClient()
    await db.connect()
    queue = QueueManager(db)

    async def consume(idx):
        worker = Worker(str(idx), queue)
        samples = []
        while True:
            start = time.perf_counter()
            claim = await worker.delivery.claim()
            if claim is None:
                return samples
            await worker._execute_job(claim)
            samples.append(1000 * (time.perf_counter() - start))

    cpu = time.process_time()
    start = time.perf_counter()
    groups = await asyncio.gather(*(consume(i) for i in range(count)))
    samples = [x for group in groups for x in group]
    result = {
        "seconds": time.perf_counter() - start,
        "cpu": time.process_time() - cpu,
        "rss": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "samples": samples,
    }
    await db.disconnect()
    print(json.dumps(result))


def trial(binary, lang, workers, batch, n):
    with (
        tempfile.TemporaryDirectory(dir="/tmp") as directory,
        server(directory, persistent=False) as (sock, _),
    ):
        db = redis.Redis(unix_socket_path=sock, decode_responses=True)
        db.set("cache:carbon_intensity:GB", 100)
        jobs = {
            str(i): json.dumps(
                {
                    "id": str(i),
                    "type": "inference",
                    "priority": "MEDIUM",
                    "payload": {"batch_size": batch},
                }
            )
            for i in range(n)
        }
        db.lpush("queue:medium", *jobs.values())
        cmd = (
            [binary, "-workers", str(workers), "-drain"]
            if lang == "go"
            else [sys.executable, "-m", "benchmarks.workers", "--child", str(workers)]
        )
        env = dict(
            os.environ,
            REDIS_URL="unix://" + sock,
            GRID_ZONE="GB",
            CARBON_RUN_THRESHOLD="150",
            CARBON_THROTTLE_THRESHOLD="250",
            ENERGY_BUDGET_GRAMS="500",
        )
        stats = json.loads(subprocess.check_output(cmd, env=env, timeout=60))
        records = [json.loads(x) for x in db.lrange("jobs:completed", 0, -1)]
        samples = sorted(stats["samples"])
        assert len(samples) == len(records) == n and {
            r["job_id"] for r in records
        } == set(jobs)
        assert all(
            r["energy_kwh"] == batch * 0.001 and r["co2_grams"] == 0 for r in records
        )
        assert (
            db.zcard("eq:due")
            == db.llen("queue:medium")
            == db.llen("queue:dead_letter")
            == 0
        )
        db.close()
        return {
            "language": lang,
            "workers": workers,
            "batch": batch,
            "jobs": n,
            "jobs_s": n / stats["seconds"],
            "p95_ms": samples[math.ceil(n * 0.95) - 1],
            "p99_ms": samples[math.ceil(n * 0.99) - 1],
            "cpu_ms_job": stats["cpu"] * 1000 / n,
            "rss_mib": stats["rss"] / (1048576 if sys.platform == "darwin" else 1024),
        }


def main(binary):
    rows = []
    for batch, n in [(0, 2000), (1, 200)]:
        for workers in (1, 8, 32):
            for repeat in range(4):
                for language in ("go", "python") if repeat % 2 else ("python", "go"):
                    rows.append(
                        dict(
                            repeat=repeat, **trial(binary, language, workers, batch, n)
                        )
                    )
            for language in ("python", "go"):
                subset = [r for r in rows[-8:] if r["language"] == language]
                print(
                    batch,
                    workers,
                    language,
                    *[
                        round(statistics.median(x[k] for x in subset), 4)
                        for k in ("jobs_s", "p95_ms", "p99_ms", "cpu_ms_job", "rss_mib")
                    ],
                    flush=True,
                )
    with Path(__file__).with_name("workers.csv").open("w") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    if sys.argv[1] == "--child":
        asyncio.run(python_drain(int(sys.argv[2])))
    else:
        main(sys.argv[1])
