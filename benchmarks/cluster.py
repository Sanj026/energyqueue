"""Local eq-lab only. Run from repository root with isolated KUBECONFIG."""

import csv
import json
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import redis

K = ["kubectl", "--context=kind-eq-lab", "-n", "eq-lab"]
D = ["docker", "compose", "-f", "deploy/compose.yaml"]
HERE = Path(__file__).parent


def run(*args):
    return subprocess.check_output(args, text=True, timeout=90).strip()


def scale(platform, py, go):
    if platform == "compose":
        run(*D, "up", "-d", "--wait", "--scale", f"python={py}", "--scale", f"go={go}")
        for name, count in (("python", py), ("go", go)):
            assert len(run(*D, "ps", "-q", name).splitlines()) == count
    else:
        for name, count in (("python", py), ("go", go)):
            run(*K, "scale", "deployment/" + name, f"--replicas={count}")
        end = time.monotonic() + 75
        while True:
            pods = json.loads(run(*K, "get", "pods", "-o", "json"))["items"]
            active = [p for p in pods if p["metadata"]["labels"]["app"] != "redis"]
            ready = [
                p["metadata"]["labels"]["app"]
                for p in active
                if any(
                    c["type"] == "Ready" and c["status"] == "True"
                    for c in p["status"].get("conditions", [])
                )
            ]
            if (
                len(active) == py + go
                and ready.count("python") == py
                and ready.count("go") == go
            ):
                break
            if time.monotonic() > end:
                raise TimeoutError("worker rollout")
            time.sleep(0.3)
    time.sleep(0.5)


@contextmanager
def connection(platform):
    forward = None
    try:
        if platform == "compose":
            addr = run(*D, "port", "redis", "6379")
        else:
            server = run(
                *K,
                "config",
                "view",
                "--minify",
                "-o",
                "jsonpath={.clusters[0].cluster.server}",
            )
            if not server.startswith("https://127.0.0.1:"):
                raise RuntimeError("Local kind-eq-lab cluster required")
            hpas = json.loads(run(*K, "get", "hpa", "-o", "json"))["items"]
            if any(
                h["spec"]["scaleTargetRef"]["name"] in ("go", "python") for h in hpas
            ):
                raise RuntimeError(
                    "Pause the worker autoscaler before manual scaling. See docs/keda-local.md"
                )
            forward = subprocess.Popen(
                [*K, "port-forward", "--address=127.0.0.1", "svc/redis", ":6379"],
                text=True,
                stdout=subprocess.PIPE,
            )
            addr = forward.stdout.readline().split()[2]
        assert addr.startswith("127.0.0.1:")
        with redis.Redis(
            host="127.0.0.1",
            port=int(addr.split(":")[1]),
            decode_responses=True,
            socket_timeout=5,
        ) as db:
            assert db.ping()
            db.setex("cache:carbon_intensity:GB", 1800, 100)
            yield db
    finally:
        if forward:
            forward.terminate()
            forward.wait(timeout=5)


def enqueue(db, count, batch):
    assert db.zcard("eq:due") == 0 and db.llen("queue:medium") == 0
    base = db.llen("jobs:completed")
    ids = [str(uuid.uuid4()) for _ in range(count)]
    raw = [
        json.dumps(
            {
                "id": i,
                "type": "inference",
                "priority": "MEDIUM",
                "payload": {"batch_size": batch},
            }
        )
        for i in ids
    ]
    with db.pipeline() as pipe:
        (s, us), _ = pipe.time().lpush("queue:medium", *raw).execute()
    return ids, base, s * 1000 + us // 1000


def verify(db, ids, base):
    rows = [json.loads(r) for r in db.lrange("jobs:completed", base, -1)]
    assert len(rows) == len(ids) and {r["job_id"] for r in rows} == set(ids)
    assert (
        db.llen("queue:medium")
        == db.zcard("eq:due")
        == db.llen("queue:dead_letter")
        == 0
    )
    with db.pipeline() as pipe:
        for jid in ids:
            pipe.pexpiretime("executed:" + jid)
        expiry = pipe.execute()
    assert min(expiry) > 0
    return sorted(x - 86400000 for x in expiry)


def pod(name):
    return run(
        *K,
        "get",
        "pods",
        "-l",
        "app=" + name,
        "-o",
        "jsonpath={.items[0].metadata.name}",
    )


def recovery(db, source, target):
    scale("kind", int(source == "python"), int(source == "go"))
    old = pod(source)
    ids, base, _ = enqueue(db, 1, 500)
    key = "eq:job:" + ids[0]
    start = time.monotonic()
    while not (token := db.hget(key, "token")):
        if time.monotonic() - start > 5:
            raise TimeoutError("claim")
        time.sleep(0.01)
    time.sleep(0.25)
    killed = time.monotonic()
    run(*K, "delete", "pod", old, "--force", "--grace-period=0", "--wait=false")
    run(*K, "rollout", "status", "deploy/" + source, "--timeout=20s")
    replacement = pod(source)
    assert replacement and replacement != old
    replaced = time.monotonic() - killed
    scale("kind", int(target == "python"), int(target == "go"))
    assert db.hget(key, "token") == token
    while (new := db.hget(key, "token")) == token:
        if time.monotonic() - killed > 45:
            raise TimeoutError("reclaim")
        time.sleep(0.03)
    assert int(new) > int(token)
    reclaimed = time.monotonic() - killed
    while db.llen("jobs:completed") == base:
        if time.monotonic() - killed > 52:
            raise TimeoutError("execution")
        time.sleep(0.03)
    verify(db, ids, base)
    return [
        source,
        target,
        old,
        replacement,
        ids[0],
        token,
        new,
        round(replaced, 3),
        round(reclaimed, 3),
        round(time.monotonic() - killed, 3),
    ]


def failover():
    with connection("kind") as db, (HERE / "pod-recovery.csv").open("w") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(
            [
                "source",
                "target",
                "deleted",
                "replacement",
                "job_id",
                "old_token",
                "new_token",
                "replacement_s",
                "reclaim_s",
                "complete_s",
            ]
        )
        try:
            for pair in [("go", "python"), ("python", "go")]:
                row = recovery(db, *pair)
                print(row, flush=True)
                writer.writerow(row)
                f.flush()
        finally:
            scale("kind", 1, 1)


def active_rate(times):
    """Measure the middle 80 percent of completions (timestamps in ms)."""
    low, high = len(times) // 10, len(times) * 9 // 10
    return round(1000 * (high - low) / (times[high] - times[low]), 2)


def benchmark(platform):
    if platform not in ("kind", "compose"):
        raise ValueError(platform)
    with connection(platform) as db, (HERE / f"{platform}-scaling.csv").open("w") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(
            [
                "python",
                "go",
                "repeat",
                "count",
                "seconds",
                "jobs_s",
                "burst_p95_ms",
                "active_jobs_s",
            ]
        )
        try:
            for py, go in [(1, 0), (2, 0), (4, 0), (0, 1), (0, 2), (0, 4), (2, 2)]:
                scale(platform, py, go)
                for repeat in range(3):
                    ids, base, submitted = enqueue(db, 240, 1)
                    end = time.monotonic() + 25
                    while db.llen("jobs:completed") < base + len(ids):
                        if time.monotonic() > end:
                            raise TimeoutError("burst")
                        time.sleep(0.04)
                    times = verify(db, ids, base)
                    seconds = (times[-1] - submitted) / 1000
                    row = [
                        py,
                        go,
                        repeat,
                        len(ids),
                        seconds,
                        round(len(ids) / seconds, 2),
                        times[227] - submitted,
                        active_rate(times),
                    ]
                    writer.writerow(row)
                    print(platform, *row, flush=True)
                    f.flush()
        finally:
            scale(platform, 1, 1)


if __name__ == "__main__":
    if sys.argv[1] == "recovery":
        failover()
    else:
        benchmark(sys.argv[1])
