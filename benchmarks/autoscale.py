"""Paired wall-clock trials against dedicated local namespaces only."""

import argparse
import csv
import json
import math
import subprocess
import time
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path

import redis

ROOT = Path(__file__).parent
K = ["kubectl", "--context=kind-eq-lab"]
ARMS = ("small", "large", "planned", "auto")
LANES = ("high", "medium", "low")
WINDOW = 90


def kubectl(*args):
    return subprocess.check_output([*K, *args], text=True, timeout=10).strip()


@contextmanager
def client(arm):
    proc = subprocess.Popen(
        [
            *K,
            "-n",
            "eq-trial-" + arm,
            "port-forward",
            "--address=127.0.0.1",
            "svc/redis",
            ":6379",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline()
        if not line.startswith("Forwarding from 127.0.0.1:"):
            raise RuntimeError(line)
        with redis.Redis(
            host="127.0.0.1",
            port=int(line.split()[2].split(":")[1]),
            decode_responses=True,
            socket_timeout=4,
        ) as db:
            db.setex("cache:carbon_intensity:GB", 1800, 100)
            yield db
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def replicas(arms):
    result = {arm: 0 for arm in arms}
    for item in json.loads(kubectl("get", "deploy", "-A", "-o", "json"))["items"]:
        meta = item["metadata"]
        arm = meta["namespace"].removeprefix("eq-trial-")
        if arm in arms and meta["name"] in ("python", "go"):
            result[arm] += item["status"].get("readyReplicas", 0)
    return result


def arrivals(t):
    if t == 5:
        return 80
    if 20 <= t < 40:
        return 18
    return 2 if t < 45 else 0


def percentile(values):
    return sorted(values)[math.ceil(len(values) * 0.95) - 1]


def report(db, base, submitted):
    rows = [json.loads(r) for r in db.lrange("jobs:completed", base, -1)]
    assert len(rows) == len(submitted) and {r["job_id"] for r in rows} == set(submitted)
    assert db.zcard("eq:due") == db.llen("queue:dead_letter") == 0
    assert all(db.llen("queue:" + lane) == 0 for lane in LANES)
    with db.pipeline() as p:
        for r in rows:
            p.pexpiretime("executed:" + r["job_id"])
        stamps = p.execute()
    latency = [
        (stamp - 86400000 - submitted[r["job_id"]]) / 1000
        for stamp, r in zip(stamps, rows, strict=True)
    ]
    assert min(latency) > 0
    delay = [max(0, s - r["duration"]) for s, r in zip(latency, rows, strict=True)]
    return [
        len(rows),
        round(percentile(latency), 3),
        round(percentile(delay), 3),
        round(max(latency), 3),
        sum(x > 5 for x in latency),
    ]


def trial(dbs, repeat, trace, summary):
    end = time.monotonic() + 75
    while replicas(dbs) != {arm: 6 if arm == "large" else 2 for arm in dbs}:
        if time.monotonic() > end:
            raise RuntimeError("Expected steady initial replica counts")
        time.sleep(1)
    offsets = {arm: db.llen("jobs:completed") for arm, db in dbs.items()}
    submitted = {arm: {} for arm in dbs}
    start = time.monotonic()
    for t in range(WINDOW):
        time.sleep(max(0, start + t - time.monotonic()))
        if "planned" in dbs and t in (2, 45):
            kubectl(
                "-n",
                "eq-trial-planned",
                "scale",
                "deploy/go",
                "--replicas=" + ("5" if t == 2 else "1"),
            )
        count = arrivals(t)
        entries = []
        for i in range(count):
            lane = LANES[(i + t) % 3]
            jid = str(uuid.uuid4())
            entries.append(
                (
                    lane,
                    jid,
                    json.dumps(
                        {
                            "id": jid,
                            "type": "inference",
                            "priority": lane.upper(),
                            "payload": {"batch_size": 25},
                        }
                    ),
                )
            )
        for arm, db in dbs.items():
            with db.pipeline() as p:
                p.time()
                for lane, _, raw in entries:
                    p.lpush("queue:" + lane, raw)
                for lane in LANES:
                    p.llen("queue:" + lane)
                p.llen("jobs:completed")
                p.zcard("eq:due")
                response = p.execute()
            sec, us = response[0]
            for _, jid, _ in entries:
                submitted[arm][jid] = sec * 1000 + us // 1000
            trace[arm].append(
                [
                    repeat,
                    arm,
                    t,
                    count,
                    *response[-5:-2],
                    response[-2] - offsets[arm],
                    response[-1],
                ]
            )
        ready = replicas(dbs)
        for arm in dbs:
            trace[arm][-1].extend([ready[arm], round(time.monotonic() - start, 3)])
        if t % 10 == 0:
            print(
                repeat,
                t,
                ready,
                "KEDA backlog",
                sum(trace["auto" if "auto" in dbs else "stable"][-1][4:7]),
                flush=True,
            )
    time.sleep(max(0, start + WINDOW - time.monotonic()))
    for arm, db in dbs.items():
        samples = trace[arm][-WINDOW:]
        counts = [s[-2] for s in samples]
        row = [
            repeat,
            arm,
            *report(db, offsets[arm], submitted[arm]),
            sum(counts),
            max(counts),
            max(sum(s[4:7]) for s in samples),
        ]
        summary.append(row)
        print(row, flush=True)


def write(name, header, rows):
    with (ROOT / name).open("w") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(header.split())
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--stable",
        action="store_true",
        help="Run only the 45-second scale-down experiment",
    )
    stable = parser.parse_args().stable
    arms = ("stable",) if stable else ARMS
    prefix = "stable" if stable else "autoscale"
    if not kubectl(
        "config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}"
    ).startswith("https://127.0.0.1:"):
        raise RuntimeError("Local kind-eq-lab required")
    trace = {arm: [] for arm in arms}
    summary = []
    with ExitStack() as stack:
        dbs = {arm: stack.enter_context(client(arm)) for arm in arms}
        for repeat in range(1, 4):
            if repeat > 1:
                time.sleep(5)
            trial(dbs, repeat, trace, summary)
            write(
                prefix + "-trace.csv",
                "trial arm second offered high medium low completed in_flight ready observed_s",
                [row for group in trace.values() for row in group],
            )
            write(
                prefix + "-results.csv",
                "trial arm completed p95_s p95_delay_s max_s over_5s ready_seconds peak_ready peak_queued",
                summary,
            )


if __name__ == "__main__":
    main()
