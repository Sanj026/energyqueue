"""Measure a fixed burst inside the isolated benchmark network."""

import sys
import time

import redis

from benchmarks.autoscale import percentile
from benchmarks.cluster import enqueue, verify


def run(pool):
    db = redis.Redis(host="redis", decode_responses=True, socket_timeout=3)
    for trial in range(1, 4):
        ids, base, start = enqueue(db, 100, 5)
        # Cold-starting the worker image on a fresh GitHub runner can take
        # longer than the local two-second warm-up. Keep the benchmark
        # bounded while allowing the container to initialise.
        deadline = time.monotonic() + 120
        while db.llen("jobs:completed") < base + len(ids):
            if time.monotonic() > deadline:
                raise TimeoutError(pool)
            time.sleep(0.05)
        elapsed = [(t - start) / 1000 for t in verify(db, ids, base)]
        print(
            f"{pool},{trial},{len(ids)},{elapsed[-1]:.3f},"
            f"{len(ids) / elapsed[-1]:.2f},{percentile(elapsed):.3f}",
            flush=True,
        )


if __name__ == "__main__":
    run(sys.argv[1])
