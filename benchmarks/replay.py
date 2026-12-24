"""Deterministic discrete-event replay. Time unit is one minute."""

import csv
import heapq
import math
import random
from collections import deque
from dataclasses import dataclass
from pathlib import Path

from broker.delivery import DEADLINE_WINDOW
from scheduler.scheduler import CARBON_RUN_THRESHOLD, RECHECK_SECONDS, deadline_delay

ROOT = Path(__file__).parent
WORKERS = 4
HORIZON = 4 * 1440


@dataclass(frozen=True)
class Job:
    arrival: int
    length: int
    estimate: int
    deadline: int
    watts: int


def workload(seed, probability):
    rng = random.Random(seed)
    jobs = []
    for minute in range(HORIZON):
        if rng.random() < probability:
            length = rng.choice((5, 10, 15, 20, 25))
            estimate = max(1, round(length * rng.uniform(0.8, 1.2)))
            slack = rng.choice((5, 30, 60, 120, 240))
            jobs.append(
                Job(
                    minute,
                    length,
                    estimate,
                    minute + length + slack,
                    rng.choice((80, 160, 240)),
                )
            )
    return jobs


def replay(jobs, trace, policy, cap):
    arrivals = deque(enumerate(jobs))
    ready, delayed, busy = deque(), [], []
    rejected = missed = peak = i = 0
    waits = []
    grams = kwh = 0.0
    completed = set()
    while arrivals or ready or delayed or busy:
        while busy and busy[0][0] <= i:
            _, uid = heapq.heappop(busy)
            assert uid not in completed
            completed.add(uid)
        while delayed and delayed[0][0] <= i:
            _, uid = heapq.heappop(delayed)
            ready.append(uid)
        while arrivals and arrivals[0][1].arrival == i:
            uid, _ = arrivals.popleft()
            if cap and len(ready) + len(delayed) + len(busy) >= cap:
                rejected += 1
            else:
                ready.append(uid)
        peak = max(peak, len(ready) + len(delayed) + len(busy))
        while ready and len(busy) < WORKERS:
            if policy in ("fifo", "initial", "guarded"):
                uid = ready.popleft()
            else:
                idx = min(
                    range(min(len(ready), DEADLINE_WINDOW)),
                    key=lambda x: jobs[ready[x]].deadline,
                )
                uid = ready[idx]
                del ready[idx]
            job = jobs[uid]
            if policy == "initial":
                slack = (job.deadline - i - job.estimate) * 60
                if trace[
                    i // 30
                ] >= CARBON_RUN_THRESHOLD and slack >= RECHECK_SECONDS + max(
                    2, job.estimate * 6
                ):
                    heapq.heappush(delayed, (i + RECHECK_SECONDS // 60, uid))
                    continue
            if policy in ("deadline", "guarded"):
                delay = deadline_delay(
                    {
                        "priority": "MEDIUM",
                        "submitted_at": job.arrival * 60,
                        "deadline_at": job.deadline * 60,
                        "estimated_seconds": job.estimate * 60,
                    },
                    trace[i // 30],
                    i * 60,
                    1 + len(ready) + len(busy) + len(delayed),
                )
                if delay:
                    heapq.heappush(delayed, (i + delay // 60, uid))
                    continue
            end = i + job.length
            heapq.heappush(busy, (end, uid))
            waits.append(i - job.arrival)
            missed += end > job.deadline
            # Only the evaluator sees subsequent intensity readings.
            kwh += job.watts * job.length / 60000
            grams += sum(trace[t // 30] for t in range(i, end)) * job.watts / 60000
        i += 1
    assert len(completed) + rejected == len(jobs)
    assert not cap or peak <= cap
    return {
        "offered": len(jobs),
        "completed": len(completed),
        "rejected": rejected,
        "missed": missed,
        "on_time": len(completed) - missed,
        "peak": peak,
        "kg": grams / 1000,
        "kwh": kwh,
    }, waits


def main(dataset, output, seeds, policies=("fifo", "edf", "deadline")):
    if CARBON_RUN_THRESHOLD != 150 or RECHECK_SECONDS != 300:
        raise ValueError(
            "Replay requires the default 150 g/kWh threshold and 300s recheck"
        )
    traces = {}
    with (ROOT / dataset).open() as f:
        for row in csv.DictReader(f):
            traces.setdefault(row["utc"][:7], []).append(int(row["g_co2_per_kwh"]))
    rows = []
    for load, rate in [("moderate", 0.12), ("heavy", 0.34)]:
        for cap in (0, 32):
            for policy in policies:
                all_waits = []
                group = []
                for month, trace in traces.items():
                    assert len(trace) == 336
                    for seed in seeds:
                        result, waits = replay(workload(seed, rate), trace, policy, cap)
                        rows.append(
                            dict(
                                load=load,
                                cap=cap,
                                policy=policy,
                                month=month,
                                seed=seed,
                                **result,
                            )
                        )
                        group.append(result)
                        all_waits.extend(waits)
                totals = {key: sum(r[key] for r in group) for key in group[0]}
                p95 = sorted(all_waits)[math.ceil(0.95 * len(all_waits)) - 1]
                print(
                    load,
                    cap,
                    policy,
                    totals["offered"],
                    totals["completed"],
                    totals["rejected"],
                    totals["missed"],
                    totals["on_time"],
                    max(r["peak"] for r in group),
                    p95,
                    round(totals["kg"], 4),
                    round(totals["kwh"], 3),
                )
    with (ROOT / output).open("w") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    print(
        "load cap policy offered completed rejected missed on_time peak p95_min kg kWh"
    )
    for earlier in ("initial", "guarded"):
        main("gb_2025.csv", earlier + ".csv", range(5), ("fifo", earlier))
    main("gb_2025.csv", "results.csv", range(5))
    print("Held out")
    main("holdout.csv", "validation.csv", range(5, 10))
