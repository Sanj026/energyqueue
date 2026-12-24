# EnergyQueue scheduling experiment

For latency-sensitive jobs, use bounded earliest-deadline-first (EDF) with
`EQ_DEFER_DEADLINE_JOBS=0`. Enable carbon deferral only for flexible work.
In replay the carbon policy reduced moderate-load emissions by 194 g over
14,280 jobs, at a cost of 57 extra minutes of p95 queue wait compared with FIFO.

## Use the SDK

```python
import time
from broker.queue_manager import QueueFullError
from sdk.producer import EnergyQueue

async def submit_batch():
    async with EnergyQueue(max_pending=32) as queue:
        try:
            return await queue.submit(
                "inference", {"batch_size": 32}, priority="medium",
                deadline_at=time.time() + 7200, estimated_seconds=1,
            )
        except QueueFullError:
            return None  # Caller retains the request and can retry with backoff.
```

Set the same positive EQ_MAX_PENDING on **all** producers or pass max_pending.
Zero (default) leaves admission uncapped. A Redis script counts the three ready
lists and the leased/delayed index atomically with submission. Full queues reject
before accepting work. Direct Redis writes and uncapped producers bypass the cap.
Queue depths in the SDK report ready jobs only.

Deadlines are soft UTC Unix timestamps in seconds. Supply a positive runtime
estimate in seconds alongside each deadline. Keep machines' clocks synchronised.
Existing jobs without these fields keep their legacy behaviour. Priority lanes
still take precedence. Within each lane the claim script picks the earliest
deadline among up to eight oldest consecutive deadline jobs, with FIFO ties.
A legacy job forms a barrier. Jobs outside the window can still miss deadlines.

At the default settings, medium and low priority deadline jobs may wait another
five minutes at intensities of at least 150 g CO₂/kWh. The delay must fit inside
one hour since submission and leave a margin of 15 minutes or 20% of runtime,
whichever is greater. At eight pending jobs or more, carbon waiting stops.
These are heuristics for this experiment. High priority bypasses carbon delay.
The existing exhausted-budget stop still takes precedence. A deadline never
cancels a running job. The one-hour bound applies only to voluntary deferral.

## Held-out replay

Each row aggregates 20 paired trials. Wait is pooled submission-to-start time
among completed jobs. Misses exclude rejections. On-time counts use the same
offered population within each load level.

| Load | Cap | Policy | Completed | Rejected | Late | On time | Peak pending | p95 wait (min) | Modelled kg CO₂ |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| Moderate | 32 | FIFO | 14280 | 0 | 80 | 14200 | 9 | 3 | 85.9610 |
| Moderate | 32 | EDF | 14280 | 0 | 52 | 14228 | 9 | 3 | 85.9621 |
| Moderate | 32 | EDF + carbon | 14280 | 0 | 68 | 14212 | 13 | 60 | 85.7667 |
| Heavy | None | FIFO | 39944 | 0 | 38116 | 1828 | 474 | 1639 | 222.3955 |
| Heavy | None | EDF | 39944 | 0 | 38212 | 1732 | 473 | 1638 | 222.5112 |
| Heavy | None | EDF + carbon | 39944 | 0 | 38249 | 1695 | 478 | 1641 | 222.4498 |
| Heavy | 32 | FIFO | 31260 | 8684 | 18488 | 12772 | 32 | 116 | 183.9564 |
| Heavy | 32 | EDF | 31236 | 8708 | 18168 | 13068 | 32 | 213 | 184.3328 |
| Heavy | 32 | EDF + carbon | 31204 | 8740 | 18172 | 13032 | 32 | 213 | 184.1152 |

Moderate results were identical with no cap. EDF + carbon emitted less than
FIFO in 19 of 20 moderate trials. The heavy capped policies accepted different
jobs, so their absolute CO₂ totals cannot establish a carbon benefit.
Rejection is final in this experiment. Client retries could change the outcome.

## Reproduction and limits

From the repository root, with default thresholds, run

```sh
.venv/bin/python -m benchmarks.replay
.venv/bin/python -m pytest tests -q -rs
```

The [replay](../benchmarks/replay.py) models four non-preemptive workers at
one-minute resolution. Every job is medium priority. Arrival probability per
minute is 0.12 or 0.34 for four days, followed by draining. Durations are
uniformly drawn from 5, 10, 15, 20 and 25 minutes. Estimates have ±20% noise
before rounding. Deadlines allow 5, 30, 60, 120 or 240 minutes beyond runtime.
Power is 80, 160 or 240 W while running. Multiply each minute of energy by the
corresponding grid intensity. Idle power, Redis, network and startup costs are
excluded. No exhausted budget, worker failures or forecasts are simulated.
The decision uses the current half-hour's historical intensity as a proxy for a
live reading. Actual availability and caching delays may differ.

The [NESO GB Carbon Intensity API](https://carbon-intensity.github.io/api-definitions/)
supplied the national half-hourly actual field for the 6th through 12th UTC of
each selected month in 2025. Example [February query](https://api.carbonintensity.org.uk/intensity/2025-02-06T00:00Z/2025-02-13T00:00Z).
Each CSV includes 336 intervals per week, excluding the preceding interval.
January, April, July and October with seeds 0–4 informed policy design.
February, May, August and November with seeds 5–9 were reserved for validation.
The same five workloads repeat across four traces. These are illustrative
paired comparisons, not independent production samples.

The first slack-only policy missed 612 moderate deadlines against FIFO's 88
in development. Adding load and time limits reduced misses to 202. Adding
bounded EDF reduced them to 64. See [all runs](../benchmarks/summary.txt)
and [validation rows](../benchmarks/validation.csv). The replay shares the
worker delay function and mirrors the Redis ordering and cap. Redis integration
tests separately exercise the scripts, concurrent admission and a real worker.
