# Can reactive scaling handle a burst?

Pre-scaling worked best for this predictable burst among the variable pools.
For unknown arrivals, the lab uses a 45-second scale-down window to reduce
early scale-in. It used 34% fewer median ready-worker-seconds than six fixed
workers but took 2.7 times as long at p95 as the scheduled pool.

| Policy | Median p95 (s) | Trial p95 range (s) | Median ready-worker-seconds | Jobs over 5 s / 1,464 |
|---|---:|---:|---:|---:|
| Two fixed | 31.280 | 31.070–31.466 | 180 | 893 |
| Six fixed | 3.427 | 2.791–3.439 | 540 | 0 |
| Scheduled manually | 3.479 | 3.453–3.499 | 348 | 0 |
| KEDA 15 s | 15.450 | 9.126–16.227 | 296 | 413 |
| KEDA 45 s | 9.295 | 6.006–17.318 | 356 | 355 |

All 7,320 submitted IDs matched completion records exactly once within their
respective pools. No leases, waiting jobs or dead letters remained at trial end.
All 1,350 samples balanced arrivals against queued, leased and completed jobs.

The 15-second policy reduced capacity during sustained load in trials 1 and 2.
The 45-second policy avoided both mid-load reductions but still reacted late
in trial 3. Six workers first appeared at second 35, 30 seconds after the
burst. The queue peaked at 164 and 255 jobs exceeded five seconds in that
trial alone. A longer scale-down window cannot guarantee fast scale-up.
For predictable peaks and a five-second objective, schedule capacity ahead.

![Ready workers and pending jobs by trial](../benchmarks/autoscale.svg)

## Experiment

Each policy ran three 90-second trials on a single local kind node with its own
Redis and one Python worker. Go provided the remaining capacity. The scripted
manual baseline requested five Go replicas at second 2 and one at second 45.
It knew the burst was coming. KEDA used only the combined high, medium and low
ready queues, targeting eight entries per Go replica with one to five replicas.
The two KEDA variants differ in their scale-down stabilisation window.

Each trial offered 488 simulated inference jobs across all priorities.
Starting at two jobs per second, the driver sent 80 at second 5 and 18 per
second during seconds 20–39. Arrivals stopped at second 45. Each job simulated
about 250 ms of work with a cached grid intensity. The four original pools
ran concurrently. The 45-second follow-up started separately and partly
overlapped those runs. Shared resources and timing relative to HPA polling
can affect these results. Three repetitions cannot isolate the effect of
the window alone.

Completion time runs from the Redis submission timestamp to the completion
marker timestamp inferred from its 24-hour expiry. Each trial uses nearest-rank
p95. The five-second threshold is a reporting choice, independent of scheduler
deadlines. Ready-worker-seconds sum one-second samples of ready Python and Go
replicas including idle time. This proxy excludes startup, termination, Redis
and controller overhead. It cannot establish money, energy or carbon saved.

[Reproduce the experiment](keda-local.md) · [Original trials](../benchmarks/autoscale-results.csv) ·
[Follow-up](../benchmarks/stable-results.csv) · [Original traces](../benchmarks/autoscale-trace.csv) ·
[Follow-up traces](../benchmarks/stable-trace.csv)
