# Local worker scaling and recovery

**10,080 simulated inference jobs across 42 bursts.** Each burst produced
exactly 240 distinct matching completion records. There were no residual
ready jobs, leases, or dead letters. Two additional pod-loss cases completed
once each. These results describe Redis completion records only.

## Scaling

Medians of three trials. Rates are jobs per second. Burst p95 is in seconds
from simultaneous submission to completion, including time waiting in the queue.

| Platform | Python | Go | End-to-end rate | Active rate | Burst p95 |
|---|---:|---:|---:|---:|---:|
| Compose | 1 | 0 | 55.31 | 71.24 | 4.170 |
| Compose | 2 | 0 | 95.96 | 155.72 | 2.416 |
| Compose | 4 | 0 | 138.81 | 294.93 | 1.691 |
| Compose | 0 | 1 | 60.12 | 78.66 | 3.847 |
| Compose | 0 | 2 | 98.72 | 160.40 | 2.356 |
| Compose | 0 | 4 | 140.93 | 328.77 | 1.664 |
| Compose | 2 | 2 | 141.93 | 324.87 | 1.652 |
| Kubernetes | 1 | 0 | 58.88 | 76.59 | 3.911 |
| Kubernetes | 2 | 0 | 93.82 | 143.71 | 2.472 |
| Kubernetes | 4 | 0 | 137.61 | 305.73 | 1.703 |
| Kubernetes | 0 | 1 | 60.88 | 77.89 | 3.785 |
| Kubernetes | 0 | 2 | 98.77 | 157.64 | 2.359 |
| Kubernetes | 0 | 4 | 140.52 | 314.75 | 1.668 |
| Kubernetes | 2 | 2 | 143.80 | 329.90 | 1.631 |

In Kubernetes, four replicas versus one gave 2.34× burst throughput for
Python and 2.31× for Go. The active rates grew by 3.99× and 4.04× respectively.
Active rate uses 192 intervals from the 25th through the 217th completion
in each burst. A one-second empty-queue poll can dominate short bursts.
A separate experiment varying polling would be needed to quantify its effect.
No consistent advantage for one orchestrator can be inferred from three runs.

## Forced pod loss

| Deleted worker | Recovery worker | Replacement observed | New claim | Completion |
|---|---|---:|---:|---:|
| Go | Python | 0.894 s | 30.513 s | 35.533 s |
| Python | Go | 1.353 s | 30.369 s | 35.375 s |

Each test began with one source worker and one simulated five-second job.
After observing ownership for 250 ms, the harness force-deleted its pod.
It observed a new pod name after checking rollout status, then scaled the
source to zero and the other language to one before the original lease expired.
The new worker received a higher fencing token. All times start at the delete
request. Pod observation does not measure application readiness. The 30-second
lease dominated recovery. This intentional cross-language handoff includes
manual scaling. No node, Redis, or network failure was injected.

## Setup and limitations

One ARM64 Docker Desktop host, Docker Engine 29.2.1, kind 0.33.0 with a single
Kubernetes 1.37.0 node and Redis 7.4.8. Each environment had its own Redis
with persistence disabled. Redis in Kubernetes has a 1 CPU quota. Compose Redis
has no explicit quota. Each worker ran one consumer with a 0.5 CPU ceiling and
256 MiB memory. All jobs used the same 10 ms simulated inference delay and
cached carbon intensity of 100 g/kWh. No model training or real inference ran.
These are manual scaling tests. The earlier native benchmark timed a preloaded
drain loop and varied in-process concurrency, so it is not a matched control.

The first Kubernetes deployment raced Redis startup. Both workers restarted
once. The revised manifests added a Redis PING init container. The final
worker pods each reported zero restarts. The active rates were computed
after the run from retained terminal timestamps. Their last-to-p95 intervals
matched all 42 original burst records. The harness now writes both rates.

[Runbook](local-deployment.md) · [Compose trials](../benchmarks/compose-scaling.csv) · [Kubernetes trials](../benchmarks/kind-scaling.csv) · [Recovery IDs and tokens](../benchmarks/pod-recovery.csv)
