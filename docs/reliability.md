# EnergyQueue worker recovery report

## Failure reproduced

With the old queue manager, a child process submitted a job and removed it with
`dequeue_any()`. The parent killed the child before worker metadata was written.
The isolated Redis server had zero keys. The supervisor had no payload to recover.

## Delivery contract

The Python worker uses broker/delivery.py with a single Redis primary.
The broker still exposes destructive dequeue helpers for compatibility.
Do not use them as reliable consumers or run old and new workers together.
Drain existing workers before rollout. Check existing delayed jobs and legacy
worker metadata separately. The new delivery code does not migrate those records.

| State | Event | Next state |
|---|---|---|
| Ready | Atomic claim in high, medium, low order | Leased |
| Leased | Owner renews before expiry | Leased for another 30 seconds |
| Leased | Worker disappears | Eligible for recovery on next poll after expiry |
| Leased | Scheduler defers low priority | Delayed for 300 seconds |
| Leased | Stop or other blocked decision | Delayed for one second |
| Leased | Explicit failure or handler exception | Delayed retry with exponential backoff and jitter |
| Leased | Fourth failure or unknown type | Dead letter |
| Leased | Valid success acknowledgement | Completed |
| Delayed | Due time reached | Ready on a subsequent poll |

Redis server time drives expiry. Polling recovers up to 64 due jobs per call.
The original JSON is kept intact. An increasing token identifies each attempt.
Only the current unexpired token can renew, defer, fail or commit a completion.
The successful transition writes completion metadata and energy accounting in
the same Redis script. The terminal marker suppresses replays for 24 hours.
No model predictions or arbitrary job outputs are stored by that transition.

## Local verification

Python 3.14, Redis 7.4.12, isolated Unix sockets, TCP disabled, AOF with
`appendfsync always`. All 39 tests passed with the stress test enabled.
Runtime and unraisable warnings were treated as errors. There were 1,377 other
warnings, mostly dependency deprecations. Ruff checked eight touched Python files.

- A child was killed immediately after claiming. A replacement ran the original
  inference job after expiry. The scheduler decision was fixed to RUN.
- Redis was killed after an SDK submission and claim. Reloading the same AOF
  recovered the in-flight ID with a higher token.
- Eight simultaneous claim calls yielded one winner. Expired and repeated
  acknowledgements did not double-count completions or budget consumption.
- Other checks covered lease renewal, retry exhaustion, scheduled deferral,
  handler exceptions, invalid job types and stopping after the current job.

### Stress result

Eight asynchronous consumers, 10,000 distinct synthetic jobs, 100 forced lease
expiries. All 10,000 submitted IDs appeared exactly once in the completion list.
The medium queue and due index were empty. The local consumption phase took
25.78 seconds, excluding submission. This measures the delivery path with
synthetic successful results. It excludes ML execution and carbon scheduling.
Forced expiries simulate abandonment by editing the lease score in test Redis.
They are separate from the real process-kill tests.

## Reproduce

Run from the repository root with the project dependencies and redis-server on
PATH. The test fixture creates and cleans up a separate Redis instance per test.
No application database is used. Without redis-server the integration tests skip.

```sh
redis-server --version
.venv/bin/python -m pytest -q tests/test_delivery.py -rs
EQ_STRESS=1 .venv/bin/python -m pytest tests -q -s -W error::RuntimeWarning -W error::pytest.PytestUnraisableExceptionWarning
```

## Boundaries

- Delivery can repeat. A worker can resume after its lease expires. External
  writes require a sink that enforces idempotency or rejects stale tokens.
- Recovery assumes workers keep polling and Redis retains accepted data.
  Worker crashes do not spend the explicit failure retry budget. A job that
  repeatedly crashes a process can keep returning.
- The test persistence settings do not change Docker Compose. Its mounted
  volume alone does not establish the same crash guarantees. No replication,
  managed failover, network partition, power-loss or Redis Cluster tests ran.
- Redis keys must keep their expected types. Reserve memory and avoid eviction.
  Scripts prevent interleaving but do not roll back earlier writes on runtime errors.
- A blocked event loop may miss renewals. No hard runtime limit is imposed.
  Strict priority can starve lower lanes. See the [subsequent scheduling report](scheduling.md) for optional admission limits and carbon replay.
