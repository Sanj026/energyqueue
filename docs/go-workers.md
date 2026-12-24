# Go and Python workers

Keep Python for training and image processing. Use Go as an optional consumer
of the existing simulated inference job. For this workload at 32 consumers,
the median gain was 8%. The larger 2.15× gain was specific to a zero-delay
queue benchmark. Neither test runs an actual neural network.

## Running locally

Use Go 1.26+ on macOS or Linux, Redis 7 and the project Python environment.
From the repository root, point REDIS_URL at the same standalone Redis as
Python. Go reads exported variables directly and does not read .env.

```sh
go build -o /tmp/eqworker ./cmd/eqworker
REDIS_URL=redis://localhost:6379 /tmp/eqworker -workers 8 -lease 30s
```

Submit through the existing Python SDK. Use a JSON object for payload and
nonnegative integers for batch_size and input_size. The handler simulates
10 ms per batch item and reports estimated kWh using the Python formula.
Only completion metadata is persisted. A signal (SIGINT or SIGTERM) stops
new polling and lets claimed work finish. If a process dies, Redis retains
the claim until expiry. Deploy Python and Go together when changing Lua.

Both implementations load the same files in broker/lua. Go embeds them at
build time. Redis checks ownership on renewal, retry, delay and completion.
A Go consumer leaves an unsupported selected job in place and tries the next
lane. A Python consumer must drain these jobs or they can block inference
behind them. Keep a Python worker or dedicated cache updater available.

Match GRID_ZONE, ENERGY_BUDGET_GRAMS, CARBON_RUN_THRESHOLD,
CARBON_THROTTLE_THRESHOLD and EQ_DEFER_DEADLINE_JOBS across processes.
Go reads cached carbon intensity and uses 200 g/kWh if missing. Only Python
fetches new readings. The delay policies are implemented separately. The Go
worker targets the current defaults of 8 jobs per deadline window, 3 retries,
20 history samples and a 50 g history threshold. Update both when tuning.

## Paired measurements

| Simulated work | Consumers | Python jobs/s | Go jobs/s | Go change | Python p95 ms | Go p95 ms |
|---|---:|---:|---:|---:|---:|---:|
| 0 ms | 1 | 1,344 | 2,458 | +82.9% | 0.79 | 0.45 |
| 0 ms | 8 | 6,148 | 8,529 | +38.7% | 1.43 | 1.01 |
| 0 ms | 32 | 8,352 | 17,929 | +114.7% | 4.08 | 1.99 |
| 10 ms | 1 | 73.1 | 76.8 | +5.0% | 14.78 | 13.81 |
| 10 ms | 8 | 604.2 | 598.5 | −0.9% | 14.38 | 14.15 |
| 10 ms | 32 | 1,993 | 2,152 | +8.0% | 15.12 | 14.20 |

Medians of four runs per configuration, alternating execution order on
macOS arm64, Python 3.14, Go 1.27.5 and Redis 7.4.12. One worker process
per trial. Each receives an identical preloaded medium-priority queue with
2,000 jobs for batch zero or 200 for batch one. All 52,800 completions across
48 trials reconciled with submitted IDs. Each trial also checked energy fields,
empty ready and due queues and no dead letters. A private Unix socket, disabled
persistence, and cached 100 g/kWh isolate worker overhead. Persistence was
enabled separately for recovery tests. No cloud or live grid calls.

Timing starts after connection and imports. It includes consumer creation,
claim, budget and carbon checks, renewal, mock work, acknowledgement and the
final empty poll. Latencies run from the claim request through acknowledgement,
excluding wait in the preloaded queue. Python uses the existing worker's
execution path with a drain loop. Go uses -drain, a bounded test mode that
retains timings and exits when no eligible work is ready. Redis CPU is excluded.

At 32 consumers with a 10 ms delay, worker CPU time per job was 0.132 ms
for Python and 0.153 ms for Go. Median process peak RSS was 294.2 MiB versus
20.1 MiB. Python imports the full job registry including PyTorch, whereas Go
only supports simulated inference. These are process footprints of these builds.
The trials do not isolate language runtime memory or establish general speedups.

## Reproduce

```sh
go vet ./...
go test -race ./...
go build -race -o /tmp/eqrace ./cmd/eqworker
GORACE=atexit_sleep_ms=0 EQ_GO_BIN=/tmp/eqrace .venv/bin/python -m pytest -q tests/test_interop.py
go build -o /tmp/eqworker ./cmd/eqworker
EQ_STRESS=1 EQ_GO_BIN=/tmp/eqworker .venv/bin/python -m pytest -q tests
.venv/bin/python -m benchmarks.workers /tmp/eqworker
```

Ensure redis-server is on PATH. The benchmark regenerates
[workers.csv](../benchmarks/workers.csv) with throughput, p95, p99, CPU
and peak RSS. The six interoperability tests cover takeover in both directions,
late acknowledgement rejection, mixed consumption, scheduling and capability
filtering, shared retry state through dead-lettering and graceful termination.
