# EnergyQueue

[![CI](https://github.com/Sanj026/energyqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/Sanj026/energyqueue/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Go](https://img.shields.io/badge/Go-worker-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Redis](https://img.shields.io/badge/Redis-delivery%20backend-DC382D?logo=redis&logoColor=white)](https://redis.io/)

EnergyQueue is a carbon-aware distributed task queue for ML workloads. It combines deadline-aware scheduling, reliable Redis delivery, Python and Go workers, local Kubernetes/KEDA experiments, and production-style observability in one reproducible project.

## Demo

The generated demo shows the operator experience: queue activity, worker failure, lease expiry, replacement, recovery and CI evidence.

![EnergyQueue observability demo](docs/energyqueue-observability-demo.gif)

<video controls width="100%" src="https://github.com/Sanj026/energyqueue/raw/refs/heads/main/docs/energyqueue-observability-screen.mp4">
  Your browser can play the demo video from the link below.
</video>

[Watch or download the generated MP4 demo](docs/energyqueue-observability-demo.mp4) · [Watch the screen-recorded playback](docs/energyqueue-observability-screen.mp4) · [Run the local demo yourself](scripts/demo_observability.sh)

The generated video is based on a verified local run. The screen-recorded playback shows that demo running locally; neither represents a production deployment.

## What is implemented

| Area | Evidence |
| --- | --- |
| Reliable delivery | Redis leases, retries, fencing tokens, stale-write rejection and dead-letter handling |
| Scheduling | Carbon-aware RUN / DEFER / THROTTLE / STOP decisions, job deadlines and FIFO replay comparison |
| Backpressure | Atomic pending-job admission limits across priority lanes |
| Worker interoperability | Python and Go workers share the same Redis claim/completion contract |
| Autoscaling | Local Kubernetes manifests and KEDA backlog-driven scaling trials |
| Observability | Prometheus metrics, Grafana dashboard, alert rules and OpenTelemetry traces |
| Infrastructure | Terraform-based disposable AWS benchmark with manual-only dispatch |
| Verification | Python tests, Go tests/vet/race checks, container trials and Terraform validation in CI |

## Measured evidence

The latest local observability run produced:

- 30/30 jobs completed in the initial workload
- 30 OpenTelemetry spans received by the collector
- Worker killed during a second burst, then restarted after the five-second lease window
- 50/50 total jobs completed after recovery
- Queue depth: 0 across high, medium and low lanes
- Jobs in flight: 0

The latest GitHub Actions run passed all three jobs: `test`, `containers` and `infrastructure`.

Benchmark claims use simulated inference unless a report explicitly says otherwise. Carbon values are modelled estimates on local machines, not direct power-meter readings.

## Architecture

```text
Producer SDK ──┐
               ├── Redis priority lanes ── leased delivery ── Python workers
Scheduler  ────┘              │                    └──────── Go workers
                              │
                    metrics exporter ── Prometheus ── Grafana
                              └──────── OpenTelemetry Collector
```

- `sdk/` exposes the producer API, including priorities, deadlines and admission limits.
- `broker/` owns Redis queues, leases, retries, fencing and dead letters.
- `scheduler/` combines carbon intensity, energy budget, priority and deadline slack.
- `worker/` contains the Python worker and shared observability hooks.
- `cmd/eqworker/` contains the Go worker using the same completion protocol.
- `metrics.py`, `prometheus.yml`, `grafana/` and `otel-collector-config.yaml` provide local observability.
- `deploy/` contains Docker/Kubernetes/KEDA/AWS deployment assets.
- `benchmarks/` contains reproducible worker, replay and autoscaling experiments.
- `docs/` contains reliability, scheduling, deployment and benchmark reports.

## Quick start

```bash
git clone https://github.com/Sanj026/energyqueue.git
cd energyqueue
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Run the local observability demo. It starts an isolated Redis, Prometheus, Grafana and OpenTelemetry stack, runs the failure drill, then removes only its own containers and volumes.

```bash
./scripts/demo_observability.sh
```

Open Grafana at `http://localhost:3000/d/energyqueue-observability/energyqueue-observability` while the demo is running.

Run the test suite:

```bash
python -m pytest tests -q
```

For the Go worker:

```bash
go test ./...
go vet ./...
```

## Local deployment and scaling

- [Run Python and Go workers locally](docs/local-deployment.md)
- [Inspect pod scaling and recovery results](docs/cluster-results.md)
- [Run KEDA locally](docs/keda-local.md)
- [Compare KEDA with manual scaling](docs/keda-results.md)
- [Read the Go/Python interoperability report](docs/go-workers.md)

## Reliability and scheduling reports

- [Worker recovery and fencing](docs/reliability.md)
- [Deadline-aware scheduling and FIFO replay](docs/scheduling.md)
- [Observability runbook](docs/observability.md)
- [Portfolio evidence checklist](docs/portfolio-checklist.md)

## AWS safety

The AWS workflow is deliberately manual-only. CI never receives AWS credentials and will not create cloud resources on a normal push. The disposable EC2 benchmark is documented in [docs/aws.md](docs/aws.md). Before using it, review the least-privilege OIDC example at [`deploy/aws/oidc-role.tf.example`](deploy/aws/oidc-role.tf.example), authenticate the intended AWS profile and set a budget alert.

No AWS resources are required for the local demo or CI.

## Technology

Python, Go, asyncio, Redis, Docker, Kubernetes, KEDA, Terraform, GitHub Actions, Prometheus, Grafana, OpenTelemetry, CodeCarbon and Electricity Maps.

## Boundaries

EnergyQueue demonstrates the engineering mechanisms for carbon-aware scheduling. Cloud energy figures are estimates, and exactly-once external side effects still require an idempotent sink or a downstream fencing contract.
