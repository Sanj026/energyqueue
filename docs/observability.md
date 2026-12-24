# Local production observability

The local stack provides one Prometheus scrape target, a provisioned Grafana
dashboard and an OpenTelemetry Collector. Workers publish Redis-backed
aggregates so the exporter remains stable when workers restart or scale.

## Start the stack

```sh
docker compose -f docker-compose.yml up -d redis metrics prometheus otel-collector grafana
open http://localhost:3000/d/energyqueue-observability/energyqueue-observability
```

Grafana uses `admin` / `energyqueue` for this disposable local profile. The
Prometheus endpoint is `http://localhost:9090`, the exporter is
`http://localhost:8000/metrics`, and the collector accepts OTLP gRPC on
`localhost:4317`.

Python workers emit one `energyqueue.job` span per claimed job when
`OTEL_EXPORTER_OTLP_ENDPOINT` is set. Without that variable, tracing is a
no-op and workers retain the same runtime dependencies as before. Go workers
publish the same Redis heartbeat and lifecycle aggregates, while Python spans
currently provide the distributed trace detail.

The exporter reports queue depth, in-flight leases, active workers by language,
claims, completions, failures, exceptions, deferred jobs, Redis errors, mean
job duration and telemetry health. Worker heartbeats expire after 30 seconds,
so a killed process disappears from the active-worker gauge automatically.
Prometheus also loads alert rules for exporter failure, an empty worker pool,
backlog growth and failed jobs.

## Test locally

Use a variable workload followed by a failure drill. The failure drill should
show jobs waiting or leased while the worker is down, then all jobs completed
after the 30-second lease expires and a replacement starts.

```sh
docker compose -f docker-compose.yml logs otel-collector
curl -fsS http://localhost:8000/metrics
curl -fsS 'http://localhost:9090/api/v1/query?query=energyqueue_workers_active'
docker compose -f docker-compose.yml down
```

This profile is local-only. It does not create AWS resources or contact a
managed telemetry service. Carbon intensity still follows the existing
EnergyQueue policy and may call Electricity Maps if its Redis cache is empty.
