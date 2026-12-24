# EnergyQueue portfolio checklist

## Evidence completed

- Reliable Redis delivery with leases, retries, fencing and dead-lettering
- Deadline-aware carbon scheduling and queue backpressure
- Python and Go workers using the same completion protocol
- Docker and local Kubernetes deployment with failure recovery
- KEDA backlog-driven autoscaling benchmarked against fixed and scheduled pools
- Terraform-provisioned AWS EC2 benchmark with automatic teardown
- GitHub Actions CI with Go race tests, Redis integration, Docker trials and
  Terraform validation
- Local Prometheus, Grafana and OpenTelemetry Collector observability

## Claims to use

Use measured values from `docs/keda-results.md`, `docs/aws.md` and the raw CSV
files. State clearly when a result uses simulated inference and a local
carbon-intensity model. Avoid claiming production carbon savings from the
ready-worker-seconds proxy.

## Final demo

1. Start the local observability profile.
2. Submit a burst of inference jobs.
3. Open the EnergyQueue Grafana dashboard.
4. Kill one worker during processing.
5. Show the queue, worker heartbeat and completion counters.
6. Restart the worker and show the backlog return to zero.

The AWS workflow remains a manually confirmed action. CI never receives AWS
credentials.
