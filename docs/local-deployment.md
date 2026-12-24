# Local Python and Go workers

If KEDA is active, [pause it](keda-local.md#returning-to-the-previous-manual-benchmark) before changing replica counts manually.

Both environments run one inference consumer per container. They use different
Redis instances and independent job IDs. These are disposable local labs with
no Redis persistence. Keep training or image jobs on the normal Python pool.
The slim Python image uses the same Redis job type filter as Go.
The Go image contains a statically linked binary. Workers have a 0.5 CPU
limit, 256 MiB memory limit, read-only root, non-root UID and no extra capabilities.

## Inspect the running deployment

Run from the repository root. The kubeconfig used for this run is separate
from your default context. To regenerate it if the temporary file is gone,
use the command below with kind on PATH while the cluster exists.

```sh
export KUBECONFIG="$(mktemp)"
kind get kubeconfig --name eq-lab > "$KUBECONFIG"
kubectl --context kind-eq-lab -n eq-lab get deploy,pods
docker compose -f deploy/compose.yaml ps
```

## Recreate on a fresh Mac with Docker Desktop

Install kind and kubectl first. Builds use Dockerfile-specific allowlists.
The Redis importer below targets the ARM64 Mac used for this experiment.
Use linux/amd64 instead on an x86 Linux node.

```sh
docker pull redis:7-alpine
docker build -f deploy/Dockerfile.python -t eq-local-python:dev .
docker build -f deploy/go.Dockerfile -t eq-local-go:dev .
docker compose -f deploy/compose.yaml up -d --wait

export KUBECONFIG="$(mktemp -d)/config"
kind create cluster --name eq-lab --wait 120s
for img in redis:7-alpine eq-local-python:dev eq-local-go:dev; do
  docker image save --platform linux/arm64 "$img" |
    docker exec -i eq-lab-control-plane ctr -n k8s.io images import --platform linux/arm64 -
done
kubectl --context kind-eq-lab apply -f deploy/local.yaml
kubectl --context kind-eq-lab -n eq-lab get pods
```

The workers wait for Redis to respond to PING during Kubernetes startup.
Redis has readiness and liveness probes. A worker marked Ready means its
container started. Successful job reconciliation tests actual processing.

## Repeat the experiment

Use the project Python environment with redis-py installed. Only run against
the dedicated, idle eq-lab deployments. These commands change replica counts,
inject synthetic work, overwrite the lab's GB intensity cache and rewrite
the experiment CSVs. The recovery command forcibly deletes one pod of each
language during execution. Do not run these concurrently against one cluster.

```sh
.venv/bin/python -m benchmarks.cluster compose
.venv/bin/python -m benchmarks.cluster recovery
.venv/bin/python -m benchmarks.cluster kind
```

The harness restores one worker of each language per environment. It connects
to Compose over a loopback-only binding and Kubernetes through a temporary
port-forward. The benchmark measures batch submission to Redis completion,
including idle polling, queue wait, scheduler checks and acknowledgement.
A Redis transaction records server time and enqueues a burst. Each completion
time is derived from the terminal key's absolute expiry minus its 24-hour TTL.
If the broker TTL changes, update the harness. Every burst checks exact ID
membership and count, no outstanding leases and empty ready/dead-letter queues.

## Stop the labs when finished

These commands discard lab queues. They do not target the original EnergyQueue
Compose project. Save any additional experiment data before cleanup.

```sh
docker compose -f deploy/compose.yaml down
kind delete cluster --name eq-lab
```
