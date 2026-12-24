# Operate queue-based scaling locally

This configuration targets the [local deployment](local-deployment.md). Use only
the dedicated single-node kind cluster. Both images are inference-only. A shared
queue containing unsupported training jobs can trigger useless scale-out.
Use an inference-only queue and a separate full Python pool for other job types.

## Installation

Use the isolated kubeconfig for kind-eq-lab. The KEDA install includes
cluster-scoped CRDs, an external metrics API and admission webhooks. The
benchmark used KEDA 2.21.2 on Kubernetes 1.37.0. KEDA logged that it had not
tested this Kubernetes version. Validate compatibility independently before
using another cluster.

```sh
kubectl --context kind-eq-lab get nodes
file=$(mktemp)
curl -fsSL https://github.com/kedacore/keda/releases/download/v2.21.2/keda-2.21.2.yaml -o "$file"
echo "92f869dfbc7f028cdde5f976dc6d3851d746783c47c2f8f68d8ff689f97c89e0  $file" | shasum -a 256 -c - &&
  kubectl --context kind-eq-lab apply --server-side -f "$file"
kubectl --context kind-eq-lab -n keda wait --for=condition=Available deployment --all --timeout=120s
kubectl --context kind-eq-lab wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=120s
kubectl --context kind-eq-lab apply -f deploy/keda.yaml
kubectl --context kind-eq-lab -n eq-lab get scaledobject,hpa,deploy
```

The first external metric may briefly show as unknown during registration.
Confirm a numeric value before testing. The idle value should be 0/8.

## How scaling works

One Python replica stays available. The Go Deployment scales from one to
five replicas. The controller combines three [Redis List scalers](https://keda.sh/docs/2.21/scalers/redis-lists/)
into one [composite metric](https://keda.sh/docs/2.21/reference/scaledobject-spec/).
The target is eight **ready queue entries per Go replica**. Desired Go count is
approximately the ceiling of the summed length divided by eight, between one
and five, subject to HPA tolerance, sampling, pod readiness and stabilisation.
The controller does not subtract the Python replica from that target.

Leased, delayed and dead-lettered jobs are intentionally excluded. Deleting
a worker with a long job can still cause redelivery after lease expiry. The
worker termination grace period is 35 seconds. Keep side effects idempotent.
With a nonzero minimum, HPA sampling controls most observed response time.
The three-second KEDA polling interval does not promise a three-second scale-up.

## Repeat the trials

Use this repository's Python environment. Do not run on a shared cluster.
The setup checks for the local kind context and refuses to reuse existing
trial namespaces. Each pool has its own Redis and dedicated workers. The
workload uses simulation only and overwrites the trial grid cache with 100
g CO₂/kWh. Save the CSV files before rerunning to preserve earlier measurements.

```sh
bash deploy/keda-trials.sh
.venv/bin/python -m benchmarks.autoscale
.venv/bin/python -m benchmarks.autoscale --stable
.venv/bin/python -m benchmarks.autoscale_report
```

The first command deploys fixed pools, a manually scheduled pool, and the
15- and 45-second variants. The first four arms use a common driver. The
45-second variant has a separate driver with the same workload. Start time
relative to the HPA polling cycle can affect results. Run these trials on an
otherwise idle machine for a cleaner comparison.

## Returning to the previous manual benchmark

The earlier manual scaling and recovery tests write Go replica counts directly.
[Pause KEDA](https://keda.sh/docs/2.21/concepts/scaling-deployments/) before
using them in eq-lab. Confirm the Go HPA has been removed before starting.
Resume after the manual test.

```sh
kubectl --context kind-eq-lab -n eq-lab annotate scaledobject eq-backlog autoscaling.keda.sh/paused=true --overwrite
kubectl --context kind-eq-lab -n eq-lab get hpa
# Run the manual benchmark here.
kubectl --context kind-eq-lab -n eq-lab annotate scaledobject eq-backlog autoscaling.keda.sh/paused-
```

After collecting the trial results, remove only the five disposable namespaces
created for this run. This discards their Redis data. The main lab stays up.

```sh
kubectl --context kind-eq-lab delete namespace eq-trial-small eq-trial-large eq-trial-planned eq-trial-auto eq-trial-stable
```
