#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
python_bin=${PYTHON_BIN:-"$root/.venv/bin/python"}
project=eq-demo
redis_port=6381
worker_log=$(mktemp)
worker_pid=""
cleanup() {
  if [[ -n "$worker_pid" ]] && kill -0 "$worker_pid" 2>/dev/null; then
    kill "$worker_pid" 2>/dev/null || true
    wait "$worker_pid" 2>/dev/null || true
  fi
  REDIS_URL=redis://redis:6379 REDIS_PORT=$redis_port docker compose -p "$project" -f docker-compose.yml down --volumes --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

cd "$root"
echo "EnergyQueue local observability demo"
REDIS_URL=redis://redis:6379 REDIS_PORT=$redis_port docker compose -p "$project" -f docker-compose.yml down --volumes --remove-orphans >/dev/null 2>&1 || true
REDIS_URL=redis://redis:6379 REDIS_PORT=$redis_port docker compose -p "$project" -f docker-compose.yml up -d redis metrics prometheus otel-collector grafana >/dev/null
until curl -fsS http://localhost:9090/-/ready >/dev/null && \
  curl -fsS http://localhost:3000/api/health >/dev/null && \
  curl -fsS http://localhost:8000/metrics >/dev/null; do sleep 1; done
docker exec "${project}-redis-1" redis-cli FLUSHDB >/dev/null
echo "Prometheus, Grafana and OpenTelemetry Collector are ready"

OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
OTEL_SERVICE_NAME=energyqueue-python REDIS_URL=redis://localhost:$redis_port \
EQ_INFERENCE_ONLY=1 EQ_LEASE_MS=5000 "$python_bin" -m worker.local >"$worker_log" 2>&1 &
worker_pid=$!
sleep 1

REDIS_URL=redis://localhost:$redis_port PYTHONPATH="$root" "$python_bin" - <<'PY'
import asyncio
from sdk.producer import EnergyQueue

async def submit():
    async with EnergyQueue() as queue:
        for i in range(30):
            await queue.submit("inference", {"batch_size": 4}, priority="high" if i % 6 == 0 else "medium")

asyncio.run(submit())
PY
echo "Submitted 30 mixed-priority jobs"
sleep 16
curl -fsS http://localhost:8000/metrics | grep -E 'queue_depth|workers_active|worker_events_total|jobs_completed_total|jobs_in_flight|telemetry_up' | head -28
echo "Grafana: http://localhost:3000/d/energyqueue-observability/energyqueue-observability"
docker logs "${project}-otel-collector-1" 2>&1 | grep 'resource spans' | tail -1 || true

echo "Starting failure drill"
REDIS_URL=redis://localhost:$redis_port PYTHONPATH="$root" "$python_bin" - <<'PY'
import asyncio
from sdk.producer import EnergyQueue

async def submit():
    async with EnergyQueue() as queue:
        for _ in range(20):
            await queue.submit("inference", {"batch_size": 50}, priority="medium")

asyncio.run(submit())
PY
sleep 0.2
kill -9 "$worker_pid" 2>/dev/null || true
worker_pid=""
echo "Worker killed. Waiting for the five-second lease to expire"
sleep 6
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
OTEL_SERVICE_NAME=energyqueue-python REDIS_URL=redis://localhost:$redis_port \
EQ_INFERENCE_ONLY=1 EQ_LEASE_MS=5000 "$python_bin" -m worker.local >"$worker_log" 2>&1 &
worker_pid=$!
sleep 20
curl -fsS http://localhost:8000/metrics | grep -E 'workers_active|worker_events_total|jobs_in_flight' | head -18
echo "Failure drill complete. Open the Grafana URL above to inspect the timeline."
