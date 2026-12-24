#!/usr/bin/env bash
# Run from repo root locally or from the minimal upload on EC2.
set -euo pipefail
run="eqbench-$$"
images=${EQ_IMAGES:-eq-local}
cleanup() {
  docker rm -f "$run-py" "$run-go" "$run-db" >/dev/null 2>&1 || true
  docker network rm "$run" >/dev/null
}
docker network create --internal "$run" >/dev/null
trap cleanup EXIT
docker run -d --name "$run-db" --network "$run" --network-alias redis redis:7-alpine redis-server --save "" --appendonly no >/dev/null
until docker exec "$run-db" redis-cli ping | grep -q PONG; do sleep 1; done
docker exec "$run-db" redis-cli SETEX cache:carbon_intensity:GB 900 100 >/dev/null
worker() {
  docker run -d --name "$run-$1" --network "$run" --read-only --cap-drop ALL --cpus 0.5 --memory 256m -e REDIS_URL=redis://redis:6379 "$images-$2:dev" >/dev/null
}
echo 'pool,trial,jobs,elapsed_s,jobs_per_s,p95_s'
for pool in python go mixed; do
  if [[ "$pool" != go ]]; then worker py python; fi
  if [[ "$pool" != python ]]; then worker go go; fi
  sleep 2
  docker run --rm -i --network "$run" --entrypoint python -v "$PWD/benchmarks:/benchmarks:ro" -w / "$images-python:dev" -B - "$pool" < benchmarks/aws_trial.py
  docker rm -f "$run-py" "$run-go" >/dev/null 2>&1 || true
done
