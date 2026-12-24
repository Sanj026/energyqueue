#!/usr/bin/env bash
# Set up new, disposable namespaces only on the dedicated kind cluster.
set -euo pipefail
k=(kubectl --context=kind-eq-lab)
[[ "$("${k[@]}" config view --minify -o jsonpath='{.clusters[0].cluster.server}')" == https://127.0.0.1:* ]]
for arm in small large planned auto stable; do
  ns=eq-trial-$arm
  if "${k[@]}" get ns "$ns" >/dev/null 2>&1; then
    echo "Refusing to overwrite existing $ns" >&2
    exit 1
  fi
done
for arm in small large planned auto stable; do
  ns=eq-trial-$arm
  sed "s/eq-lab/$ns/g" deploy/local.yaml | "${k[@]}" apply -f -
  if [[ "$arm" == large ]]; then
    "${k[@]}" -n "$ns" scale deploy/go --replicas=5
  fi
  if [[ "$arm" == auto || "$arm" == stable ]]; then
    window=15
    if [[ "$arm" == stable ]]; then window=45; fi
    sed -e "s/eq-lab/$ns/g" -e "s/stabilizationWindowSeconds: [1-9][0-9]*/stabilizationWindowSeconds: $window/" deploy/keda.yaml | "${k[@]}" apply -f -
  fi
done
for arm in small large planned auto stable; do
  for app in redis python go; do
    "${k[@]}" -n "eq-trial-$arm" rollout status deploy/"$app" --timeout=90s
  done
done
for arm in auto stable; do
  "${k[@]}" -n "eq-trial-$arm" wait --for=condition=Ready scaledobject/eq-backlog --timeout=90s
done
