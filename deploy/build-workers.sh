#!/usr/bin/env bash
set -euo pipefail
docker build -t eq-local-go:dev -f deploy/go.Dockerfile .
docker build -t eq-local-python:dev -f deploy/Dockerfile.python .
docker pull redis:7-alpine
