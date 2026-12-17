#!/bin/sh
set -eu

docker run --rm \
  -v "$PWD/infra/prometheus:/p:ro" \
  -v "$PWD/infra/prometheus:/etc/prometheus:ro" \
  --entrypoint promtool prom/prometheus:v3.5.0 check config /p/prometheus.yml

docker run --rm \
  -v "$PWD/infra/prometheus:/p:ro" \
  --entrypoint promtool prom/prometheus:v3.5.0 check rules /p/alerts.yml
