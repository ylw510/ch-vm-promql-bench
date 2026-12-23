#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/bench.sh plugin
"${BENCH_BIN:-${PWD}/build/bench}" dashboard viewer
docker compose -f docker-compose.rollup.yml up -d --wait
echo "Rollup dashboard http://127.0.0.1:${ROLLUP_GRAFANA_PORT:-13000}/d/ch-vm-rollup"
