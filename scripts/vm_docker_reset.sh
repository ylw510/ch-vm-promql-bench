#!/usr/bin/env bash
# Wipe the VictoriaMetrics docker volume and restart the container.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"
docker compose stop victoriametrics
rm -rf "${ROOT}/data/docker/vm"
mkdir -p "${ROOT}/data/docker/vm"
docker compose start victoriametrics
for _ in $(seq 1 30); do
  if curl -sf http://127.0.0.1:8428/health >/dev/null 2>&1; then
    echo "VictoriaMetrics container ready"
    exit 0
  fi
  sleep 1
done
echo "VictoriaMetrics container failed to become healthy" >&2
exit 1
