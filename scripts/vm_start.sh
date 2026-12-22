#!/usr/bin/env bash
# Start single-node VictoriaMetrics for CH vs VM PromQL benchmarks.
#
# Configuration (env vars, all optional):
#   VM_BIN          path to victoria-metrics binary
#   VM_DATA         -storageDataPath
#   VM_PID          pid file
#   VM_LOG          log file
#   VM_ADDR         httpListenAddr (default: 127.0.0.1:8428)
#   VM_MAX_POINTS   -search.maxPointsPerTimeseries (default: 500000)
#   ROOT            project root (default: parent of scripts/)
#
# Example:
#   export VM_BIN=/opt/victoria-metrics/victoria-metrics
#   ./scripts/vm_start.sh
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/.." && pwd)}"
VM_BIN="${VM_BIN:-${ROOT}/third_party/victoria-metrics}"
VM_DATA="${VM_DATA:-${ROOT}/data/vm-data}"
VM_PID="${VM_PID:-${ROOT}/data/victoria-metrics.pid}"
VM_LOG="${VM_LOG:-${ROOT}/data/victoria-metrics.log}"
VM_ADDR="${VM_ADDR:-127.0.0.1:8428}"
VM_MAX_POINTS="${VM_MAX_POINTS:-500000}"

mkdir -p "${VM_DATA}" "$(dirname "${VM_PID}")" "$(dirname "${VM_LOG}")"

if [[ ! -x "${VM_BIN}" ]]; then
  echo "VictoriaMetrics binary not found or not executable: ${VM_BIN}" >&2
  echo "Set VM_BIN to your victoria-metrics path, or place the binary at:" >&2
  echo "  ${ROOT}/third_party/victoria-metrics" >&2
  exit 1
fi

if [[ -f "${VM_PID}" ]] && kill -0 "$(cat "${VM_PID}")" 2>/dev/null; then
  echo "VictoriaMetrics already running (pid $(cat "${VM_PID}"))"
  exit 0
fi

# Bench queries use full sample span with step=15..60; default VM limit is 30k points/series.
nohup "${VM_BIN}" \
  -storageDataPath="${VM_DATA}" \
  -httpListenAddr="${VM_ADDR}" \
  -retentionPeriod=100y \
  -search.maxPointsPerTimeseries="${VM_MAX_POINTS}" \
  -search.disableCache \
  >>"${VM_LOG}" 2>&1 &
echo $! > "${VM_PID}"

for _ in $(seq 1 30); do
  if curl -sf "http://${VM_ADDR}/health" >/dev/null 2>&1; then
    echo "VictoriaMetrics ready at http://${VM_ADDR} (pid $(cat "${VM_PID}"))"
    exit 0
  fi
  sleep 1
done

echo "VictoriaMetrics failed to become healthy; see ${VM_LOG}" >&2
exit 1
