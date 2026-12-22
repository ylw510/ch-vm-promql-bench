#!/usr/bin/env bash
# Stop VictoriaMetrics started by vm_start.sh.
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "$0")/.." && pwd)}"
VM_PID="${VM_PID:-${ROOT}/data/victoria-metrics.pid}"
VM_DATA="${VM_DATA:-${ROOT}/data/vm-data}"

if [[ ! -f "${VM_PID}" ]]; then
  echo "No pid file at ${VM_PID}"
  # Best-effort cleanup of a leftover process using this storage path.
  pkill -f "victoria-metrics.*-storageDataPath=${VM_DATA}" 2>/dev/null || true
  exit 0
fi

pid="$(cat "${VM_PID}")"
if kill -0 "${pid}" 2>/dev/null; then
  kill -TERM "${pid}" 2>/dev/null || true
  for _ in $(seq 1 30); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      break
    fi
    sleep 0.2
  done
  if kill -0 "${pid}" 2>/dev/null; then
    kill -KILL "${pid}" 2>/dev/null || true
  fi
  echo "Stopped VictoriaMetrics (pid ${pid})"
else
  echo "Stale pid file (pid ${pid} not running)"
fi

rm -f "${VM_PID}"
pkill -f "victoria-metrics.*-storageDataPath=${VM_DATA}" 2>/dev/null || true
