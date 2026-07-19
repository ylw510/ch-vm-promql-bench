#!/usr/bin/env bash
# Convenience wrapper: load optional config.env, then run the comparator.
#
#   ./run.sh                          # reuse data, start VM if needed
#   ./run.sh --refresh-data           # wipe + ingest + compare
#   ./run.sh --bench-only             # performance only
#   ./run.sh --query-mode all
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
export ROOT

if [[ -f "${ROOT}/config.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/config.env"
  set +a
fi

# Keep VM helper scripts and the Python driver on the same data paths.
export VM_DATA="${VM_DATA:-${ROOT}/data/vm-data}"
export VM_PID="${VM_PID:-${ROOT}/data/victoria-metrics.pid}"
export VM_LOG="${VM_LOG:-${ROOT}/data/victoria-metrics.log}"
export VM_MAX_POINTS="${VM_MAX_POINTS:-500000}"

exec python3 "${ROOT}/perf_compare_ch_vm.py" "$@"
