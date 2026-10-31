#!/usr/bin/env bash
# Load config, ensure binaries + docker stack, then run the CH vs VM comparator.
#
#   ./run.sh --yes --refresh-data     # non-interactive install/start + wipe + ingest + compare
#   ./run.sh --refresh-data           # prompt with Enter to install missing pieces
#   ./run.sh --skip-bootstrap         # stack already up
#   ./run.sh --bench-only
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
export ROOT
export PATH="${HOME}/.local/bin:/usr/local/bin:${PATH}"

ASSUME_YES=0
SKIP_BOOTSTRAP=0
PASS=()
for arg in "$@"; do
  case "${arg}" in
    --yes|-y) ASSUME_YES=1 ;;
    --skip-bootstrap) SKIP_BOOTSTRAP=1 ;;
    *) PASS+=("${arg}") ;;
  esac
done

if [[ -f "${ROOT}/config.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/config.env"
  set +a
fi

export ASSUME_YES
if [[ "${SKIP_BOOTSTRAP}" != "1" ]]; then
  "${ROOT}/scripts/ensure_runtime.sh"
fi

if [[ -f "${ROOT}/data/runtime.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/data/runtime.env"
  set +a
fi

export VM_DATA="${VM_DATA:-${ROOT}/data/docker/vm}"
export VM_PID="${VM_PID:-${ROOT}/data/victoria-metrics.pid}"
export VM_LOG="${VM_LOG:-${ROOT}/data/victoria-metrics.log}"
export VM_MAX_POINTS="${VM_MAX_POINTS:-500000}"
export VM_RESET_SCRIPT="${VM_RESET_SCRIPT:-${ROOT}/scripts/vm_docker_reset.sh}"
export BENCH_PHASE_FILE="${BENCH_PHASE_FILE:-${ROOT}/data/bench-phases.json}"
export BENCH_PHASE_URL="${BENCH_PHASE_URL:-http://127.0.0.1:9101}"
: > "${BENCH_PHASE_FILE}"
echo '[]' > "${BENCH_PHASE_FILE}"

set +e
python3 "${ROOT}/perf_compare_ch_vm.py" --skip-start "${PASS[@]+"${PASS[@]}"}"
status=$?
set -e

python3 "${ROOT}/scripts/grafana_annotate.py" || true
python3 "${ROOT}/scripts/report_resource_peaks.py" || true
echo
echo "Grafana dashboard: ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-resources"
exit "${status}"
