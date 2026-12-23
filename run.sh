#!/usr/bin/env bash
# Load config, ensure binaries + docker stack, then run the CH vs VM comparator.
#
#   ./run.sh --yes --refresh-data     # non-interactive install/start + wipe + ingest + compare
#   ./run.sh --refresh-data           # prompt with Enter to install missing pieces
#   ./run.sh --skip-bootstrap         # stack already up
#   ./run.sh --bench-only
#   ./run.sh --rollup --ch-bin /path/to/clickhouse --standard
#   ./run.sh --list-ch-versions
#   ./run.sh --ch-version 26.12.1.43  # install via clickhousectl only if not local
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
export ROOT
export BENCH_ROOT="${ROOT}"
export PATH="${HOME}/.local/bin:/usr/local/bin:${PATH}"

if [[ -f "${ROOT}/config.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT}/config.env"
  set +a
fi

ROLLUP=0
VERSION_REQUESTED=0
ASSUME_YES=0
SKIP_BOOTSTRAP=0
LIST_CH=0
LIST_FUNCTIONS=0
SHOW_HELP=0
CH_VERSION="${CH_VERSION:-}"
PASS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --rollup) ROLLUP=1 ;;
    --rollup-dashboard) exec "${ROOT}/scripts/rollup_dashboard.sh" ;;
    --ch-bin|--ch-bin=*)
      if [[ "$1" == "--ch-bin" ]]; then
        shift
        CH_BIN="${1:-}"
      else
        CH_BIN="${1#--ch-bin=}"
      fi
      if [[ ! -f "$CH_BIN" || ! -x "$CH_BIN" ]]; then
        echo "Expected --ch-bin /path/to/executable" >&2
        exit 2
      fi
      CH_BIN="$(realpath "$CH_BIN")"
      export CH_BIN
      ;;
    --yes|-y) ASSUME_YES=1 ;;
    --skip-bootstrap) SKIP_BOOTSTRAP=1 ;;
    --list-ch-versions) LIST_CH=1 ;;
    --help|-h) SHOW_HELP=1; PASS+=("$1") ;;
    --list-functions) LIST_FUNCTIONS=1; PASS+=("$1") ;;
    --ch-version)
      VERSION_REQUESTED=1
      shift
      CH_VERSION="${1:-}"
      if [[ -z "${CH_VERSION}" ]]; then
        echo "usage: --ch-version <version>" >&2
        exit 2
      fi
      ;;
    --ch-version=*) VERSION_REQUESTED=1; CH_VERSION="${1#--ch-version=}" ;;
    *) PASS+=("$1") ;;
  esac
  shift
done

export ASSUME_YES
export CH_VERSION

if [[ "$ROLLUP" == 1 ]]; then
  if [[ "$VERSION_REQUESTED" == 1 || "$LIST_FUNCTIONS" == 1 || "$LIST_CH" == 1 ]]; then
    echo "Use --ch-bin and --list with --rollup" >&2
    exit 2
  fi
  exec "${ROOT}/scripts/bench.sh" rollup "${PASS[@]}"
fi

if [[ "${LIST_FUNCTIONS}" == "1" || "${SHOW_HELP}" == "1" ]]; then
  exec "${ROOT}/scripts/bench.sh" promql "${PASS[@]}"
fi

if [[ "${LIST_CH}" == "1" ]]; then
  "${ROOT}/scripts/bench.sh" ch-version list
  exit 0
fi

# Resolve ClickHouse version (default: newest already downloaded locally).
# --skip-bootstrap still switches the binary/container if --ch-version changed.
if [[ "${SKIP_BOOTSTRAP}" == "1" ]]; then
  SKIP_STACK=1 "${ROOT}/scripts/ensure_runtime.sh"
else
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

export BENCH_LAST_RUN="${BENCH_LAST_RUN:-${ROOT}/data/history/last_run.json}"
run_started=$(date +%s%N)
set +e
"${ROOT}/scripts/bench.sh" promql --skip-start "${PASS[@]+"${PASS[@]}"}"
status=$?
set -e

"${BENCH_BIN:-${ROOT}/build/bench}" annotate || true
"${BENCH_BIN:-${ROOT}/build/bench}" peaks || true
if [[ -f "${BENCH_LAST_RUN}" ]] && (( $(date -r "${BENCH_LAST_RUN}" +%s%N) >= run_started )); then
    "${BENCH_BIN:-${ROOT}/build/bench}" history || true
fi
echo
echo "Grafana overview:  ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-overview"
echo "Grafana writes:    ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-write"
echo "Grafana resources: ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-resources"
echo "Grafana latency:   ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-query-latency"
echo "Grafana history:   ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-history"
echo "Grafana rollup:    ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-vm-rollup"
echo "Grafana CH memory: ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-memory"
echo "Grafana VM memory: ${GRAFANA_URL:-http://127.0.0.1:3000}/d/vm-memory"
echo "Grafana CH async:  ${GRAFANA_URL:-http://127.0.0.1:3000}/d/ch-async-insert"
exit "${status}"
