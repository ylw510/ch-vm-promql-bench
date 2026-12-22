#!/usr/bin/env bash
# Resolve the ClickHouse binary, then start the docker stack.
# VictoriaMetrics is the official image (no local image build, no binary download).
#
# Prompts (Enter = yes):
#   - install clickhousectl via https://clickhouse.com/cli
#   - pull latest ClickHouse with clickhousectl
#   - start Prometheus + Grafana + cAdvisor + CH/VM via docker compose
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"
export PATH="${HOME}/.local/bin:/usr/local/bin:${PATH}"

ASSUME_YES="${ASSUME_YES:-0}"
SKIP_STACK="${SKIP_STACK:-0}"
CLICKHOUSE_REBUILD=0
VM_VERSION="${VM_VERSION:-v1.155.0}"
export VM_VERSION

confirm() {
  local msg="$1"
  if [[ "${ASSUME_YES}" == "1" || "${ASSUME_YES}" == "true" || "${ASSUME_YES}" == "yes" ]]; then
    echo "${msg}  [auto-yes]"
    return 0
  fi
  if [[ ! -t 0 ]]; then
    echo "${msg}" >&2
    echo "Non-interactive stdin: re-run with --yes to confirm." >&2
    return 1
  fi
  local ans=""
  read -r -p "${msg} [Enter=yes] " ans || true
  [[ -z "${ans}" || "${ans}" == "y" || "${ans}" == "Y" || "${ans}" == "yes" ]]
}

clickhouse_client_ok() {
  local bin="$1"
  [[ -x "${bin}" ]] || return 1
  "${bin}" --query "SELECT 1" >/dev/null 2>&1
}

find_clickhousectl() {
  if command -v clickhousectl >/dev/null 2>&1; then
    command -v clickhousectl
    return 0
  fi
  for p in "${HOME}/.local/bin/clickhousectl" /usr/local/bin/clickhousectl; do
    if [[ -f "${p}" && -x "${p}" ]]; then
      echo "${p}"
      return 0
    fi
  done
  return 1
}

install_clickhousectl() {
  echo "Installing clickhousectl (curl https://clickhouse.com/cli | sh) ..."
  curl -fsSL https://clickhouse.com/cli | sh
  hash -r || true
  export PATH="${HOME}/.local/bin:/usr/local/bin:${PATH}"
  if ! find_clickhousectl >/dev/null; then
    echo "clickhousectl was not found on PATH after install." >&2
    exit 1
  fi
}

clickhouse_binary_version() {
  local bin="$1"
  [[ -x "${bin}" ]] || return 1
  "${bin}" local --query "SELECT version()" 2>/dev/null \
    || "${bin}" --query "SELECT version()" 2>/dev/null
}

ensure_clickhousectl() {
  if find_clickhousectl >/dev/null; then
    echo "Found clickhousectl: $(find_clickhousectl)"
    return 0
  fi
  echo "clickhousectl is not installed."
  if confirm "Install clickhousectl with: curl https://clickhouse.com/cli | sh ?"; then
    install_clickhousectl
  else
    echo "Cannot continue without clickhousectl / a ClickHouse binary." >&2
    exit 1
  fi
}

copy_clickhouse_binary() {
  local src="$1"
  local dest="$2"
  local ver="$3"
  cp -f "${src}" "${dest}"
  chmod +x "${dest}"
  echo "${ver}" > "${ROOT}/third_party/clickhouse.version"
  CLICKHOUSE_REBUILD=1
  echo "ClickHouse binary updated: ${dest} (${ver}) from ${src}"
}

ensure_clickhouse_binary() {
  mkdir -p "${ROOT}/third_party"
  local dest="${ROOT}/third_party/clickhouse"
  CLICKHOUSE_REBUILD="${CLICKHOUSE_REBUILD:-0}"

  # Explicit pin: skip clickhousectl resolution and use CH_BIN as-is.
  if [[ -n "${CH_BIN:-}" ]]; then
    if [[ ! -f "${CH_BIN}" || ! -x "${CH_BIN}" ]]; then
      echo "CH_BIN is not executable: ${CH_BIN}" >&2
      exit 2
    fi
    local pinned
    pinned="$(clickhouse_binary_version "${CH_BIN}")"
    if ! cmp -s "${CH_BIN}" "${dest}"; then
      copy_clickhouse_binary "${CH_BIN}" "${dest}" "${pinned}"
    fi
    # Local builds can share a version string but contain different code.
    CLICKHOUSE_REBUILD=1
    return 0
  fi

  ensure_clickhousectl
  local want="${CH_VERSION:-}"
  if [[ -z "${want}" ]]; then
    echo "ClickHouse version: newest already downloaded locally (no network install unless none exist)."
  else
    echo "ClickHouse version requested: ${want}"
  fi
  local line ver path
  if ! line="$(python3 "${ROOT}/scripts/ch_version.py" resolve --version "${want}")"; then
    echo "Could not resolve ClickHouse version via clickhousectl." >&2
    python3 "${ROOT}/scripts/ch_version.py" list || true
    exit 1
  fi
  ver="${line%%$'\t'*}"
  path="${line#*$'\t'}"
  if [[ -z "${ver}" || -z "${path}" || "${ver}" == "${path}" ]]; then
    echo "ch_version.py did not print VERSION<TAB>PATH: ${line}" >&2
    exit 1
  fi
  echo "Resolved ClickHouse ${ver} at ${path}"

  local have=""
  if [[ -f "${dest}" && -x "${dest}" ]]; then
    have="$(clickhouse_binary_version "${dest}" || true)"
  fi
  if [[ "${have}" != "${ver}" ]]; then
    copy_clickhouse_binary "${path}" "${dest}" "${ver}"
  else
    echo "ClickHouse binary: ${dest} (${have})"
    echo "${have}" > "${ROOT}/third_party/clickhouse.version"
  fi

  # third_party may already match while the running image is still an older COPY.
  local running=""
  running="$(docker exec bench-clickhouse clickhouse --query 'SELECT version()' 2>/dev/null || true)"
  running="${running//$'\r'/}"
  if [[ -n "${running}" && "${running}" != "${ver}" ]]; then
    CLICKHOUSE_REBUILD=1
    echo "Running container is ${running}, want ${ver}; will rebuild ClickHouse image."
  fi
}

write_client_wrapper() {
  local wrap="${ROOT}/third_party/clickhouse-client"
  cat > "${wrap}" <<EOF
#!/usr/bin/env bash
exec "${ROOT}/third_party/clickhouse" client "\$@"
EOF
  chmod +x "${wrap}"
}

require_docker() {
  if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required to run ClickHouse/VM containers and Prometheus/Grafana/cAdvisor." >&2
    exit 1
  fi
  if docker compose version >/dev/null 2>&1; then
    return 0
  fi
  echo "docker compose is required." >&2
  exit 1
}

rebuild_clickhouse_container() {
  require_docker
  echo "Rebuilding ClickHouse image from third_party/clickhouse ..."
  docker compose build clickhouse
  docker compose up -d --force-recreate --no-deps clickhouse
}

stack_up() {
  require_docker

  if ! docker compose ps --status running --format '{{.Name}}' | grep -q '^bench-grafana$'; then
    confirm "Start the benchmark and monitoring containers with docker compose?" || exit 1
  fi
  python3 scripts/install_grafana_plugin.py
  python3 -c 'from pathlib import Path; from scripts.rollup.snapshot import prepare; prepare(Path("data/dashboard"))'
  docker compose build clickhouse
  docker compose up -d
  # Provisioning and scrape settings in bind mounts are read at startup.
  docker compose restart phase-exporter prometheus grafana
}

wait_stack() {
  echo "Waiting for ClickHouse, VictoriaMetrics, Prometheus, Grafana ..."
  local i
  for i in $(seq 1 60); do
    if curl -sf http://127.0.0.1:8123/ping >/dev/null 2>&1 \
      && curl -sf http://127.0.0.1:8428/health >/dev/null 2>&1 \
      && curl -sf http://127.0.0.1:9090/-/ready >/dev/null 2>&1 \
      && curl -sf http://127.0.0.1:3000/api/health >/dev/null 2>&1 \
      && curl -sf http://127.0.0.1:9101/metrics >/dev/null 2>&1; then
      if ! curl -fsS -u "${GRAFANA_USER:-admin}:${GRAFANA_PASSWORD:-admin}" \
        http://127.0.0.1:3000/api/datasources/uid/clickhouse/health | \
        python3 -c 'import json,sys; sys.exit(json.load(sys.stdin).get("status") != "OK")'; then
        echo "Grafana ClickHouse data source is not ready." >&2
        sleep 2
        continue
      fi
      if ! curl -fsS --max-time 5 http://127.0.0.1:8080/metrics | awk '
        /^container_cpu_usage_seconds_total\{/ && /name="bench-clickhouse"/ { ch=1 }
        /^container_cpu_usage_seconds_total\{/ && /name="bench-victoriametrics"/ { vm=1 }
        END { exit !(ch && vm) }'; then
        echo "Warning: cAdvisor has not exposed both container names yet. Live resource curves may be incomplete." >&2
      fi
      echo "Stack is ready."
      return 0
    fi
    sleep 2
  done
  echo "Stack did not become ready in time. docker compose logs:" >&2
  docker compose logs --tail=80 >&2
  exit 1
}

write_runtime_env() {
  mkdir -p "${ROOT}/data"
  cat > "${ROOT}/data/runtime.env" <<EOF
CH_CLIENT=${ROOT}/third_party/clickhouse-client
CH_BIN=${ROOT}/third_party/clickhouse
CH_VERSION=$(clickhouse_binary_version "${ROOT}/third_party/clickhouse" || cat "${ROOT}/third_party/clickhouse.version" 2>/dev/null || echo unknown)
CH_WRITE_URL=http://127.0.0.1:9093/write
VM_VERSION=${VM_VERSION}
VM_URL=http://127.0.0.1:8428
VM_WRITE_URL=http://127.0.0.1:8428/api/v1/write
VM_ADDR=0.0.0.0:8428
VM_RESET_SCRIPT=${ROOT}/scripts/vm_docker_reset.sh
BENCH_CONTAINER_CLICKHOUSE=bench-clickhouse
BENCH_CONTAINER_VICTORIAMETRICS=bench-victoriametrics
BENCH_PHASE_URL=http://127.0.0.1:9101
BENCH_PHASE_FILE=${ROOT}/data/bench-phases.json
GRAFANA_URL=http://127.0.0.1:3000
PROMETHEUS_URL=http://127.0.0.1:9090
EOF
}

setup_ch_table() {
  "${ROOT}/third_party/clickhouse-client" --multiquery < "${ROOT}/sql/setup_clickhouse.sql"
}

ensure_clickhouse_binary
write_client_wrapper

if [[ "${SKIP_STACK}" == "1" ]]; then
  (cd "${ROOT}" && docker compose up -d --no-deps phase-exporter >/dev/null 2>&1) || true
  if [[ "${CLICKHOUSE_REBUILD}" == "1" ]]; then
    rebuild_clickhouse_container
    echo "Waiting for rebuilt ClickHouse ..."
    for _ in $(seq 1 40); do
      if curl -sf http://127.0.0.1:8123/ping >/dev/null 2>&1; then
        break
      fi
      sleep 1
    done
    setup_ch_table || true
  fi
  write_runtime_env
  echo "ClickHouse: $(clickhouse_binary_version "${ROOT}/third_party/clickhouse" || echo unknown)  (skip-bootstrap, stack left running)"
  exit 0
fi

stack_up
wait_stack
write_runtime_env
setup_ch_table

echo
echo "Grafana:     http://127.0.0.1:3000  (admin/admin, anonymous viewer on)"
echo "Overview:    http://127.0.0.1:3000/d/ch-vm-overview"
echo "Writes:      http://127.0.0.1:3000/d/ch-vm-write"
echo "Resources:   http://127.0.0.1:3000/d/ch-vm-resources"
echo "Latency:     http://127.0.0.1:3000/d/ch-vm-query-latency"
echo "History:     http://127.0.0.1:3000/d/ch-vm-history"
echo "Rollup:      http://127.0.0.1:3000/d/ch-vm-rollup"
echo "CH memory:   http://127.0.0.1:3000/d/ch-memory"
echo "VM memory:   http://127.0.0.1:3000/d/vm-memory"
echo "CH async:    http://127.0.0.1:3000/d/ch-async-insert"
echo "Prometheus:  http://127.0.0.1:9090"
echo "cAdvisor:    http://127.0.0.1:8080"
echo "Wrote ${ROOT}/data/runtime.env"
