#!/usr/bin/env bash
# Resolve ClickHouse + VictoriaMetrics binaries, then start the docker monitoring stack.
#
# Prompts (Enter = yes):
#   - install clickhousectl via https://clickhouse.com/cli
#   - pull latest ClickHouse with clickhousectl
#   - download VictoriaMetrics
#   - start Prometheus + Grafana + cAdvisor via docker compose
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"
export PATH="${HOME}/.local/bin:/usr/local/bin:${PATH}"

ASSUME_YES="${ASSUME_YES:-0}"
VM_VERSION="${VM_VERSION:-v1.155.0}"
VM_ARCHIVE="victoria-metrics-linux-amd64-${VM_VERSION}.tar.gz"
VM_URL="https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/${VM_VERSION}/${VM_ARCHIVE}"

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

have_exe() {
  local p="$1"
  [[ -n "${p}" && -x "${p}" ]]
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
    if have_exe "${p}"; then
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

clickhousectl_binary_path() {
  python3 - <<'PY'
import json, os, subprocess, sys
from pathlib import Path

def run(args):
    try:
        out = subprocess.check_output(args, text=True, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return None
    out = out.strip()
    if not out:
        return None
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return out

which = run(["clickhousectl", "local", "which", "--json"])
candidates = []
if isinstance(which, dict):
    for key in ("binary_path", "path", "binary", "executable", "file"):
        if which.get(key):
            candidates.append(which[key])
    ver = which.get("version") or which.get("name")
    if isinstance(ver, dict):
        candidates.append(ver.get("path") or "")
    data = which.get("data") or which
    if isinstance(data, dict):
        for key in ("path", "binary"):
            if data.get(key):
                candidates.append(data[key])
elif isinstance(which, str) and which.startswith("/"):
    candidates.append(which)

home = Path.home()
roots = [
    home / ".clickhouse",
    home / ".local/share/clickhousectl",
    home / ".local/share/clickhouse",
]
for root in roots:
    if root.exists():
        for p in root.rglob("clickhouse"):
            if p.is_file() and os.access(p, os.X_OK) and p.stat().st_size > 10_000_000:
                candidates.append(str(p))

for c in candidates:
    if c and Path(c).is_file() and os.access(c, os.X_OK):
        print(c)
        sys.exit(0)
sys.exit(1)
PY
}

ensure_clickhouse_binary() {
  mkdir -p "${ROOT}/third_party"
  local dest="${ROOT}/third_party/clickhouse"
  if have_exe "${dest}"; then
    echo "ClickHouse binary: ${dest}"
    return 0
  fi
  if [[ -n "${CH_BIN:-}" ]] && have_exe "${CH_BIN}"; then
    cp -f "${CH_BIN}" "${dest}"
    chmod +x "${dest}"
    echo "ClickHouse binary copied from CH_BIN=${CH_BIN}"
    return 0
  fi

  echo "No ClickHouse binary at ${dest}."
  local ctl=""
  if ctl="$(find_clickhousectl)"; then
    echo "Found clickhousectl: ${ctl}"
  else
    echo "clickhousectl is not installed."
    if confirm "Install clickhousectl with: curl https://clickhouse.com/cli | sh ?"; then
      install_clickhousectl
      ctl="$(find_clickhousectl)"
    else
      echo "Cannot continue without clickhousectl / a ClickHouse binary." >&2
      exit 1
    fi
  fi

  echo "Pulling latest ClickHouse with clickhousectl local install latest ..."
  clickhousectl local install latest
  clickhousectl local use latest || true
  local src=""
  if ! src="$(clickhousectl_binary_path)"; then
    echo "Could not locate the clickhousectl-installed binary." >&2
    clickhousectl local which --json || true
    clickhousectl local list --json || true
    exit 1
  fi
  cp -f "${src}" "${dest}"
  chmod +x "${dest}"
  echo "ClickHouse binary: ${dest} (from ${src})"
}

ensure_vm_binary() {
  mkdir -p "${ROOT}/third_party"
  local dest="${ROOT}/third_party/victoria-metrics"
  if have_exe "${dest}"; then
    echo "VictoriaMetrics binary: ${dest}"
    return 0
  fi
  if [[ -n "${VM_BIN:-}" ]] && have_exe "${VM_BIN}"; then
    cp -f "${VM_BIN}" "${dest}"
    chmod +x "${dest}"
    echo "VictoriaMetrics binary copied from VM_BIN=${VM_BIN}"
    return 0
  fi
  echo "No VictoriaMetrics binary at ${dest}."
  if ! confirm "No usable VictoriaMetrics binary. Download ${VM_VERSION} now?"; then
    echo "Cannot continue without VictoriaMetrics." >&2
    exit 1
  fi
  local tmp
  tmp="$(mktemp -d)"
  curl -fL --retry 5 -o "${tmp}/${VM_ARCHIVE}" "${VM_URL}"
  tar -xzf "${tmp}/${VM_ARCHIVE}" -C "${tmp}"
  local src
  src="$(find "${tmp}" -maxdepth 2 -type f \( -name 'victoria-metrics-prod' -o -name 'victoria-metrics' \) | head -1)"
  if [[ -z "${src}" ]]; then
    echo "Archive did not contain victoria-metrics-prod." >&2
    ls -la "${tmp}" >&2
    exit 1
  fi
  cp -f "${src}" "${dest}"
  chmod +x "${dest}"
  rm -rf "${tmp}"
  echo "VictoriaMetrics binary: ${dest}"
}

write_client_wrapper() {
  local wrap="${ROOT}/third_party/clickhouse-client"
  cat > "${wrap}" <<EOF
#!/usr/bin/env bash
exec "${ROOT}/third_party/clickhouse" client "\$@"
EOF
  chmod +x "${wrap}"
}

stop_host_engines() {
  if [[ -f "${ROOT}/data/clickhouse/clickhouse-server.pid" ]]; then
    kill "$(cat "${ROOT}/data/clickhouse/clickhouse-server.pid")" 2>/dev/null || true
  fi
  if [[ -x "${ROOT}/scripts/vm_stop.sh" ]]; then
    ROOT="${ROOT}" "${ROOT}/scripts/vm_stop.sh" >/dev/null 2>&1 || true
  fi
  # Free host ports so the compose stack can bind them.
  for port in 8123 9000 9093 8428; do
    if command -v fuser >/dev/null 2>&1; then
      fuser -k "${port}/tcp" >/dev/null 2>&1 || true
    fi
  done
  sleep 1
}

stack_up() {
  if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required to run ClickHouse/VM containers and Prometheus/Grafana/cAdvisor." >&2
    exit 1
  fi
  if docker compose version >/dev/null 2>&1; then
    :
  else
    echo "docker compose is required." >&2
    exit 1
  fi

  local running
  running="$(docker compose ps --status running -q 2>/dev/null || true)"
  if [[ -n "${running}" ]] && docker compose ps --status running --format '{{.Name}}' 2>/dev/null | grep -q '^bench-grafana$'; then
    echo "Prometheus / Grafana / cAdvisor stack already running."
    return 0
  fi
  echo "Prometheus, Grafana, and cAdvisor are not running."
  if ! confirm "Install/start Prometheus + Grafana + cAdvisor (and CH/VM containers) with docker compose?"; then
    echo "Cannot collect container resource curves without the stack." >&2
    exit 1
  fi
  mkdir -p "${ROOT}/data/docker/clickhouse" "${ROOT}/data/docker/clickhouse-logs" \
    "${ROOT}/data/docker/vm" "${ROOT}/data/docker/prometheus" "${ROOT}/data/docker/grafana"
  docker compose build
  docker compose up -d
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
CH_WRITE_URL=http://127.0.0.1:9093/write
VM_BIN=${ROOT}/third_party/victoria-metrics
VM_URL=http://127.0.0.1:8428
VM_WRITE_URL=http://127.0.0.1:8428/api/v1/write
VM_ADDR=0.0.0.0:8428
VM_RESET_SCRIPT=${ROOT}/scripts/vm_docker_reset.sh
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
ensure_vm_binary
write_client_wrapper
stop_host_engines
stack_up
wait_stack
write_runtime_env
setup_ch_table

echo
echo "Grafana:     http://127.0.0.1:3000  (admin/admin, anonymous viewer on)"
echo "Dashboard:   http://127.0.0.1:3000/d/ch-vm-resources"
echo "Prometheus:  http://127.0.0.1:9090"
echo "cAdvisor:    http://127.0.0.1:8080"
echo "Wrote ${ROOT}/data/runtime.env"
