#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/install_grafana_plugin.py
mkdir -p data/dashboard data/rollup/viewer
python3 - <<'PY'
import json
from pathlib import Path
from scripts.rollup.snapshot import prepare

dashboard = json.loads(Path("docker/grafana/dashboards/ch-vm-rollup.json").read_text())
dashboard["links"] = []
Path("data/rollup/viewer/ch-vm-rollup.json").write_text(json.dumps(dashboard))
prepare(Path("data/dashboard"))
PY
docker compose -f docker-compose.rollup.yml up -d --wait
echo "Rollup dashboard http://127.0.0.1:${ROLLUP_GRAFANA_PORT:-13000}/d/ch-vm-rollup"
