#!/usr/bin/env python3
"""Create Grafana region annotations from data/bench-phases.json."""

from __future__ import annotations

import base64
import json
import os
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PHASE_FILE = Path(os.environ.get("BENCH_PHASE_FILE", ROOT / "data" / "bench-phases.json"))
GRAFANA = os.environ.get("GRAFANA_URL", "http://127.0.0.1:3000").rstrip("/")
USER = os.environ.get("GRAFANA_USER", "admin")
PASSWORD = os.environ.get("GRAFANA_PASSWORD", "admin")
DASHBOARD_UID = "ch-vm-resources"


def post(path: str, payload: dict) -> None:
    # Send Basic auth on the first request. Grafana anonymous Viewer answers 403
    # (not 401), so HTTPBasicAuthHandler never attaches credentials.
    body = json.dumps(payload).encode()
    token = base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()
    req = urllib.request.Request(
        f"{GRAFANA}{path}",
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Basic {token}",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp.read()


def main() -> int:
    if not PHASE_FILE.is_file():
        print(f"no phase file at {PHASE_FILE}")
        return 0
    events = json.loads(PHASE_FILE.read_text())
    open_ev: dict[tuple[str, str], float] = {}
    regions: list[tuple[str, str, float, float]] = []
    for ev in events:
        key = (str(ev["engine"]), str(ev["phase"]))
        if ev.get("active"):
            open_ev[key] = float(ev["ts"])
        elif key in open_ev:
            regions.append((key[0], key[1], open_ev.pop(key), float(ev["ts"])))
    for engine, phase, start, end in regions:
        post(
            "/api/annotations",
            {
                "dashboardUID": DASHBOARD_UID,
                "time": int(start * 1000),
                "timeEnd": int(end * 1000),
                "tags": [phase, engine, "bench"],
                "text": f"{engine} {phase}",
            },
        )
        print(f"annotation {engine} {phase}: {end - start:.1f}s")
    print(f"Grafana: {GRAFANA}/d/{DASHBOARD_UID}?orgId=1")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
