#!/usr/bin/env python3
"""Append the last bench run to data/history and reload phase-exporter metrics."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

if __package__:
    from . import phase_cpu
else:
    import phase_cpu

ROOT = Path(__file__).resolve().parent.parent
HISTORY_DIR = Path(os.environ.get("HISTORY_DIR", ROOT / "data" / "history"))
LAST_RUN = Path(os.environ.get("BENCH_LAST_RUN", HISTORY_DIR / "last_run.json"))
PHASE_FILE = Path(os.environ.get("BENCH_PHASE_FILE", ROOT / "data" / "bench-phases.json"))
PROM = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090").rstrip("/")
PHASE_URL = os.environ.get("BENCH_PHASE_URL", "http://127.0.0.1:9101").rstrip("/")

CPU = 'rate(container_cpu_usage_seconds_total{{name="bench-{name}",cpu="total"}}[20s])'
MEM = 'container_memory_working_set_bytes{{name="bench-{name}"}}'


def percentile(vals: list[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    if len(s) == 1:
        return s[0]
    k = (len(s) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def prom_query_range(expr: str, start: float, end: float) -> list[float]:
    params = urllib.parse.urlencode(
        {
            "query": expr,
            "start": f"{start:.3f}",
            "end": f"{end:.3f}",
            "step": "5s",
        }
    )
    try:
        with urllib.request.urlopen(f"{PROM}/api/v1/query_range?{params}", timeout=30) as resp:
            body = json.load(resp)
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError):
        return []
    if body.get("status") != "success":
        return []
    values: list[float] = []
    for series in body.get("data", {}).get("result", []):
        for _, v in series.get("values") or []:
            if v not in (None, "NaN", "+Inf", "-Inf"):
                values.append(float(v))
    return values


def regions():
    if not PHASE_FILE.is_file():
        return []
    try:
        events = json.loads(PHASE_FILE.read_text())
    except (OSError, json.JSONDecodeError):
        return []
    open_ev = {}
    out = []
    for ev in events:
        key = (str(ev["engine"]), str(ev["phase"]))
        if ev.get("active"):
            open_ev[key] = ev
        elif key in open_ev:
            out.append((key[0], key[1], open_ev.pop(key), ev))
    return out


def collect_resources(ingest=None) -> dict[str, dict[str, dict]]:
    out: dict[str, dict[str, dict]] = {}
    for engine, phase, first, last in regions():
        start, end = first["ts"], last["ts"]
        name = "clickhouse" if engine == "clickhouse" else "victoriametrics"
        # Only use actual, in-phase scrapes. A range query at start can select a pre-phase sample.
        s, e = start + 5, end
        samples = ((ingest or {}).get(engine) or {}).get("samples") if phase == "insert" else None
        cpu_vals = prom_query_range(CPU.format(name=name), s, e) if e >= s else []
        mem_vals = prom_query_range(MEM.format(name=name), s, e) if e >= s else []
        out.setdefault(engine, {})[phase] = {
            "source": "cadvisor",
            "observations": len(mem_vals),
            **phase_cpu.cost(first, last, samples),
            "duration_seconds": end - start,
            "cpu_p50": percentile(cpu_vals, 0.50),
            "cpu_p90": percentile(cpu_vals, 0.90),
            "cpu_peak": max(cpu_vals) if cpu_vals else None,
            "mem_p50": percentile(mem_vals, 0.50),
            "mem_p90": percentile(mem_vals, 0.90),
            "mem_peak": max(mem_vals) if mem_vals else None,
        }
    return out


def load_index() -> list[str]:
    idx = HISTORY_DIR / "index.json"
    if not idx.is_file():
        return []
    try:
        data = json.loads(idx.read_text())
    except (OSError, json.JSONDecodeError):
        return []
    if isinstance(data, list):
        return [str(x) for x in data]
    return []


def median(vals: list[float]) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    mid = len(s) // 2
    if len(s) % 2:
        return s[mid]
    return (s[mid - 1] + s[mid]) / 2


def summarize(record: dict) -> dict:
    queries = [c for c in record.get("queries") or []
               if c.get("status") == "passed" and not c.get("func", "").startswith("full_")
               and c.get("ch_ms") is not None and c.get("vm_ms") is not None]
    ch_ms = [float(c["ch_ms"]) for c in queries if c.get("ch_ms") is not None]
    vm_ms = [float(c["vm_ms"]) for c in queries if c.get("vm_ms") is not None]
    ingest = record.get("ingest") or {}
    return {
        "ch_query_median_ms": median(ch_ms),
        "vm_query_median_ms": median(vm_ms),
        "ch_ingest_sps": (ingest.get("clickhouse") or {}).get("samples_per_second"),
        "vm_ingest_sps": (ingest.get("victoriametrics") or {}).get("samples_per_second"),
    }


def post_reload() -> None:
    req = urllib.request.Request(
        PHASE_URL + "/reload-history",
        data=b"{}",
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
    except (urllib.error.URLError, TimeoutError, OSError):
        print(f"phase exporter not reloaded ({PHASE_URL}/reload-history)", flush=True)


def main() -> int:
    if not LAST_RUN.is_file():
        print(f"no last run at {LAST_RUN}")
        return 0
    record = json.loads(LAST_RUN.read_text())
    record["resources"] = collect_resources(record.get("ingest"))
    record["summary"] = summarize(record)
    stamp = str(record.get("started") or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    chv = str(record.get("ch_version") or "unknown").replace("/", "-")
    run_id = f"{stamp.replace(':', '')}_{chv}"
    record["run"] = run_id
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    dest = HISTORY_DIR / f"{run_id}.json"
    tmp = dest.with_suffix(".tmp")
    tmp.write_text(json.dumps(record, indent=2) + "\n")
    tmp.replace(dest)
    index = load_index()
    if dest.name not in index:
        index.append(dest.name)
    (HISTORY_DIR / "index.json").write_text(json.dumps(index, indent=2) + "\n")
    post_reload()

    print()
    print("=== Bench history ===")
    print(f"recorded {dest}")
    print(
        f"{'run':<42} {'CH':<16} {'VM':<10} {'CH ingest/s':>12} {'VM ingest/s':>12} "
        f"{'CH med ms':>10} {'VM med ms':>10}"
    )
    print("-" * 118)
    for name in index[-12:]:
        path = HISTORY_DIR / name
        if not path.is_file():
            continue
        try:
            row = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        summ = row.get("summary") or summarize(row)
        ingest = row.get("ingest") or {}

        def fmt(v, width, nd=0):
            if v is None:
                return f"{'n/a':>{width}}"
            if nd:
                return f"{float(v):>{width}.{nd}f}"
            return f"{float(v):>{width}.0f}"

        print(
            f"{row.get('run', name):<42} "
            f"{str(row.get('ch_version', '')):<16} "
            f"{str(row.get('vm_version', '')):<10} "
            f"{fmt((ingest.get('clickhouse') or {}).get('samples_per_second') or summ.get('ch_ingest_sps'), 12)} "
            f"{fmt((ingest.get('victoriametrics') or {}).get('samples_per_second') or summ.get('vm_ingest_sps'), 12)} "
            f"{fmt(summ.get('ch_query_median_ms'), 10, 1)} "
            f"{fmt(summ.get('vm_query_median_ms'), 10, 1)}"
        )
    print("-" * 118)
    print(f"Grafana history: {os.environ.get('GRAFANA_URL', 'http://127.0.0.1:3000')}/d/ch-vm-history")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
