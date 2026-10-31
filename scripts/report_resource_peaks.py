#!/usr/bin/env python3
"""Print insert/query CPU and memory peaks from Prometheus + cAdvisor."""

from __future__ import annotations

import json
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PHASE_FILE = Path(os.environ.get("BENCH_PHASE_FILE", ROOT / "data" / "bench-phases.json"))
PROM = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090").rstrip("/")

CPU = 'rate(container_cpu_usage_seconds_total{{image=~".*ch-vm-promql-bench-{name}.*",cpu="total"}}[1m])'
MEM = 'container_memory_working_set_bytes{{image=~".*ch-vm-promql-bench-{name}.*"}}'


def prom_query_range(expr: str, start: float, end: float) -> list[float]:
    params = urllib.parse.urlencode(
        {
            "query": expr,
            "start": f"{start:.3f}",
            "end": f"{end:.3f}",
            "step": "15s",
        }
    )
    url = f"{PROM}/api/v1/query_range?{params}"
    with urllib.request.urlopen(url, timeout=30) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        return []
    values: list[float] = []
    for series in body.get("data", {}).get("result", []):
        for _, v in series.get("values") or []:
            if v not in (None, "NaN", "+Inf", "-Inf"):
                values.append(float(v))
    return values


def regions() -> list[tuple[str, str, float, float]]:
    if not PHASE_FILE.is_file():
        return []
    events = json.loads(PHASE_FILE.read_text())
    open_ev: dict[tuple[str, str], float] = {}
    out: list[tuple[str, str, float, float]] = []
    for ev in events:
        key = (str(ev["engine"]), str(ev["phase"]))
        if ev.get("active"):
            open_ev[key] = float(ev["ts"])
        elif key in open_ev:
            out.append((key[0], key[1], open_ev.pop(key), float(ev["ts"])))
    return out


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return float("nan")
    s = sorted(vals)
    if len(s) == 1:
        return s[0]
    k = (len(s) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GiB"


def main() -> int:
    rows = regions()
    if not rows:
        print("no bench phases recorded")
        return 0
    print()
    print("=== Resource peaks (cAdvisor via Prometheus) ===")
    print(
        f"{'engine':<18} {'phase':<8} {'cpu_p50':>8} {'cpu_p90':>8} {'cpu_peak':>8} "
        f"{'mem_p50':>12} {'mem_p90':>12} {'mem_peak':>12} {'duration':>10}"
    )
    print("-" * 108)
    for engine, phase, start, end in rows:
        name = "clickhouse" if engine == "clickhouse" else "victoriametrics"
        s, e = start - 5, max(end + 5, start + 16)
        cpu_vals = prom_query_range(CPU.format(name=name), s, e)
        mem_vals = prom_query_range(MEM.format(name=name), s, e)

        def col_cpu(v: float) -> str:
            return f"{v:.3f}" if v == v else "n/a"

        def col_mem(v: float) -> str:
            return fmt_bytes(v) if v == v else "n/a"

        print(
            f"{engine:<18} {phase:<8} "
            f"{col_cpu(percentile(cpu_vals, 0.50)):>8} "
            f"{col_cpu(percentile(cpu_vals, 0.90)):>8} "
            f"{col_cpu(max(cpu_vals) if cpu_vals else float('nan')):>8} "
            f"{col_mem(percentile(mem_vals, 0.50)):>12} "
            f"{col_mem(percentile(mem_vals, 0.90)):>12} "
            f"{col_mem(max(mem_vals) if mem_vals else float('nan')):>12} "
            f"{end - start:9.1f}s"
        )
    print("-" * 108)
    print(f"queried at {time.strftime('%Y-%m-%d %H:%M:%S')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
