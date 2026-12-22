#!/usr/bin/env python3
"""Print insert/query CPU and memory peaks from Prometheus + cAdvisor."""

from __future__ import annotations

import time
from record_bench_history import collect_resources


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GiB"


def main() -> int:
    rows = collect_resources()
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
    for engine, phases in rows.items():
        for phase, stats in phases.items():
            def fmt(name):
                v = stats[name]
                if v is None:
                    return "n/a"
                return fmt_bytes(v) if name.startswith("mem") else f"{v:.3f}"

            print(f"{engine:<18} {phase:<8} "
                  f"{fmt('cpu_p50'):>8} {fmt('cpu_p90'):>8} {fmt('cpu_peak'):>8} "
                  f"{fmt('mem_p50'):>12} {fmt('mem_p90'):>12} {fmt('mem_peak'):>12} "
                  f"{stats['duration_seconds']:9.1f}s")
    print("-" * 108)
    print(f"queried at {time.strftime('%Y-%m-%d %H:%M:%S')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
