#!/usr/bin/env python3
"""Replay a shared dataset, then compare validated HTTP query_range responses."""

from __future__ import annotations

import argparse
import math
import tempfile
from scripts import parts, phase_cpu, remote_write, signals
from scripts.reference import reference
from scripts.promql_cases import SUITES, query_grid, select_cases
from scripts.range_query import Endpoint, measure, wait_visible, full_scan
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, replace
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
PHASE_FILE = Path(os.environ.get("BENCH_PHASE_FILE", str(DATA_DIR / "bench-phases.json")))
PHASE_URL = os.environ.get("BENCH_PHASE_URL", "http://127.0.0.1:9101")
LAST_RUN_FILE = Path(
    os.environ.get("BENCH_LAST_RUN", str(DATA_DIR / "history" / "last_run.json"))
)

TS_TABLE = "prometheus"
CH_DB_TABLE = "default.prometheus"
T0_DEFAULT = 1704067200


def _env_path(name: str, default: Path) -> str:
    return os.environ.get(name, str(default))


def _env_str(name: str, default: str) -> str:
    return os.environ.get(name, default)

# Expanded step/window grid (more query cells than perf_compare.sh).
DEFAULT_CONFIGS: list[tuple[int, int]] = [
    (60, 60),       # 1x
    (60, 300),      # 5x
    (60, 600),      # 10x
    (60, 3600),     # 60x
    (60, 7200),     # 120x
    (15, 3600),     # 240x
    (15, 7200),     # 480x
]

# Must match -search.maxPointsPerTimeseries in vm_start.sh (override via VM_MAX_POINTS).
VM_MAX_POINTS_PER_SERIES = int(os.environ.get("VM_MAX_POINTS", "500000"))

@dataclass(frozen=True)
class BenchContext:
    start: int
    end: int
    range_sec: int
    selector: str
    series: int
    samples_per_series: int
    step_sec: int
    configs: list[tuple[int, int]]
    eval_start: int | None = None

    @property
    def total_samples(self) -> int:
        return self.series * self.samples_per_series


def make_context(args: argparse.Namespace) -> BenchContext:
    start = args.t0
    span_sec = args.samples_per_series * args.step_sec
    end = start + span_sec - 1
    selector = (
        'bench_metric{job="bench"}'
        if args.query_mode == "all"
        else 'bench_metric{job="bench",instance="i-0"}'
    )
    return BenchContext(
        start=start,
        end=end,
        range_sec=end - start,
        selector=selector,
        series=args.series,
        samples_per_series=args.samples_per_series,
        step_sec=args.step_sec,
        configs=list(DEFAULT_CONFIGS),
    )


def grid_points(start: int, end: int, step: int) -> int:
    if step <= 0:
        raise ValueError(f"step must be positive, got {step}")
    return (end - start) // step + 1


def vm_start(vm_start_script: str) -> None:
    subprocess.run([vm_start_script], check=True)


def vm_stop(vm_pid_file: str) -> None:
    """Stop VictoriaMetrics using the pid file written by vm_start.sh."""
    pid_path = Path(vm_pid_file)
    if not pid_path.is_file():
        return
    try:
        pid = int(pid_path.read_text().strip())
    except ValueError:
        pid_path.unlink(missing_ok=True)
        return
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    else:
        for _ in range(30):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.2)
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                break
    pid_path.unlink(missing_ok=True)
    # Watchdog may leave the child running; stop any matching process.
    subprocess.run(
        ["pkill", "-f", "victoria-metrics.*-storageDataPath"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(1)


def vm_wipe_storage(vm_data_path: str) -> None:
    """Wipe VictoriaMetrics -storageDataPath (cleaner than delete_series for benchmarks)."""
    data = Path(vm_data_path)
    if not data.exists():
        data.mkdir(parents=True, exist_ok=True)
        return
    for child in data.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()


def clear_clickhouse(ch_client: str) -> None:
    print(f"clear CH: TRUNCATE TABLE {CH_DB_TABLE}", flush=True)
    subprocess.run(
        [ch_client, "--query", f"TRUNCATE TABLE IF EXISTS {CH_DB_TABLE}"],
        check=True,
    )


def _phase_http(path: str, payload: dict) -> None:
    if not PHASE_URL:
        return
    body = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{PHASE_URL.rstrip('/')}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=2):
            pass
    except Exception:
        pass


def _append_phase_event(event: dict) -> None:
    PHASE_FILE.parent.mkdir(parents=True, exist_ok=True)
    events: list = []
    if PHASE_FILE.is_file():
        try:
            events = json.loads(PHASE_FILE.read_text())
        except json.JSONDecodeError:
            events = []
    events.append(event)
    PHASE_FILE.write_text(json.dumps(events, indent=2))


CPU_PATHS = {}


def mark_phase(phase: str, engine: str, active: bool) -> None:
    if active:
        CPU_PATHS[engine] = phase_cpu.resolve(engine)
    event = {
        "cpu_us": phase_cpu.counter(CPU_PATHS.get(engine)),
        "ts": time.time(),
        "phase": phase,
        "engine": engine,
        "active": active,
    }
    _append_phase_event(event)
    _phase_http(
        "/phase",
        {"phase": phase, "engine": engine, "active": 1 if active else 0},
    )
    print(f"phase: {engine} {phase} {'start' if active else 'end'}", flush=True)


def clear_vm(vm_data_path: str, vm_pid_file: str, vm_start_script: str) -> None:
    reset = os.environ.get("VM_RESET_SCRIPT", "").strip()
    if reset:
        print(f"clear VM: {reset}", flush=True)
        subprocess.run([reset], check=True)
        return
    print(f"clear VM: stop + wipe {vm_data_path}", flush=True)
    vm_stop(vm_pid_file)
    vm_wipe_storage(vm_data_path)
    vm_start(vm_start_script)


def prepare_dataset(args, ctx, dest, binary):
    gauges, counters = signals.layout(ctx.series, args.profile)
    expected = dict(profile=args.profile, gauge_series=gauges, counter_series=counters, series=ctx.series, samples_per_series=ctx.samples_per_series,
                    t0_ms=ctx.start * 1000, step_ms=ctx.step_sec * 1000,
                    labels=args.labels_per_series, name="bench_metric",
                    series_per_request=args.series_per_request,
                    samples_per_series_per_request=args.ingest_batch, samples=ctx.total_samples)
    manifest = dest / "manifest.json"
    if not manifest.exists():
        cmd = [sys.executable, args.remote_write_script, "--prepare-dir", dest, "--profile", args.profile,
               "--series", str(ctx.series), "--samples-per-series", str(ctx.samples_per_series),
               "--series-per-request", str(args.series_per_request), "--batch", str(args.ingest_batch),
               "--labels-per-series", str(args.labels_per_series), "--step-ms", str(ctx.step_sec * 1000),
               "--t0-ms", str(ctx.start * 1000)]
        if Path(args.remote_write_script).resolve() == ROOT / "scripts" / "remote_write.py":
            cmd.extend(["--replay-bin", binary, "--generator-workers", str(args.generator_workers),
                        "--shard-mib", str(args.shard_mib)])
        subprocess.run(cmd, check=True)
    meta = remote_write.metadata(dest)
    for key, value in expected.items():
        if meta.get(key) != value:
            raise ValueError(f"dataset {key} does not match {value}")
    # Reject incomplete or corrupt shards before clearing either benchmark store.
    remote_write.verify(dest, binary)
    return meta


def ingest_all(args, ctx, dest, binary):
    stats = {}
    scope, settings = parts.start(args.ch_client)
    for engine, url in (("clickhouse", args.ch_write_url), ("victoriametrics", args.vm_write_url)):
        mark_phase("insert", engine, True)
        try:
            stats[engine] = remote_write.replay(dest, url, args.ingest_workers, args.rate_limit,
                                                engine, PHASE_URL, binary)
        finally:
            mark_phase("insert", engine, False)
        vm = engine == "victoriametrics"
        stats[engine]["tail_probe_seconds"] = wait_visible(
            args.vm_url if vm else args.ch_url, vm, ctx, args.series_per_request, args.ingest_workers, profile=args.profile)
        if engine == "clickhouse":
            metrics = parts.finish(args.ch_client, scope, settings, stats[engine])
            stats[engine]["parts"] = metrics
            print("Part metrics", json.dumps(metrics), flush=True)
    return stats


def case_context(ctx, profile, case):
    gauges, counters = signals.layout(ctx.series, profile)
    counter = case.name in signals.COUNTER_CASES
    if counter and not counters:
        return ctx, "invalid_counter"
    if not counter and not gauges:
        raise ValueError(f"{case.name} needs gauge series")
    metric = signals.COUNTER if counter else signals.GAUGE
    return replace(ctx, selector=ctx.selector.replace(signals.GAUGE, metric, 1),
                   series=counters if counter else gauges), "counter" if counter else "gauge"


def window_context(ctx, case, step, window, phase):
    """Limit evaluation timestamps while keeping the original input origin and step."""
    if not window or phase == "both":
        return ctx
    first = max(ctx.start, case.start(ctx, step, window))
    boundary = ctx.start + window
    if phase == "complete":
        first = max(first, ctx.start + ((window + step - 1) // step) * step)
    end = min(ctx.end, boundary - 1) if phase == "partial" else ctx.end
    if first > end:
        return None
    return replace(ctx, eval_start=first, end=end)


def run_benchmark(args, ctx, cases, ref):
    endpoints = [Endpoint(args.ch_url), Endpoint(args.vm_url, vm=True)]
    cells = []
    _phase_http("/reset-query", {})
    try:
        for case, step, window in query_grid(ctx.configs, cases):
            selected, kind = case_context(ctx, args.profile, case)
            selected = window_context(selected, case, step, window, args.window_phase)
            if selected is None:
                continue
            exprs = case.expressions(selected.selector, window)
            cell = dict(func=case.name, family=case.family, ch_fn=case.ch_fn, step=step, window=window,
                        ch_promql=exprs[0], vm_promql=exprs[1],
                        input_kind=kind, input_series=selected.series if args.query_mode == "all" else 1,
                        **measure(endpoints, exprs, selected, case.name, step, window, args,
                                  ref=ref, invalid_input=kind == "invalid_counter"))
            cells.append(cell)
            print(case.name, step, window, cell["status"], cell["ch_ms"], cell["vm_ms"],
                  cell.get("error", ""), flush=True)
            if cell["winner"]:
                for engine, key, expr in zip(("clickhouse", "victoriametrics"), ("ch_ms", "vm_ms"), exprs):
                    _phase_http("/query", dict(engine=engine, func=case.name, step=str(step), window=str(window),
                                              seconds=cell[key] / 1000, query=expr))
        if args.full_scan:
            for fn in ("count_over_time", "sum_over_time"):
                cell = full_scan(endpoints, ctx, args, fn)
                cells.append(cell)
                print(cell, flush=True)
                if cell["winner"]:
                    for engine, key in (("clickhouse", "ch_ms"), ("victoriametrics", "vm_ms")):
                        _phase_http("/query", dict(engine=engine, func=cell["func"], step=cell["step"],
                                                   window=cell["window"], seconds=cell[key] / 1000))
    finally:
        for endpoint in endpoints:
            endpoint.conn.close()
    if args.server_stats:
        parts.query_diagnostics(args.ch_client, endpoints[0].id_prefix, cells)
    return cells


def validate_vm_grid_limits(ctx: BenchContext, cases, phase="both") -> list[str]:
    """Return human-readable errors when query_range would exceed VM max points."""
    errors: list[str] = []
    grids = set()
    for case, step, window in query_grid(ctx.configs, cases):
        selected = window_context(ctx, case, step, window, phase)
        if selected is not None:
            start = getattr(selected, "eval_start", None)
            grids.add((case.start(ctx, step, window) if start is None else start, selected.end, step, window))
    if not grids:
        return ["no evaluations in the requested window phase"]
    for start, end, step, window in sorted(grids):
        pts = grid_points(start, end, step)
        if pts > VM_MAX_POINTS_PER_SERIES:
            errors.append(
                f"step={step} window={window}: {pts:,} grid points > VM limit "
                f"{VM_MAX_POINTS_PER_SERIES:,} (raise VM_MAX_POINTS / "
                f"-search.maxPointsPerTimeseries and restart VM)"
            )
    return errors


def clickhouse_version(ch_client: str) -> str:
    try:
        out = subprocess.check_output(
            [ch_client, "--query", "SELECT version()"],
            text=True,
            timeout=15,
            stderr=subprocess.DEVNULL,
        )
        line = out.strip().splitlines()[0].strip()
        if line:
            return line
    except (subprocess.CalledProcessError, OSError, IndexError, subprocess.TimeoutExpired):
        pass
    pinned = ROOT / "third_party" / "clickhouse.version"
    if pinned.is_file():
        return pinned.read_text().strip() or "unknown"
    return "unknown"


def vm_version(vm_url: str) -> str:
    try:
        req = urllib.request.Request(
            vm_url.rstrip("/") + "/metrics",
            headers={"User-Agent": "perf-compare"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            text = resp.read().decode("utf-8", "replace")
        for line in text.splitlines():
            if not line.startswith("vm_app_version{"):
                continue
            if 'short_version="' in line:
                return line.split('short_version="', 1)[1].split('"', 1)[0]
            if "tags-v" in line:
                rest = line.split("tags-", 1)[1]
                return rest.split('"', 1)[0]
    except (urllib.error.URLError, TimeoutError, OSError):
        pass
    return os.environ.get("VM_VERSION", "unknown")


def write_last_run(record: dict) -> None:
    LAST_RUN_FILE.parent.mkdir(parents=True, exist_ok=True)
    LAST_RUN_FILE.write_text(json.dumps(record, indent=2) + "\n")
    print(f"wrote last run: {LAST_RUN_FILE}", flush=True)


def main() -> int:
    p = argparse.ArgumentParser(
        description="Compare validated ClickHouse and VictoriaMetrics HTTP range queries.",
    )
    p.add_argument(
        "--ch-client",
        default=_env_str("CH_CLIENT", "clickhouse-client"),
        help="clickhouse-client binary (env: CH_CLIENT)",
    )
    p.add_argument(
        "--ch-write-url",
        default=_env_str("CH_WRITE_URL", "http://127.0.0.1:9093/write"),
        help="ClickHouse Prometheus remote_write URL (env: CH_WRITE_URL)",
    )
    p.add_argument(
        "--vm-url",
        default=_env_str("VM_URL", "http://127.0.0.1:8428"),
        help="VictoriaMetrics base URL (env: VM_URL)",
    )
    p.add_argument(
        "--vm-write-url",
        default=_env_str("VM_WRITE_URL", "http://127.0.0.1:8428/api/v1/write"),
        help="VictoriaMetrics remote_write URL (env: VM_WRITE_URL)",
    )
    p.add_argument(
        "--vm-data-path",
        default=_env_path("VM_DATA", DATA_DIR / "vm-data"),
        help="VictoriaMetrics -storageDataPath (env: VM_DATA)",
    )
    p.add_argument(
        "--vm-pid-file",
        default=_env_path("VM_PID", DATA_DIR / "victoria-metrics.pid"),
        help="VictoriaMetrics pid file (env: VM_PID)",
    )
    p.add_argument(
        "--vm-start-script",
        default=_env_path("VM_START_SCRIPT", ROOT / "scripts" / "vm_start.sh"),
        help="script that starts VictoriaMetrics (env: VM_START_SCRIPT)",
    )
    p.add_argument(
        "--remote-write-script",
        default=_env_path("REMOTE_WRITE_SCRIPT", ROOT / "scripts" / "remote_write.py"),
        help="Prometheus remote_write ingest script (env: REMOTE_WRITE_SCRIPT)",
    )
    p.add_argument("--t0", type=int, default=T0_DEFAULT, help="first sample unix timestamp (seconds)")
    p.add_argument("--series", type=int, default=500, help="number of bench series to write")
    p.add_argument(
        "--samples-per-series",
        type=int,
        default=2_000_000,
        help="samples per series (at --step-sec spacing)",
    )
    p.add_argument("--step-sec", type=int, default=1, help="sample spacing in seconds")
    p.add_argument(
        "--query-mode",
        choices=("single", "all"),
        default="single",
        help="single=i-0 only, all=all series of the selected metric",
    )
    p.add_argument("--generator-workers", type=int, default=8)
    p.add_argument("--shard-mib", type=int, default=256)
    p.add_argument("--ingest-workers", type=int, default=8)
    p.add_argument("--ingest-batch", "--samples-per-series-per-request", type=int, default=50_000)
    p.add_argument("--series-per-request", type=int, default=1)
    p.add_argument("--labels-per-series", type=int, default=3)
    p.add_argument("--rate-limit", type=int, default=0, help="target samples/s, 0 for unlimited")
    p.add_argument("--dataset-dir", type=Path, help="create or reuse prepared replay data")
    p.add_argument("--ch-url", default=os.environ.get("CH_URL"), help="Prometheus query base URL")
    p.add_argument(
        "--refresh-data",
        action="store_true",
        help="clear CH + VM storage and re-ingest before queries (slow; default: reuse existing data)",
    )
    p.add_argument("--skip-start", action="store_true", help="do not start VM (implies VM already running)")
    p.add_argument(
        "--skip-clear",
        action="store_true",
        help="with --refresh-data: skip TRUNCATE / VM wipe",
    )
    p.add_argument(
        "--skip-ingest",
        action="store_true",
        help="with --refresh-data: skip remote_write to CH and VM",
    )
    p.add_argument("--profile", choices=(signals.PROFILE, "gauge", "counter"), default=signals.PROFILE,
                   help="mixed-v1 splits the total series between gauges and counters")
    p.add_argument("--reference", default="auto", help="auto creates an isolated Prometheus, or supply a preloaded URL or off")
    p.add_argument("--window-phase", choices=("both", "partial", "complete"), default="both",
                   help="time just the requested lookbehind phase, omitting grids without evaluations")
    p.add_argument("--tan-input-tol", type=float, default=2e-10, help="absolute input uncertainty near tan poles")
    p.add_argument("--rel-tol", type=float, default=1e-6)
    p.add_argument("--abs-tol", type=float, default=1e-4)
    selection = p.add_mutually_exclusive_group()
    selection.add_argument("--suite", choices=SUITES, default="all", help="PromQL workload family (default: all)")
    selection.add_argument("--only", help="comma-separated PromQL case names or original ClickHouse function names")
    p.add_argument("--list-functions", action="store_true", help="list selected expressions without starting services")
    p.add_argument(
        "--correctness",
        action="store_true",
        help="validate full results (default), also with --no-bench",
    )
    p.add_argument(
        "--no-correctness",
        action="store_true",
        help="skip validation and exclude cells from ranking",
    )
    p.add_argument("--no-bench", action="store_true")
    p.add_argument("--bench-only", action="store_true")
    p.add_argument("--server-stats", action=argparse.BooleanOptionalAction, default=True, help="attach engine diagnostics without changing rankings")
    p.add_argument("--full-scan", action="store_true", help="also query the entire dataset for count and sum")
    p.add_argument("--iters", type=int, default=3)
    args = p.parse_args()

    args.correctness_only = args.no_bench and args.correctness
    args.correctness = not (args.bench_only or args.no_correctness)
    if args.correctness_only and not args.correctness:
        p.error("conflicting validation options")

    ctx = make_context(args)
    try:
        cases = select_cases(args.suite, args.only)
        for case in cases:
            case_context(ctx, args.profile, case)
    except ValueError as exc:
        p.error(str(exc))
    if args.list_functions:
        print("family\tcase\tClickHouse\tVictoriaMetrics")
        for case in cases:
            print(case.family, case.name, *case.expressions(case_context(ctx, args.profile, case)[0].selector, 300), sep="\t")
        return 0

    if not args.ch_url:
        args.ch_url = args.ch_write_url.rsplit("/", 1)[0]
    if min(args.series, args.samples_per_series, args.step_sec, args.ingest_workers,
           args.ingest_batch, args.series_per_request, args.iters) < 1 or args.rate_limit < 0 or args.labels_per_series < 3:
        p.error("invalid dimensions, rate or labels")
    if not 1 <= args.generator_workers <= 1024 or args.ingest_workers > 1024 or args.shard_mib < 1:
        p.error("use 1 to 1024 workers and a positive shard size")
    if not all(math.isfinite(v) and v >= 0 for v in (args.rel_tol, args.abs_tol, args.tan_input_tol)):
        p.error("invalid numeric tolerance")
    errors = validate_vm_grid_limits(ctx, cases, args.window_phase)
    if errors and (not args.no_bench or args.correctness_only):
        p.error("; ".join(errors))
    started = time.time()
    ingest_stats = {}
    dataset = None
    if args.refresh_data:
        LAST_RUN_FILE.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=LAST_RUN_FILE.parent) as tmp:
            dest = (args.dataset_dir or Path(tmp)).resolve()
            if not args.skip_ingest:
                dest.mkdir(parents=True, exist_ok=True)
                binary = remote_write.build_replay(Path(tmp))
                dataset = prepare_dataset(args, ctx, dest, binary)
            if not args.skip_clear:
                clear_clickhouse(args.ch_client)
                clear_vm(args.vm_data_path, args.vm_pid_file, args.vm_start_script)
            elif not args.skip_start:
                vm_start(args.vm_start_script)
            if not args.skip_ingest:
                ingest_stats = ingest_all(args, ctx, dest, binary)
    elif not args.skip_start:
        vm_start(args.vm_start_script)

    query_cells = []
    reference_version = None
    if not args.no_bench or args.correctness_only:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        with reference(ctx, args, cases) as ref:
            reference_version = ref.version if ref else None
            for engine in ("clickhouse", "victoriametrics"):
                mark_phase("query", engine, True)
            try:
                query_cells = run_benchmark(args, ctx, cases, ref)
            finally:
                for engine in ("clickhouse", "victoriametrics"):
                    mark_phase("query", engine, False)
    failed = sum(c["status"] == "failed" for c in query_cells)
    write_last_run(
        {
            "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
            "started_unix": started,
            "dataset": dataset,
            "step_ms": ctx.step_sec * 1000,
            "t0_ms": ctx.start * 1000,
            "environment": os.environ.get("BENCH_ENVIRONMENT", ""),
            "timing": "HTTP query_range wall time median (ms)",
            "validated": bool(query_cells) and all(c["status"] == "passed" for c in query_cells),
            "profile": args.profile,
            "reference_version": reference_version,
            "window_phase": args.window_phase,
            "tolerances": dict(relative=args.rel_tol, absolute=args.abs_tol, tan_input=args.tan_input_tol),
            "workers": args.ingest_workers,
            "rate_limit": args.rate_limit,
            "ch_version": clickhouse_version(args.ch_client),
            "vm_version": vm_version(args.vm_url),
            "series": ctx.series,
            "samples_per_series": ctx.samples_per_series,
            "total_samples": ctx.total_samples,
            "query_mode": args.query_mode,
            "query_cases": [case.name for case in cases],
            "iters": args.iters,
            "correctness_failed": failed,
            "ingest": ingest_stats,
            "queries": query_cells,
        }
    )

    return 1 if failed or any(c["status"] == "invalid_input" for c in query_cells) else 0


if __name__ == "__main__":
    sys.exit(main())
