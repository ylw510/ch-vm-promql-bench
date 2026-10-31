#!/usr/bin/env python3
"""Compare ClickHouse prometheusQuery() vs VictoriaMetrics PromQL on the same dataset.

Workflow:
  - Default: reuse existing CH/VM data; only ensure VM is running, then run queries.
  - --refresh-data: clear CH + VM storage, re-ingest, then run queries (~minutes for 100M samples).

Default dataset (larger than the original 10M bench):
  - 50 series: bench_metric{job="bench",instance="i-{0..49}"}
  - 2,000,000 samples per series at 1s spacing -> 100M samples total
  - T0 = 1704067200, last ts = T0 + 2M - 1

Query modes (--query-mode):
  - single: bench_metric{job="bench",instance="i-0"}  (1 series, full span)
  - all:    bench_metric{job="bench"}                 (all series, heavier)

Timing sources:
  - CH: system.query_log.query_duration_ms (server-side; after count() + FLUSH LOGS).
  - VM: /api/v1/query_range JSON field stats.executionTimeMsec — server-side promql.Exec
    duration in integer milliseconds (excludes JSON serialization / network). Requests
    always pass nocache=1 so VM's rollupResult cache does not report 0 on hits. If
    executionTimeMsec is missing or 0, fall back to client wall-clock (perf_counter from
    request start until the response body is fully read).
"""

from __future__ import annotations

import argparse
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
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
PHASE_FILE = Path(os.environ.get("BENCH_PHASE_FILE", str(DATA_DIR / "bench-phases.json")))
PHASE_URL = os.environ.get("BENCH_PHASE_URL", "http://127.0.0.1:9101")

TS_TABLE = "prometheus"
CH_DB_TABLE = "default.prometheus"
T0_DEFAULT = 1704067200


def _env_path(name: str, default: Path) -> str:
    return os.environ.get(name, str(default))


def _env_str(name: str, default: str) -> str:
    return os.environ.get(name, default)

PROMQL_FN: dict[str, str] = {
    "timeSeriesCountOverTimeToGrid": "count_over_time",
    "timeSeriesSumOverTimeToGrid": "sum_over_time",
    "timeSeriesAvgOverTimeToGrid": "avg_over_time",
    "timeSeriesStddevOverTimeToGrid": "stddev_over_time",
    "timeSeriesStdvarOverTimeToGrid": "stdvar_over_time",
    "timeSeriesPresentOverTimeToGrid": "present_over_time",
    "timeSeriesAbsentOverTimeToGrid": "absent_over_time",
    "timeSeriesMinOverTimeToGrid": "min_over_time",
    "timeSeriesMaxOverTimeToGrid": "max_over_time",
    "timeSeriesFirstOverTimeToGrid": "first_over_time",
    "timeSeriesLastOverTimeToGrid": "last_over_time",
    "timeSeriesTsOfFirstOverTimeToGrid": "ts_of_first_over_time",
    "timeSeriesTsOfLastOverTimeToGrid": "ts_of_last_over_time",
    "timeSeriesTsOfMinOverTimeToGrid": "ts_of_min_over_time",
    "timeSeriesTsOfMaxOverTimeToGrid": "ts_of_max_over_time",
    "timeSeriesChangesToGrid": "changes",
    "timeSeriesResetsToGrid": "resets",
    "timeSeriesQuantileOverTimeToGrid": "quantile_over_time",
    "timeSeriesMadOverTimeToGrid": "mad_over_time",
    "timeSeriesPredictLinearToGrid": "predict_linear",
}

# PromQL `quantile_over_time(phi, v[d])` — fixed phi for CH/VM comparison.
QUANTILE_PHI = 0.5
# PromQL `predict_linear(v[d], t)` — horizon in seconds (equal to the window).
PREDICT_LINEAR_HORIZON_IS_WINDOW = True

# VictoriaMetrics names that differ from Prometheus / ClickHouse (app/vmselect/promql/rollup.go).
# - ts_of_*: Prometheus / ClickHouse use ts_of_*; VM uses tfirst/tlast/tmin/tmax_over_time.
# - changes: VM's default `changes` also counts the transition from the last sample *before*
#   the lookbehind window; CH / Prometheus do not. Use `changes_prometheus` for apples-to-apples.
# - resets: VM has no `resets_prometheus`; its `resets` likewise includes the pre-window
#   boundary transition, so CH vs VM may differ by at most 1 per grid point.
VM_PROMQL_FN: dict[str, str] = {
    "timeSeriesTsOfFirstOverTimeToGrid": "tfirst_over_time",
    "timeSeriesTsOfLastOverTimeToGrid": "tlast_over_time",
    "timeSeriesTsOfMinOverTimeToGrid": "tmin_over_time",
    "timeSeriesTsOfMaxOverTimeToGrid": "tmax_over_time",
    "timeSeriesChangesToGrid": "changes_prometheus",
}

FUNCS = list(PROMQL_FN.keys())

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

TS_VALUE_FUNCS = {
    "timeSeriesTsOfFirstOverTimeToGrid",
    "timeSeriesTsOfLastOverTimeToGrid",
    "timeSeriesTsOfMinOverTimeToGrid",
    "timeSeriesTsOfMaxOverTimeToGrid",
}

INT_LIKE_FUNCS = {
    "timeSeriesCountOverTimeToGrid",
    "timeSeriesPresentOverTimeToGrid",
    "timeSeriesAbsentOverTimeToGrid",
    "timeSeriesChangesToGrid",
    "timeSeriesResetsToGrid",
}

# Must match -search.maxPointsPerTimeseries in vm_start.sh (override via VM_MAX_POINTS).
VM_MAX_POINTS_PER_SERIES = int(os.environ.get("VM_MAX_POINTS", "500000"))

# In --query-mode all, only these aggregate sensibly when summed across series.
ADDITIVE_FUNCS = {
    "timeSeriesCountOverTimeToGrid",
    "timeSeriesSumOverTimeToGrid",
    "timeSeriesChangesToGrid",
    "timeSeriesResetsToGrid",
}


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


def _range_promql(promql_fn: str, ch_fn: str, range_vec: str, window: int) -> str:
    if ch_fn == "timeSeriesQuantileOverTimeToGrid":
        return f'{promql_fn}({QUANTILE_PHI}, {range_vec})'
    if ch_fn == "timeSeriesPredictLinearToGrid":
        horizon = window if PREDICT_LINEAR_HORIZON_IS_WINDOW else 3600
        return f'{promql_fn}({range_vec}, {horizon})'
    return f'{promql_fn}({range_vec})'


def build_inner_promql(ctx: BenchContext, ch_fn: str, window: int) -> str:
    return _range_promql(PROMQL_FN[ch_fn], ch_fn, f'{ctx.selector}[{window}s]', window)


def vm_promql_fn(ch_fn: str) -> str:
    return VM_PROMQL_FN.get(ch_fn, PROMQL_FN[ch_fn])


def build_vm_inner_promql(ctx: BenchContext, ch_fn: str, window: int) -> str:
    return _range_promql(vm_promql_fn(ch_fn), ch_fn, f'{ctx.selector}[{window}s]', window)


def grid_points(start: int, end: int, step: int) -> int:
    if step <= 0:
        raise ValueError(f"step must be positive, got {step}")
    return (end - start) // step + 1


def effective_start(ctx: BenchContext, window: int) -> int:
    """Pull the grid start `window` seconds BEFORE the data start (`ctx.start`).

    Rationale: CH's bucketed sliding-window path has an intrinsic ramp-up of
    `window/step` grids at the BEGINNING of the emitted output — at grid `i`, only
    buckets `[max(0, i-k+1), i]` (with `k = window/step`) are summed into the running
    aggregate. This is independent of where `start_timestamp` is placed; shifting it
    forward only moves the truncated grids to a region where VM has full data, which
    makes the mismatch larger, not smaller.

    By placing the queried `start` at `ctx.start - window`, the CH ramp-up grids fall
    into the pre-data region where every bucket is empty, so CH emits NULL there. VM
    either omits those grids or emits NaN — neither is counted as a mismatch by
    `compare_series` (they show up as `ch_only`). From grid `ctx.start` onwards, CH
    has `k` full buckets, and CH/VM windows align exactly (`(t-window, t]`)."""
    return ctx.start - window


def effective_range_sec(ctx: BenchContext, window: int) -> int:
    return ctx.end - effective_start(ctx, window)


def build_ch_subquery_promql(ctx: BenchContext, ch_fn: str, step: int, window: int) -> str:
    inner = build_inner_promql(ctx, ch_fn, window)
    range_sec = effective_range_sec(ctx, window)
    return f'{inner}[{range_sec}s:{step}s]'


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


def mark_phase(phase: str, engine: str, active: bool) -> None:
    event = {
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


def ingest_engine(
    remote_write_script: str,
    url: str,
    series: int,
    samples_per_series: int,
    step_sec: int,
    t0: int,
    workers: int,
    batch: int,
    engine: str,
) -> None:
    cmd = [
        sys.executable,
        remote_write_script,
        "--url",
        url,
        "--series",
        str(series),
        "--samples-per-series",
        str(samples_per_series),
        "--step-ms",
        str(step_sec * 1000),
        "--t0-ms",
        str(t0 * 1000),
        "--workers",
        str(workers),
        "--batch",
        str(batch),
        "--engine",
        engine,
        "--progress-url",
        PHASE_URL,
    ]
    print("ingest:", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


def ingest_all(args: argparse.Namespace, ctx: BenchContext) -> None:
    print(
        f"dataset: {ctx.total_samples:,} samples = {ctx.series} series x "
        f"{ctx.samples_per_series:,} @ {ctx.step_sec}s; "
        f"START={ctx.start} END={ctx.end} RANGE_SEC={ctx.range_sec}",
        flush=True,
    )
    mark_phase("insert", "clickhouse", True)
    try:
        ingest_engine(
            args.remote_write_script,
            args.ch_write_url,
            ctx.series,
            ctx.samples_per_series,
            ctx.step_sec,
            args.t0,
            args.ingest_workers,
            args.ingest_batch,
            "clickhouse",
        )
    finally:
        mark_phase("insert", "clickhouse", False)
    mark_phase("insert", "victoriametrics", True)
    try:
        ingest_engine(
            args.remote_write_script,
            args.vm_write_url,
            ctx.series,
            ctx.samples_per_series,
            ctx.step_sec,
            args.t0,
            args.ingest_workers,
            args.ingest_batch,
            "victoriametrics",
        )
    finally:
        mark_phase("insert", "victoriametrics", False)


def query_clickhouse(
    ch_client: str,
    ctx: BenchContext,
    ch_fn: str,
    step: int,
    window: int,
) -> tuple[list[int], list[float | None]]:
    promql = build_ch_subquery_promql(ctx, ch_fn, step, window)
    promql_esc = promql.replace("'", "\\'")
    sql = f"""
SELECT
    arrayMap(t -> toUnixTimestamp(t.1), samples) AS ts,
    arrayMap(t -> t.2, samples) AS vals
FROM prometheusQuery('{TS_TABLE}', '{promql_esc}', {ctx.end})
SETTINGS allow_experimental_time_series_table = 1,
         allow_experimental_time_series_aggregate_functions = 1,
         max_threads = 1
FORMAT JSONEachRow
"""
    out = subprocess.check_output([ch_client, "--query", sql], text=True)
    if not out.strip():
        return [], []

    # single series: one row; all series: merge rows (same grid, sum values for sanity check)
    all_ts: list[int] = []
    all_vals: list[float | None] = []
    if ctx.selector.endswith('"}') and "instance=" not in ctx.selector:
        ts_acc: dict[int, float] = {}
        for line in out.splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            for t, v in zip(row["ts"], row["vals"]):
                if v is None:
                    continue
                ts_acc[int(t)] = ts_acc.get(int(t), 0.0) + float(v)
        all_ts = sorted(ts_acc)
        all_vals = [ts_acc[t] for t in all_ts]
        return all_ts, all_vals

    row = json.loads(out.splitlines()[0])
    ts = [int(x) for x in row["ts"]]
    vals: list[float | None] = []
    for v in row["vals"]:
        vals.append(None if v is None else float(v))
    return ts, vals


def _vm_http_error_detail(exc: urllib.error.HTTPError) -> str:
    try:
        body = exc.read().decode("utf-8", errors="replace")
        payload = json.loads(body)
        err = payload.get("error") or payload.get("message") or body
    except Exception:
        err = str(exc)
    return f"HTTP Error {exc.code}: {err}"


def _vm_query_range_url(vm_url: str, ctx: BenchContext, ch_fn: str, step: int, window: int) -> str:
    """Build `/api/v1/query_range` URL.

    Always pass `nocache=1`: without it, VM's rollupResult cache makes
    `stats.executionTimeMsec` report 0 on cache hits, so bench times look like <1 ms.
    """
    inner = build_vm_inner_promql(ctx, ch_fn, window)
    params = urllib.parse.urlencode(
        {
            "query": inner,
            "start": str(effective_start(ctx, window)),
            "end": str(ctx.end),
            "step": f"{step}",
            "nocache": "1",
        }
    )
    return f"{vm_url.rstrip('/')}/api/v1/query_range?{params}"


def query_vm(
    vm_url: str, ctx: BenchContext, ch_fn: str, step: int, window: int
) -> tuple[list[int], list[float | None]]:
    url = _vm_query_range_url(vm_url, ctx, ch_fn, step, window)
    try:
        with urllib.request.urlopen(url, timeout=600) as resp:
            body = json.load(resp)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(_vm_http_error_detail(exc)) from exc

    if body.get("status") != "success":
        raise RuntimeError(f"VM query failed: {body}")

    result = body["data"]["result"]
    if not result:
        return [], []

    if len(result) == 1:
        values = result[0].get("values") or []
        ts = [int(p[0]) for p in values]
        vals: list[float | None] = []
        for p in values:
            if p[1] is None or p[1] == "NaN":
                vals.append(None)
            else:
                vals.append(float(p[1]))
        return ts, vals

    # Multi-series: aggregate per timestamp (sum non-null) for comparison with CH multi-row.
    ts_acc: dict[int, float] = {}
    for series in result:
        for p in series.get("values") or []:
            if p[1] is None or p[1] == "NaN":
                continue
            t = int(p[0])
            ts_acc[t] = ts_acc.get(t, 0.0) + float(p[1])
    all_ts = sorted(ts_acc)
    return all_ts, [ts_acc[t] for t in all_ts]


def compare_series(
    ch_fn: str,
    ch_ts: list[int],
    ch_vals: list[float | None],
    vm_ts: list[int],
    vm_vals: list[float | None],
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str]:
    ch_map = dict(zip(ch_ts, ch_vals))
    vm_map = dict(zip(vm_ts, vm_vals))
    common_ts = sorted(set(ch_ts) & set(vm_ts))
    ch_only = len(set(ch_ts) - set(vm_ts))
    vm_only = len(set(vm_ts) - set(ch_ts))

    if not common_ts and not ch_ts and not vm_ts:
        return True, "both empty"

    mismatches = 0
    max_diff = 0.0
    first_msg = ""

    is_ts_fn = ch_fn in TS_VALUE_FUNCS
    int_like = ch_fn in INT_LIKE_FUNCS

    for t in common_ts:
        cv = ch_map[t]
        vv = vm_map[t]

        if cv is None and vv is None:
            continue
        if cv is None or vv is None:
            mismatches += 1
            if not first_msg:
                first_msg = f"null mismatch ts={t} ch={cv} vm={vv}"
            continue

        if int_like:
            ok = int(round(cv)) == int(round(vv))
            diff = abs(cv - vv)
        elif is_ts_fn:
            ok = abs(cv - vv) <= max(abs_tol, 1.0)
            diff = abs(cv - vv)
        else:
            diff = abs(cv - vv)
            denom = max(abs(cv), abs(vv), 1e-9)
            ok = diff <= abs_tol or diff / denom <= rel_tol

        if not ok:
            mismatches += 1
            max_diff = max(max_diff, diff)
            if not first_msg:
                first_msg = f"value mismatch ts={t} ch={cv} vm={vv} diff={diff}"

    ok = mismatches == 0
    summary = (
        f"common={len(common_ts)} mismatches={mismatches} max_diff={max_diff:.6g}"
        f" ch_only={ch_only} vm_only={vm_only}"
    )
    if first_msg:
        summary += f" first=({first_msg})"
    return ok, summary


def _ch_count_sql(ctx: BenchContext, ch_fn: str, step: int, window: int) -> str:
    promql = build_ch_subquery_promql(ctx, ch_fn, step, window)
    promql_esc = promql.replace("'", "\\'")
    return f"""
SELECT count()
FROM prometheusQuery('{TS_TABLE}', '{promql_esc}', {ctx.end})
SETTINGS allow_experimental_time_series_table = 1,
         allow_experimental_time_series_aggregate_functions = 1,
         max_threads = 1
"""


def _ch_query_log_row(ch_client: str, query_id: str) -> tuple[int | None, int | None]:
    sql = f"""
SELECT toUInt64(query_duration_ms), read_rows
FROM system.query_log
WHERE query_id = '{query_id}' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC
LIMIT 1
FORMAT TSVRaw
"""
    try:
        out = subprocess.check_output([ch_client, "--query", sql], text=True, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return None, None
    parts = out.strip().split()
    if len(parts) < 2:
        return None, None
    return int(parts[0]), int(parts[1])


def bench_clickhouse(
    ch_client: str,
    ctx: BenchContext,
    ch_fn: str,
    step: int,
    window: int,
    iters: int,
) -> tuple[int, int]:
    best_ms = 999999
    best_rows = 0
    sql = _ch_count_sql(ctx, ch_fn, step, window)
    for it in range(1, iters + 1):
        qid = f"bench_ch_{ch_fn}_{step}_{window}_{it}_{time.time_ns()}"
        subprocess.run(
            [ch_client, "--query_id", qid, "--query", sql],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            [ch_client, "--query", "SYSTEM FLUSH LOGS"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        elapsed, rows = _ch_query_log_row(ch_client, qid)
        if elapsed is None:
            continue
        if elapsed < best_ms:
            best_ms = elapsed
            best_rows = rows or 0
    return best_ms, best_rows


def _vm_execution_time_msec(body: bytes, wall_ms: float) -> float:
    """Pick VM query duration from a `/api/v1/query_range` response body.

    Primary source — response JSON `stats.executionTimeMsec` (server-side promql.Exec).
    Fallback — `wall_ms` when executionTimeMsec is missing or 0.
    """
    payload = json.loads(body)
    if payload.get("status") != "success":
        raise RuntimeError(str(payload.get("error", payload)))
    stats = payload.get("stats")
    if isinstance(stats, dict):
        etm = stats.get("executionTimeMsec")
        if etm is not None and float(etm) > 0:
            return float(etm)
    return wall_ms


def bench_vm(
    vm_url: str, ctx: BenchContext, ch_fn: str, step: int, window: int, iters: int
) -> float:
    """Best-of-`iters` VM latency; uses nocache=1 and executionTimeMsec (wall fallback)."""
    url = _vm_query_range_url(vm_url, ctx, ch_fn, step, window)

    best_ms = 999999.0
    last_err = ""
    for _ in range(iters):
        try:
            t0 = time.perf_counter()
            with urllib.request.urlopen(url, timeout=600) as resp:
                body = resp.read()
            wall_ms = (time.perf_counter() - t0) * 1000.0
        except urllib.error.HTTPError as exc:
            last_err = _vm_http_error_detail(exc)
            continue
        except Exception as exc:
            last_err = str(exc)
            continue
        try:
            ms = _vm_execution_time_msec(body, wall_ms)
        except Exception as exc:
            last_err = str(exc)
            continue
        if ms < best_ms:
            best_ms = ms
    if best_ms >= 999999 and last_err:
        raise RuntimeError(last_err)
    return best_ms


def _format_ms(ms: float) -> str:
    if ms >= 999999:
        return "n/a"
    if ms < 1.0:
        return f"{ms:.2f}"
    return str(int(round(ms)))


def _bench_speedup(ch_ms: float, vm_ms: float) -> tuple[str, str]:
    if ch_ms >= 999999 or vm_ms >= 999999:
        return "n/a", "n/a"
    ch_f = float(ch_ms)
    vm_f = max(float(vm_ms), 1e-6)
    if ch_f <= vm_f:
        return (f"{vm_f / max(ch_f, 1e-6):.2f}x", "CH")
    return (f"{ch_f / vm_f:.2f}x", "VM")


def validate_vm_grid_limits(ctx: BenchContext) -> list[str]:
    """Return human-readable errors when query_range would exceed VM max points."""
    errors: list[str] = []
    for step, window in ctx.configs:
        pts = grid_points(effective_start(ctx, window), ctx.end, step)
        if pts > VM_MAX_POINTS_PER_SERIES:
            errors.append(
                f"step={step} window={window}: {pts:,} grid points > VM limit "
                f"{VM_MAX_POINTS_PER_SERIES:,} (raise VM_MAX_POINTS / "
                f"-search.maxPointsPerTimeseries and restart VM)"
            )
    return errors


def run_correctness(args: argparse.Namespace, ctx: BenchContext, funcs: list[str]) -> int:
    min_step = min(s for s, _ in ctx.configs) if ctx.configs else 60
    pts_at_min_step = grid_points(ctx.start, ctx.end, min_step) if ctx.configs else 0
    print(
        f"SELECTOR={ctx.selector}  series={ctx.series}  samples/series={ctx.samples_per_series:,}"
    )
    print(
        f"START={ctx.start}  END={ctx.end}  RANGE_SEC={ctx.range_sec}  "
        f"(~{pts_at_min_step:,} grid pts @ step={min_step}; "
        f"VM maxPoints={VM_MAX_POINTS_PER_SERIES:,})"
    )
    print(f"{'function':<38} {'step':>5} {'window':>7} {'ratio':>6}  {'status':<6}  details")
    print("-" * 100)

    failed = 0
    cells = len(ctx.configs) * len(funcs)
    done = 0
    for step, window in ctx.configs:
        ratio = window // step
        for ch_fn in funcs:
            done += 1
            promql = build_ch_subquery_promql(ctx, ch_fn, step, window)
            if ctx.selector.endswith('"}') and "instance=" not in ctx.selector:
                if ch_fn not in ADDITIVE_FUNCS:
                    print(
                        f"{ch_fn:<38} {step:>5} {window:>7} {ratio:>5}x  "
                        f"{'SKIP':<6}  multi-series correctness: use --query-mode single"
                    )
                    done += 1
                    continue
            try:
                ch_ts, ch_vals = query_clickhouse(args.ch_client, ctx, ch_fn, step, window)
                vm_ts, vm_vals = query_vm(args.vm_url, ctx, ch_fn, step, window)
                ok, detail = compare_series(
                    ch_fn, ch_ts, ch_vals, vm_ts, vm_vals, args.rel_tol, args.abs_tol
                )
                status = "PASS" if ok else "FAIL"
                if not ok:
                    failed += 1
            except NotImplementedError as e:
                status = "SKIP"
                detail = str(e)
            except Exception as e:
                status = "FAIL"
                detail = str(e)
                failed += 1
            print(f"{ch_fn:<38} {step:>5} {window:>7} {ratio:>5}x  {status:<6}  {detail}")
            if status == "FAIL" and "mismatch" in detail:
                print(f"  promql: {promql}")
            if done % 10 == 0:
                print(f"  ... correctness {done}/{cells}", flush=True)

    print("-" * 100)
    if failed:
        print(f"CORRECTNESS FAILED: {failed} cell(s)")
    else:
        print(
            "CORRECTNESS ALL PASSED (ch_only ≈ window/step = CH NULL grids in the pre-data "
            "region used to absorb the sliding-window ramp-up — not a mismatch; "
            "VM ts_of_* → tfirst/tlast/tmin/tmax_over_time; changes → changes_prometheus)"
        )
    return failed


def run_benchmark(args: argparse.Namespace, ctx: BenchContext, funcs: list[str]) -> None:
    cells = len(funcs) * len(ctx.configs)
    print()
    print("=== Performance: ClickHouse prometheusQuery vs VictoriaMetrics query_range ===")
    print(
        f"best-of-{args.iters}  CH: count()+query_log  "
        f"VM: stats.executionTimeMsec (promql.Exec only, no JSON transfer)  "
        f"cells={cells}  total_samples={ctx.total_samples:,}"
    )
    print(
        f"{'function':<38} {'step':>5} {'window':>7} {'ratio':>6} "
        f"{'ch_ms':>8} {'vm_ms':>8} {'ch_rows':>12} {'speedup':>8} {'winner':>6}"
    )
    print("-" * 110)

    _phase_http("/reset-query", {})
    done = 0
    for step, window in ctx.configs:
        ratio = window // step
        for ch_fn in funcs:
            ch_ms, ch_rows = bench_clickhouse(
                args.ch_client, ctx, ch_fn, step, window, args.iters
            )
            try:
                vm_ms = bench_vm(args.vm_url, ctx, ch_fn, step, window, args.iters)
                vs, winner = _bench_speedup(ch_ms, vm_ms)
                vm_ms_s = _format_ms(vm_ms)
            except Exception as e:
                vm_ms_s = "n/a"
                vs, winner = "n/a", "n/a"
                print(
                    f"{ch_fn:<38} {step:>5} {window:>7} {ratio:>5}x "
                    f"{_format_ms(float(ch_ms)):>8} {vm_ms_s:>8} {ch_rows:>12} {vs:>8} {winner:>6}  {e}"
                )
                done += 1
                if done % 5 == 0:
                    print(f"  ... benchmark {done}/{cells}", flush=True)
                continue
            done += 1
            fn = PROMQL_FN.get(ch_fn, ch_fn)
            _phase_http(
                "/query",
                {
                    "engine": "clickhouse",
                    "func": fn,
                    "step": str(step),
                    "window": str(window),
                    "seconds": float(ch_ms) / 1000.0,
                },
            )
            if isinstance(vm_ms, (int, float)):
                _phase_http(
                    "/query",
                    {
                        "engine": "victoriametrics",
                        "func": fn,
                        "step": str(step),
                        "window": str(window),
                        "seconds": float(vm_ms) / 1000.0,
                    },
                )
            print(
                f"{ch_fn:<38} {step:>5} {window:>7} {ratio:>5}x "
                f"{_format_ms(float(ch_ms)):>8} {vm_ms_s:>8} {ch_rows:>12} {vs:>8} {winner:>6}"
            )
            if done % 5 == 0:
                print(f"  ... benchmark {done}/{cells}", flush=True)

    print("-" * 110)
    print("speedup: how many times faster the winner is. winner = CH or VM.")


def main() -> int:
    p = argparse.ArgumentParser(
        description="Compare ClickHouse prometheusQuery vs VictoriaMetrics PromQL.",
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
    p.add_argument("--series", type=int, default=50, help="number of bench series to write")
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
        help="single=i-0 only; all=bench_metric{job=bench} (all written series)",
    )
    p.add_argument("--ingest-workers", type=int, default=8)
    p.add_argument("--ingest-batch", type=int, default=50_000)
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
    p.add_argument("--rel-tol", type=float, default=1e-6)
    p.add_argument("--abs-tol", type=float, default=1e-4)
    p.add_argument("--only", default="", help="comma-separated CH function names to run")
    p.add_argument("--no-correctness", action="store_true")
    p.add_argument("--no-bench", action="store_true")
    p.add_argument("--bench-only", action="store_true")
    p.add_argument("--iters", type=int, default=3)
    args = p.parse_args()

    if args.bench_only:
        args.no_correctness = True

    ctx = make_context(args)
    funcs = FUNCS
    if args.only:
        funcs = [x.strip() for x in args.only.split(",") if x.strip()]

    if args.refresh_data:
        if not args.skip_clear:
            clear_clickhouse(args.ch_client)
            # Docker: VM_RESET_SCRIPT stops the container, wipes the volume, starts it.
            # Host: stop / wipe / start via pid file + vm_start.sh.
            clear_vm(args.vm_data_path, args.vm_pid_file, args.vm_start_script)
        elif not args.skip_start:
            vm_start(args.vm_start_script)
        if not args.skip_ingest:
            ingest_all(args, ctx)
    elif not args.skip_start:
        vm_start(args.vm_start_script)

    grid_errors = validate_vm_grid_limits(ctx)
    if grid_errors:
        print("VM grid limit check FAILED:", flush=True)
        for err in grid_errors:
            print(f"  - {err}", flush=True)
        return 1

    failed = 0
    if not args.no_correctness or not args.no_bench:
        mark_phase("query", "clickhouse", True)
        mark_phase("query", "victoriametrics", True)
        try:
            if not args.no_correctness:
                failed = run_correctness(args, ctx, funcs)
            if not args.no_bench:
                run_benchmark(args, ctx, funcs)
        finally:
            mark_phase("query", "clickhouse", False)
            mark_phase("query", "victoriametrics", False)

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
