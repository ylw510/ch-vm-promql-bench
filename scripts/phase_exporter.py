#!/usr/bin/env python3
"""Prometheus exporter for bench phases, ingest counters, and query latencies."""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

if __package__:
    from . import dashboard_data
else:
    import dashboard_data

HISTORY_LINES = []
PHASES = ("insert", "query")
ENGINES = ("clickhouse", "victoriametrics")
STATE_FILE = Path(os.environ.get("STATE_FILE", "/tmp/bench-exporter-state.json"))
HISTORY_DIR = Path(os.environ.get("HISTORY_DIR", "/data/history"))
MAX_HISTORY_RUNS = 40

LOCK = threading.Lock()
PHASE = {(engine, phase): 0 for engine in ENGINES for phase in PHASES}
INGEST = {engine: 0 for engine in ENGINES}
# (engine, func, step, window) -> {seconds, query}
QUERY: dict[tuple[str, str, str, str], dict[str, object]] = {}
# Live engine versions for Grafana legends (not persisted; refreshed from the engines).
VERSIONS = {engine: "unknown" for engine in ENGINES}
HISTORY: list[dict] = []
# (engine, metric, extra_labels) -> {bytes, ratio, source}
MEM: dict[tuple[str, str, str], dict[str, object]] = {}

MEMORY_REFRESH_SECONDS = float(os.environ.get("MEMORY_REFRESH_SECONDS", "5"))
_PROM_LINE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+|NaN|Inf|\+Inf|-Inf)\s*$"
)

CLICKHOUSE_URL = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123").rstrip("/")
VICTORIAMETRICS_URL = os.environ.get(
    "VICTORIAMETRICS_URL", "http://victoriametrics:8428"
).rstrip("/")
VERSION_REFRESH_SECONDS = float(os.environ.get("VERSION_REFRESH_SECONDS", "30"))
_VM_SHORT_VERSION = re.compile(r'\bshort_version="([^"]+)"')
_VM_TAGS_VERSION = re.compile(r"tags-(v[0-9][0-9.]*)")


def _load() -> None:
    if not STATE_FILE.is_file():
        return
    try:
        data = json.loads(STATE_FILE.read_text())
    except (OSError, json.JSONDecodeError):
        return
    for engine in ENGINES:
        if engine in data.get("ingest", {}):
            INGEST[engine] = int(data["ingest"][engine])
    for row in data.get("query", []):
        key = (
            str(row["engine"]),
            str(row["func"]),
            str(row["step"]),
            str(row["window"]),
        )
        QUERY[key] = {
            "seconds": float(row["seconds"]),
            "query": str(row.get("query") or ""),
        }


def _save() -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "phase": {
            engine: {phase: PHASE[(engine, phase)] for phase in PHASES}
            for engine in ENGINES
        },
        "ingest": dict(INGEST),
        "query": [
            {
                "engine": e,
                "func": f,
                "step": s,
                "window": w,
                "seconds": rec["seconds"],
                "query": rec.get("query") or "",
            }
            for (e, f, s, w), rec in QUERY.items()
        ],
    }
    STATE_FILE.write_text(json.dumps(payload))


def _esc(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _http_get(url: str, timeout: float = 3.0) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": "bench-phase-exporter"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", "replace")


def clickhouse_version(body: str | None = None) -> str:
    text = body if body is not None else _http_get(
        f"{CLICKHOUSE_URL}/?query=SELECT%20version()"
    )
    line = text.strip().splitlines()[0].strip() if text.strip() else ""
    return line


def victoriametrics_version(body: str | None = None) -> str:
    text = body if body is not None else _http_get(f"{VICTORIAMETRICS_URL}/metrics")
    for line in text.splitlines():
        if not line.startswith("vm_app_version{"):
            continue
        short = _VM_SHORT_VERSION.search(line)
        if short:
            return short.group(1)
        tags = _VM_TAGS_VERSION.search(line)
        if tags:
            return tags.group(1)
    return ""


def _refresh_versions() -> None:
    try:
        ver = clickhouse_version()
        if ver:
            with LOCK:
                VERSIONS["clickhouse"] = ver
    except (urllib.error.URLError, TimeoutError, OSError, IndexError):
        pass
    try:
        ver = victoriametrics_version()
        if ver:
            with LOCK:
                VERSIONS["victoriametrics"] = ver
    except (urllib.error.URLError, TimeoutError, OSError):
        pass


def _version_loop() -> None:
    while True:
        time.sleep(VERSION_REFRESH_SECONDS)
        _refresh_versions()


def _ch_query(sql: str) -> str:
    url = f"{CLICKHOUSE_URL}/?default_format=TabSeparated&query={urllib.parse.quote(sql)}"
    return _http_get(url, timeout=8.0)


def _tsv_map(sql: str) -> dict[str, float]:
    out: dict[str, float] = {}
    text = _ch_query(sql)
    for line in text.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue
        try:
            out[parts[0]] = float(parts[1])
        except ValueError:
            continue
    return out


def _parse_prom(text: str) -> dict[tuple[str, str], float]:
    """name + optional labels-string -> value. Labels kept as the raw `{...}` body."""
    rows: dict[tuple[str, str], float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = _PROM_LINE.match(line)
        if not m:
            continue
        try:
            val = float(m.group(3))
        except ValueError:
            continue
        rows[(m.group(1), m.group(2) or "")] = val
    return rows


def _label_value(labels: str, key: str) -> str:
    token = f'{key}="'
    if token not in labels:
        return ""
    return labels.split(token, 1)[1].split('"', 1)[0]


def _set_mem(
    engine: str,
    metric: str,
    nbytes: float,
    denom: float,
    source: str,
    extra: str = "",
) -> None:
    nbytes = max(float(nbytes), 0.0)
    ratio = (nbytes / denom) if denom > 0 else None
    MEM[(engine, metric, extra)] = {
        "bytes": nbytes,
        "ratio": ratio,
        "source": source,
    }


_ASYNC_MEMORY_METRICS = (
    "MemoryResident",
    "MemoryResidentMax",
    "MemoryResidentWithoutPageCache",
    "MemoryCode",
    "MemoryShared",
    "TrackedMemory",
    "UntrackedMemory",
    "QueriesMemoryUsage",
    "QueriesPeakMemoryUsage",
    "jemalloc.allocated",
    "jemalloc.active",
    "jemalloc.resident",
    "jemalloc.metadata",
    "jemalloc.fragmentation",
    "jemalloc.mapped",
    "jemalloc.jit_arena.active_bytes",
    "jemalloc.jit_arena.dirty_bytes",
    "jemalloc.mergetree_arena.active_bytes",
    "jemalloc.mergetree_arena.dirty_bytes",
    "CGroupMemoryUsed",
    "CGroupMemoryUsedWithoutPageCache",
    "TotalPrimaryKeyBytesInMemory",
    "TotalPrimaryKeyBytesInMemoryAllocated",
    "TotalIndexGranularityBytesInMemory",
    "TotalIndexGranularityBytesInMemoryAllocated",
    "TotalProjectionPrimaryKeyBytesInMemory",
    "TotalProjectionPrimaryKeyBytesInMemoryAllocated",
    "TotalProjectionIndexGranularityBytesInMemory",
    "TotalProjectionIndexGranularityBytesInMemoryAllocated",
)

_VM_MEMORY_METRICS = (
    "process_resident_memory_bytes",
    "process_resident_memory_anon_bytes",
    "process_resident_memory_file_bytes",
    "process_resident_memory_shared_bytes",
    "process_resident_memory_peak_bytes",
    "go_memstats_heap_inuse_bytes",
    "go_memstats_heap_idle_bytes",
    "go_memstats_heap_released_bytes",
    "go_memstats_heap_alloc_bytes",
    "go_memstats_heap_sys_bytes",
    "go_memstats_stack_inuse_bytes",
    "go_memstats_gc_sys_bytes",
    "go_memstats_other_sys_bytes",
    "go_memstats_mspan_sys_bytes",
    "go_memstats_mcache_sys_bytes",
    "go_memstats_buck_hash_sys_bytes",
    "go_memstats_sys_bytes",
)


_METRIC_LOG_EXTRA = (
    "MemoryTracking",
    "MemoryTrackingUncorrected",
    "MergesMutationsMemoryTracking",
    "SerializationCacheBytesInMemory",
    "SerializationCacheBytesInMemoryAllocated",
)


def _live_metrics_memory() -> dict[str, float]:
    extra = ",".join(f"'{m}'" for m in _METRIC_LOG_EXTRA)
    return _tsv_map(
        "SELECT metric, value FROM system.metrics "
        f"WHERE metric IN ({extra}) "
        "OR (endsWith(metric, 'CacheBytes') AND metric NOT LIKE 'FilesystemCache%')"
    )


def _live_async_memory() -> dict[str, float]:
    names = ",".join(f"'{m}'" for m in _ASYNC_MEMORY_METRICS)
    return _tsv_map(
        f"SELECT metric, value FROM system.asynchronous_metrics WHERE metric IN ({names})"
    )


def _refresh_clickhouse_memory() -> None:
    metrics = _live_metrics_memory()
    asyncm = _live_async_memory()
    src_m, src_a = "system.metrics", "system.asynchronous_metrics"
    rss = float(asyncm.get("MemoryResident") or 0)
    with LOCK:
        keys = [k for k in MEM if k[0] == "clickhouse"]
        for k in keys:
            del MEM[k]
        for name, val in asyncm.items():
            _set_mem("clickhouse", name, float(val), rss, src_a)
        for name, val in metrics.items():
            _set_mem("clickhouse", name, float(val), rss, src_m)


def _refresh_vm_memory() -> None:
    text = _http_get(f"{VICTORIAMETRICS_URL}/metrics", timeout=8.0)
    rows = _parse_prom(text)
    def g(name: str, labels: str = "") -> float:
        return float(rows.get((name, labels), 0.0))

    rss = g("process_resident_memory_bytes")
    src = "victoriametrics /metrics"
    with LOCK:
        keys = [k for k in MEM if k[0] == "victoriametrics"]
        for k in keys:
            del MEM[k]
        for name in _VM_MEMORY_METRICS:
            if (name, "") in rows:
                _set_mem("victoriametrics", name, g(name), rss, src)
        for (name, labels), val in rows.items():
            if name != "vm_cache_size_bytes":
                continue
            ctype = _label_value(labels, "type") or "unknown"
            extra = f'type="{_esc(ctype)}"'
            _set_mem("victoriametrics", name, val, rss, src, extra)


def _refresh_memory() -> None:
    for engine, poll in zip(ENGINES, (_refresh_clickhouse_memory, _refresh_vm_memory)):
        try:
            poll()
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, RuntimeError):
            with LOCK:
                for key in [k for k in MEM if k[0] == engine]:
                    del MEM[key]


def _memory_loop() -> None:
    while True:
        start = time.monotonic()
        _refresh_memory()
        time.sleep(max(0, MEMORY_REFRESH_SECONDS - (time.monotonic() - start)))


def _load_history() -> None:
    global HISTORY, HISTORY_LINES
    loaded = []
    for path in sorted(HISTORY_DIR.glob("*.json")):
        if path.name in ("last_run.json", "index.json"):
            continue
        row = dashboard_data.reviewed_record(path)
        row.setdefault("run", path.stem)
        loaded.append(row)
    dashboard_data.snapshots(HISTORY_DIR.parent / "dashboard", loaded)
    HISTORY = loaded[-MAX_HISTORY_RUNS:]
    HISTORY_LINES = _history_metrics()


def _num(value: object) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _history_metrics() -> list[str]:
    lines = [
        "# HELP bench_history_info One series per recorded bench run",
        "# TYPE bench_history_info gauge",
        "# HELP bench_history_ingest_samples_per_second Ingest rate from a recorded run",
        "# TYPE bench_history_ingest_samples_per_second gauge",
        "# HELP bench_history_query_duration_seconds Query latency from a recorded run",
        "# TYPE bench_history_query_duration_seconds gauge",
        "# HELP bench_history_cpu_cores CPU p50/p90/peak from a recorded run",
        "# TYPE bench_history_cpu_cores gauge",
        "# HELP bench_history_memory_bytes Memory p50/p90/peak from a recorded run",
        "# TYPE bench_history_memory_bytes gauge",
        "# HELP bench_history_query_median_seconds Median cell latency from a recorded run",
        "# TYPE bench_history_query_median_seconds gauge",
    ]
    for rec in HISTORY:
        run = _esc(str(rec.get("run") or ""))
        chv = _esc(str(rec.get("ch_version") or "unknown"))
        vmv = _esc(str(rec.get("vm_version") or "unknown"))
        started = _esc(str(rec.get("started") or ""))
        lines.append(
            f'bench_history_info{{run="{run}",ch_version="{chv}",'
            f'vm_version="{vmv}",started="{started}"}} 1'
        )
        lines.extend(dashboard_data.gauges(rec, _esc))
        ingest = rec.get("ingest") or {}
        for engine in ENGINES:
            sps = _num((ingest.get(engine) or {}).get("samples_per_second"))
            if sps is not None:
                lines.append(
                    f'bench_history_ingest_samples_per_second{{run="{run}",'
                    f'engine="{engine}",ch_version="{chv}"}} {sps}'
                )
        paired = [c for c in rec.get("queries") or [] if c.get("status") == "passed"
                  and not c["func"].startswith("full_") and c.get("ch_ms") is not None and c.get("vm_ms") is not None]
        summary = {f"{e}_query_median_ms": dashboard_data.midpoint(c[f"{e}_ms"] for c in paired)
                   for e in ("ch", "vm")}
        ch_med = _num(summary.get("ch_query_median_ms"))
        vm_med = _num(summary.get("vm_query_median_ms"))
        if ch_med is not None:
            lines.append(
                f'bench_history_query_median_seconds{{run="{run}",engine="clickhouse",'
                f'ch_version="{chv}"}} {ch_med / 1000.0}'
            )
        if vm_med is not None:
            lines.append(
                f'bench_history_query_median_seconds{{run="{run}",engine="victoriametrics",'
                f'ch_version="{chv}"}} {vm_med / 1000.0}'
            )
        for cell in rec.get("queries") or []:
            func = _esc(str(cell.get("func") or ""))
            step = _esc(str(cell.get("step") or ""))
            window = _esc(str(cell.get("window") or ""))
            if cell.get("status") != "passed" or cell.get("ch_ms") is None or cell.get("vm_ms") is None:
                continue
            ch_ms = _num(cell.get("ch_ms"))
            vm_ms = _num(cell.get("vm_ms"))
            if ch_ms is not None:
                lines.append(
                    f'bench_history_query_duration_seconds{{run="{run}",engine="clickhouse",'
                    f'func="{func}",step="{step}",window="{window}",ch_version="{chv}"}} '
                    f"{ch_ms / 1000.0}"
                )
            if vm_ms is not None:
                lines.append(
                    f'bench_history_query_duration_seconds{{run="{run}",engine="victoriametrics",'
                    f'func="{func}",step="{step}",window="{window}",ch_version="{chv}"}} '
                    f"{vm_ms / 1000.0}"
                )
        resources = rec.get("resources") or {}
        for engine, phases in resources.items():
            if not isinstance(phases, dict):
                continue
            for phase, stats in phases.items():
                if not isinstance(stats, dict):
                    continue
                for kind, key, metric in (
                    ("p50", "cpu_p50", "bench_history_cpu_cores"),
                    ("p90", "cpu_p90", "bench_history_cpu_cores"),
                    ("peak", "cpu_peak", "bench_history_cpu_cores"),
                    ("p50", "mem_p50", "bench_history_memory_bytes"),
                    ("p90", "mem_p90", "bench_history_memory_bytes"),
                    ("peak", "mem_peak", "bench_history_memory_bytes"),
                ):
                    val = _num(stats.get(key))
                    if val is None:
                        continue
                    lines.append(
                        f'{metric}{{run="{run}",engine="{_esc(str(engine))}",'
                        f'phase="{_esc(str(phase))}",stat="{kind}",ch_version="{chv}"}} {val}'
                    )
    names = {line.split("{", 1)[0] for line in lines if not line.startswith("#")}
    known = {line.split()[2] for line in lines if line.startswith("# HELP")}
    headers = []
    for name in sorted(names - known):
        label = name.removeprefix("bench_history_").replace("_", " ")
        headers.extend([f"# HELP {name} Recorded benchmark {label}", f"# TYPE {name} gauge"])
    return headers + lines


def _metrics() -> bytes:
    lines = [
        "# HELP bench_phase 1 while that engine is in the named bench phase",
        "# TYPE bench_phase gauge",
    ]
    for engine in ENGINES:
        for phase in PHASES:
            lines.append(
                f'bench_phase{{engine="{engine}",phase="{phase}"}} '
                f"{PHASE[(engine, phase)]}"
            )
    lines += [
        "# HELP bench_ingest_samples_total Samples accepted by remote_write during ingest",
        "# TYPE bench_ingest_samples_total counter",
    ]
    for engine in ENGINES:
        lines.append(f'bench_ingest_samples_total{{engine="{engine}"}} {INGEST[engine]}')
    lines += [
        "# HELP bench_engine_info Engine version scraped from ClickHouse HTTP and VictoriaMetrics /metrics",
        "# TYPE bench_engine_info gauge",
    ]
    for engine in ENGINES:
        lines.append(
            f'bench_engine_info{{engine="{engine}",version="{_esc(VERSIONS[engine])}"}} 1'
        )
    lines += [
        "# HELP bench_query_duration_seconds Median HTTP query latency from the last bench run",
        "# TYPE bench_query_duration_seconds gauge",
    ]
    for (engine, func, step, window), rec in sorted(QUERY.items()):
        sec = float(rec["seconds"])
        lines.append(
            f'bench_query_duration_seconds{{engine="{_esc(engine)}",'
            f'func="{_esc(func)}",step="{_esc(step)}",window="{_esc(window)}",'
            f'grid="{_esc(func)}/{_esc(step)}/{_esc(window)}"}} {sec}'
        )
    lines += HISTORY_LINES
    lines += [
        "# HELP bench_mem_bytes Original ClickHouse / VictoriaMetrics memory metric, bytes",
        "# TYPE bench_mem_bytes gauge",
        "# HELP bench_mem_ratio Same metric divided by MemoryResident / process_resident_memory_bytes",
        "# TYPE bench_mem_ratio gauge",
    ]
    for (engine, metric, extra), rec in sorted(MEM.items()):
        src = _esc(str(rec.get("source") or ""))
        labels = f'engine="{_esc(engine)}",metric="{_esc(metric)}"'
        if extra:
            labels += f",{extra}"
        if src:
            labels += f',source="{src}"'
        lines.append(f"bench_mem_bytes{{{labels}}} {float(rec['bytes'])}")
        if rec["ratio"] is not None:
            lines.append(f"bench_mem_ratio{{{labels}}} {float(rec['ratio'])}")
    return ("\n".join(lines) + "\n").encode()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        return

    def _read_json(self) -> dict | None:
        n = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(n) if n else b"{}"
        try:
            return json.loads(raw.decode() or "{}")
        except json.JSONDecodeError:
            self.send_error(400)
            return None

    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] not in ("/metrics", "/"):
            self.send_error(404)
            return
        with LOCK:
            body = _metrics()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        payload = self._read_json()
        if payload is None:
            return
        with LOCK:
            if path == "/phase":
                engine = str(payload.get("engine", ""))
                phase = str(payload.get("phase", ""))
                if (engine, phase) not in PHASE:
                    self.send_error(400)
                    return
                PHASE[(engine, phase)] = 1 if payload.get("active") else 0
            elif path == "/ingest":
                engine = str(payload.get("engine", ""))
                if engine not in INGEST:
                    self.send_error(400)
                    return
                if payload.get("reset"):
                    INGEST[engine] = 0
                    QUERY.clear()
                if payload.get("total") is not None:
                    INGEST[engine] = int(payload["total"])
                else:
                    INGEST[engine] += int(payload.get("samples") or 0)
            elif path == "/query":
                engine = str(payload.get("engine", ""))
                if engine not in INGEST:
                    self.send_error(400)
                    return
                key = (
                    engine,
                    str(payload.get("func", "")),
                    str(payload.get("step", "")),
                    str(payload.get("window", "")),
                )
                prev = QUERY.get(key) or {}
                posted = str(payload.get("query") or "").strip()
                QUERY[key] = {
                    "seconds": float(payload.get("seconds") or 0),
                    "query": posted or str(prev.get("query") or ""),
                }
            elif path == "/reset-query":
                QUERY.clear()
            elif path == "/reload-history":
                _load_history()
            else:
                self.send_error(404)
                return
            _save()
        self.send_response(204)
        self.end_headers()


def main() -> None:
    _load()
    _load_history()
    _refresh_versions()
    threading.Thread(target=_version_loop, name="engine-versions", daemon=True).start()
    threading.Thread(target=_memory_loop, name="memory-breakdown", daemon=True).start()
    host = "0.0.0.0"
    port = int(os.environ.get("PORT", "9101"))
    httpd = ThreadingHTTPServer((host, port), Handler)
    print(f"phase exporter on http://{host}:{port}/metrics", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
