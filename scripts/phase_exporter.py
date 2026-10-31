#!/usr/bin/env python3
"""Prometheus exporter for bench phases, ingest counters, and query latencies."""

from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PHASES = ("insert", "query")
ENGINES = ("clickhouse", "victoriametrics")
STATE_FILE = Path(os.environ.get("STATE_FILE", "/tmp/bench-exporter-state.json"))

LOCK = threading.Lock()
PHASE = {(engine, phase): 0 for engine in ENGINES for phase in PHASES}
INGEST = {engine: 0 for engine in ENGINES}
# (engine, func, step, window) -> seconds
QUERY: dict[tuple[str, str, str, str], float] = {}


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
        QUERY[key] = float(row["seconds"])
    for engine in ENGINES:
        for phase in PHASES:
            PHASE[(engine, phase)] = int(
                data.get("phase", {}).get(engine, {}).get(phase, 0)
            )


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
                "seconds": sec,
            }
            for (e, f, s, w), sec in QUERY.items()
        ],
    }
    STATE_FILE.write_text(json.dumps(payload))


def _esc(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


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
        "# HELP bench_query_duration_seconds Best-of-N query latency from the last bench run",
        "# TYPE bench_query_duration_seconds gauge",
    ]
    for (engine, func, step, window), sec in sorted(QUERY.items()):
        lines.append(
            f'bench_query_duration_seconds{{engine="{_esc(engine)}",'
            f'func="{_esc(func)}",step="{_esc(step)}",window="{_esc(window)}",'
            f'grid="{_esc(step)}/{_esc(window)}"}} {sec}'
        )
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
                QUERY[key] = float(payload.get("seconds") or 0)
            elif path == "/reset-query":
                QUERY.clear()
            else:
                self.send_error(404)
                return
            _save()
        self.send_response(204)
        self.end_headers()


def main() -> None:
    _load()
    host = "0.0.0.0"
    port = int(os.environ.get("PORT", "9101"))
    httpd = ThreadingHTTPServer((host, port), Handler)
    print(f"phase exporter on http://{host}:{port}/metrics", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
