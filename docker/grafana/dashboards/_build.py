#!/usr/bin/env python3
"""Write ch-vm-resources.json. Run from this directory."""

from __future__ import annotations

import json
from pathlib import Path

CH = 'image=~".*ch-vm-promql-bench-clickhouse.*"'
VM = 'image=~".*ch-vm-promql-bench-victoriametrics.*"'


def cpu(image: str) -> str:
    # 1m window: a 10s rate range often has <2 scrapes and is empty.
    return f"rate(container_cpu_usage_seconds_total{{{image},cpu=\"total\"}}[1m])"


def mem(image: str) -> str:
    return f"container_memory_working_set_bytes{{{image}}}"


def gated(expr: str, engine: str, phase: str) -> str:
    return f'({expr}) * on() group_left bench_phase{{engine="{engine}",phase="{phase}"}}'


def qtl(expr: str, engine: str, phase: str, phi: float) -> str:
    return (
        f"quantile_over_time({phi}, "
        f'(({expr}) and on() (bench_phase{{engine="{engine}",phase="{phase}"}} == 1))'
        f"[$__range:10s])"
    )


def peak(expr: str, engine: str, phase: str) -> str:
    return (
        f"max_over_time("
        f'(({expr}) and on() (bench_phase{{engine="{engine}",phase="{phase}"}} == 1))'
        f"[$__range:10s])"
    )


def ds() -> dict:
    return {"type": "prometheus", "uid": "prometheus"}


def timeseries(pid, title, x, y, w, h, unit, targets):
    return {
        "datasource": ds(),
        "fieldConfig": {
            "defaults": {
                "custom": {"fillOpacity": 12, "lineWidth": 2, "spanNulls": True},
                "min": 0,
                "unit": unit,
            }
        },
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "id": pid,
        "title": title,
        "type": "timeseries",
        "targets": targets,
    }


def stat(pid, title, x, y, w, h, unit, expr, decimals, instant=False, calc="max"):
    opts = {"graphMode": "none", "reduceOptions": {"calcs": [calc]}}
    tgt = {"expr": expr, "legendFormat": "v", "refId": "A"}
    if instant:
        tgt["instant"] = True
        opts["reduceOptions"] = {"calcs": ["lastNotNull"]}
    return {
        "datasource": ds(),
        "fieldConfig": {"defaults": {"decimals": decimals, "unit": unit}},
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "id": pid,
        "options": opts,
        "title": title,
        "type": "stat",
        "targets": [tgt],
    }


def row(pid, title, y):
    return {
        "collapsed": False,
        "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
        "id": pid,
        "title": title,
        "type": "row",
    }


def tgt(expr, legend, ref):
    return {"expr": expr, "legendFormat": legend, "refId": ref}


panels = []
pid = 1

# Insert
panels.append(row(pid, "Insert (remote_write)", 0)); pid += 1
panels.append(
    timeseries(
        pid,
        "Write speed (samples/s, ~10s)",
        0, 1, 24, 8,
        "ops",
        [
            tgt('rate(bench_ingest_samples_total{engine="clickhouse"}[20s])', "ClickHouse", "A"),
            tgt('rate(bench_ingest_samples_total{engine="victoriametrics"}[20s])', "VictoriaMetrics", "B"),
        ],
    )
)
pid += 1
panels.append(
    timeseries(
        pid, "CPU during insert (1m rate, cores)", 0, 9, 12, 8, "short",
        [
            tgt(gated(cpu(CH), "clickhouse", "insert"), "ClickHouse", "A"),
            tgt(gated(cpu(VM), "victoriametrics", "insert"), "VictoriaMetrics", "B"),
        ],
    )
)
pid += 1
panels.append(
    timeseries(
        pid, "Memory during insert (working set)", 12, 9, 12, 8, "bytes",
        [
            tgt(gated(mem(CH), "clickhouse", "insert"), "ClickHouse", "A"),
            tgt(gated(mem(VM), "victoriametrics", "insert"), "VictoriaMetrics", "B"),
        ],
    )
)
pid += 1

# insert CPU stats: peak / p50 / p90 × 2 engines
insert_cpu = [
    ("Insert peak CPU · ClickHouse", peak(cpu(CH), "clickhouse", "insert"), True, "lastNotNull"),
    ("Insert p50 CPU · ClickHouse", qtl(cpu(CH), "clickhouse", "insert", 0.5), True, "lastNotNull"),
    ("Insert p90 CPU · ClickHouse", qtl(cpu(CH), "clickhouse", "insert", 0.9), True, "lastNotNull"),
    ("Insert peak CPU · VictoriaMetrics", peak(cpu(VM), "victoriametrics", "insert"), True, "lastNotNull"),
    ("Insert p50 CPU · VictoriaMetrics", qtl(cpu(VM), "victoriametrics", "insert", 0.5), True, "lastNotNull"),
    ("Insert p90 CPU · VictoriaMetrics", qtl(cpu(VM), "victoriametrics", "insert", 0.9), True, "lastNotNull"),
]
for i, (title, expr, instant, calc) in enumerate(insert_cpu):
    panels.append(stat(pid, title, i * 4, 17, 4, 4, "short", expr, 2, instant, calc))
    pid += 1

insert_mem = [
    ("Insert peak memory · ClickHouse", peak(mem(CH), "clickhouse", "insert"), True, "lastNotNull"),
    ("Insert p50 memory · ClickHouse", qtl(mem(CH), "clickhouse", "insert", 0.5), True, "lastNotNull"),
    ("Insert p90 memory · ClickHouse", qtl(mem(CH), "clickhouse", "insert", 0.9), True, "lastNotNull"),
    ("Insert peak memory · VictoriaMetrics", peak(mem(VM), "victoriametrics", "insert"), True, "lastNotNull"),
    ("Insert p50 memory · VictoriaMetrics", qtl(mem(VM), "victoriametrics", "insert", 0.5), True, "lastNotNull"),
    ("Insert p90 memory · VictoriaMetrics", qtl(mem(VM), "victoriametrics", "insert", 0.9), True, "lastNotNull"),
]
for i, (title, expr, instant, calc) in enumerate(insert_mem):
    panels.append(stat(pid, title, i * 4, 21, 4, 4, "bytes", expr, 1, instant, calc))
    pid += 1

# Query resources
panels.append(row(pid, "Query (PromQL / prometheusQuery)", 25)); pid += 1
panels.append(
    timeseries(
        pid, "CPU during query (1m rate)", 0, 26, 12, 8, "short",
        [
            tgt(gated(cpu(CH), "clickhouse", "query"), "ClickHouse", "A"),
            tgt(gated(cpu(VM), "victoriametrics", "query"), "VictoriaMetrics", "B"),
        ],
    )
)
pid += 1
panels.append(
    timeseries(
        pid, "Memory during query (working set)", 12, 26, 12, 8, "bytes",
        [
            tgt(gated(mem(CH), "clickhouse", "query"), "ClickHouse", "A"),
            tgt(gated(mem(VM), "victoriametrics", "query"), "VictoriaMetrics", "B"),
        ],
    )
)
pid += 1

query_cpu = [
    ("Query peak CPU · ClickHouse", peak(cpu(CH), "clickhouse", "query"), True, "lastNotNull"),
    ("Query p50 CPU · ClickHouse", qtl(cpu(CH), "clickhouse", "query", 0.5), True, "lastNotNull"),
    ("Query p90 CPU · ClickHouse", qtl(cpu(CH), "clickhouse", "query", 0.9), True, "lastNotNull"),
    ("Query peak CPU · VictoriaMetrics", peak(cpu(VM), "victoriametrics", "query"), True, "lastNotNull"),
    ("Query p50 CPU · VictoriaMetrics", qtl(cpu(VM), "victoriametrics", "query", 0.5), True, "lastNotNull"),
    ("Query p90 CPU · VictoriaMetrics", qtl(cpu(VM), "victoriametrics", "query", 0.9), True, "lastNotNull"),
]
for i, (title, expr, instant, calc) in enumerate(query_cpu):
    panels.append(stat(pid, title, i * 4, 34, 4, 4, "short", expr, 2, instant, calc))
    pid += 1

query_mem = [
    ("Query peak memory · ClickHouse", peak(mem(CH), "clickhouse", "query"), True, "lastNotNull"),
    ("Query p50 memory · ClickHouse", qtl(mem(CH), "clickhouse", "query", 0.5), True, "lastNotNull"),
    ("Query p90 memory · ClickHouse", qtl(mem(CH), "clickhouse", "query", 0.9), True, "lastNotNull"),
    ("Query peak memory · VictoriaMetrics", peak(mem(VM), "victoriametrics", "query"), True, "lastNotNull"),
    ("Query p50 memory · VictoriaMetrics", qtl(mem(VM), "victoriametrics", "query", 0.5), True, "lastNotNull"),
    ("Query p90 memory · VictoriaMetrics", qtl(mem(VM), "victoriametrics", "query", 0.9), True, "lastNotNull"),
]
for i, (title, expr, instant, calc) in enumerate(query_mem):
    panels.append(stat(pid, title, i * 4, 38, 4, 4, "bytes", expr, 1, instant, calc))
    pid += 1

# Query latency comparison
panels.append(row(pid, "over_time query latency (use Latency function above)", 42))
pid += 1
panels.append(
    {
        "datasource": ds(),
        "description": "Filtered by the Latency function dropdown. Insert/query CPU and memory ignore it.",
        "fieldConfig": {
            "defaults": {"decimals": 3},
            "overrides": [
                {"matcher": {"id": "byName", "options": "function"}, "properties": [{"id": "custom.width", "value": 220}]},
                {"matcher": {"id": "byName", "options": "step"}, "properties": [{"id": "custom.width", "value": 80}, {"id": "unit", "value": "none"}]},
                {"matcher": {"id": "byName", "options": "window"}, "properties": [{"id": "custom.width", "value": 90}, {"id": "unit", "value": "none"}]},
                {"matcher": {"id": "byName", "options": "ClickHouse"}, "properties": [{"id": "unit", "value": "s"}]},
                {"matcher": {"id": "byName", "options": "VictoriaMetrics"}, "properties": [{"id": "unit", "value": "s"}]},
            ],
        },
        "gridPos": {"h": 14, "w": 24, "x": 0, "y": 43},
        "id": pid,
        "title": "$func · step × window · ClickHouse vs VictoriaMetrics",
        "type": "table",
        "targets": [
            {
                "expr": 'bench_query_duration_seconds{func=~"$func"}',
                "format": "time_series",
                "instant": True,
                "legendFormat": "{{engine}}",
                "refId": "A",
            }
        ],
        "transformations": [
            {
                "id": "joinByLabels",
                "options": {"join": ["func", "step", "window"], "value": "engine"},
            },
            {
                "id": "organize",
                "options": {
                    "indexByName": {
                        "func": 0,
                        "step": 1,
                        "window": 2,
                        "clickhouse": 3,
                        "victoriametrics": 4,
                    },
                    "renameByName": {
                        "func": "function",
                        "step": "step",
                        "window": "window",
                        "clickhouse": "ClickHouse",
                        "victoriametrics": "VictoriaMetrics",
                    },
                },
            },
            {"id": "sortBy", "options": {"fields": {}, "sort": [{"field": "function"}]}},
        ],
        "options": {"showHeader": True, "footer": {"enablePagination": True}},
    }
)
pid += 1
panels.append(
    {
        "datasource": ds(),
        "fieldConfig": {
            "defaults": {
                "custom": {"fillOpacity": 60, "lineWidth": 1},
                "decimals": 3,
                "min": 0,
                "unit": "s",
            },
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": "grid"},
                    "properties": [
                        {"id": "unit", "value": "none"},
                        {"id": "custom.width", "value": 120},
                    ],
                },
                {
                    "matcher": {"id": "byName", "options": "clickhouse"},
                    "properties": [
                        {"id": "displayName", "value": "ClickHouse"},
                        {"id": "color", "value": {"fixedColor": "#73BF69", "mode": "fixed"}},
                    ],
                },
                {
                    "matcher": {"id": "byName", "options": "victoriametrics"},
                    "properties": [
                        {"id": "displayName", "value": "VictoriaMetrics"},
                        {"id": "color", "value": {"fixedColor": "#F2CC0C", "mode": "fixed"}},
                    ],
                },
            ],
        },
        "gridPos": {"h": 10, "w": 24, "x": 0, "y": 57},
        "id": pid,
        "title": "$func · latency by step/window",
        "type": "barchart",
        "options": {
            "orientation": "vertical",
            "xTickLabelRotation": 0,
            "showValue": "auto",
            "stacking": "none",
            "xField": "grid",
            "groupWidth": 0.7,
            "barWidth": 0.8,
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi"},
        },
        "targets": [
            {
                "expr": 'bench_query_duration_seconds{func=~"$func"}',
                "format": "time_series",
                "instant": True,
                "legendFormat": "{{engine}}",
                "refId": "A",
            }
        ],
        "transformations": [
            {
                "id": "joinByLabels",
                "options": {"join": ["grid"], "value": "engine"},
            },
            {
                "id": "organize",
                "options": {
                    "excludeByName": {
                        "Time": True,
                        "func": True,
                        "step": True,
                        "window": True,
                    },
                    "indexByName": {
                        "grid": 0,
                        "clickhouse": 1,
                        "victoriametrics": 2,
                    },
                },
            },
            {"id": "sortBy", "options": {"fields": {}, "sort": [{"field": "grid"}]}},
        ],
    }
)

dash = {
    "annotations": {
        "list": [
            {
                "builtIn": 1,
                "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                "enable": True,
                "hide": True,
                "iconColor": "rgba(0, 211, 255, 1)",
                "name": "Annotations & Alerts",
                "type": "dashboard",
            }
        ]
    },
    "editable": True,
    "fiscalYearStartMonth": 0,
    "graphTooltip": 1,
    "links": [],
    "liveNow": True,
    "panels": panels,
    "refresh": "10s",
    "schemaVersion": 39,
    "tags": ["clickhouse", "victoriametrics", "cadvisor", "bench"],
    "templating": {
        "list": [
            {
                "name": "func",
                "label": "Latency function",
                "type": "query",
                "datasource": ds(),
                "definition": "label_values(bench_query_duration_seconds, func)",
                "query": "label_values(bench_query_duration_seconds, func)",
                "refresh": 2,
                "includeAll": True,
                "multi": False,
                "allValue": ".*",
                "hide": 0,
                "current": {"text": "sum_over_time", "value": "sum_over_time"},
            }
        ]
    },
    "time": {"from": "now-1h", "to": "now"},
    "timepicker": {},
    "timezone": "browser",
    "title": "CH vs VM · insert/query CPU & memory",
    "uid": "ch-vm-resources",
    "version": 2,
}

out = Path(__file__).with_name("ch-vm-resources.json")
out.write_text(json.dumps(dash, indent=2) + "\n")
print(f"wrote {out} panels={len(panels)}")
