#!/usr/bin/env python3
"""Write provisioned Grafana dashboards. Run from this directory."""

from __future__ import annotations

import json
import analysis
import rollup
from pathlib import Path

CH = 'name="bench-clickhouse"'
VM = 'name="bench-victoriametrics"'


def cpu(name_selector: str) -> str:
    return (
        f'rate(container_cpu_usage_seconds_total{{{name_selector},cpu="total"}}[20s])'
    )


def mem(name_selector: str) -> str:
    return f"container_memory_working_set_bytes{{{name_selector}}}"


def with_version(expr: str, engine: str) -> str:
    return (
        f'({expr}) * on() group_left(version) '
        f'bench_engine_info{{engine="{engine}"}}'
    )


def engine_legend(engine: str) -> str:
    if engine == "clickhouse":
        return "ClickHouse {{version}}"
    return "VictoriaMetrics {{version}}"


def gated(expr: str, engine: str, phase: str) -> str:
    return with_version(
        f'({expr}) and on() (bench_phase{{engine="{engine}",phase="{phase}"}} == 1)',
        engine,
    )


def qtl(expr: str, engine: str, phase: str, phi: float) -> str:
    return (
        f"quantile_over_time({phi}, "
        f'(({expr}) and on() (bench_phase{{engine="{engine}",phase="{phase}"}} == 1))'
        f"[$__range:5s])"
    )


def peak(expr: str, engine: str, phase: str) -> str:
    return (
        f"max_over_time("
        f'(({expr}) and on() (bench_phase{{engine="{engine}",phase="{phase}"}} == 1))'
        f"[$__range:5s])"
    )


def ds() -> dict:
    return {"type": "prometheus", "uid": "prometheus"}


def ch_ds() -> dict:
    return {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}


def timeseries(pid, title, x, y, w, h, unit, targets, *, bars=False):
    custom = {"fillOpacity": 12, "lineWidth": 2, "spanNulls": False}
    if bars:
        custom = {
            "drawStyle": "bars",
            "fillOpacity": 70,
            "lineWidth": 1,
            "barAlignment": 0,
            "spanNulls": False,
        }
    return {
        "datasource": ds(),
        "fieldConfig": {
            "defaults": {
                "custom": custom,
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


def annotations() -> dict:
    return {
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
    }


def piechart(pid, title, x, y, w, h, expr, legend, description=""):
    return {
        "datasource": ds(),
        "description": description,
        "fieldConfig": {"defaults": {"decimals": 1, "unit": "bytes"}},
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "id": pid,
        "options": {
            "displayLabels": ["percent"],
            "legend": {
                "displayMode": "table",
                "placement": "right",
                "showLegend": True,
                "values": ["percent", "value"],
            },
            "pieType": "pie",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "tooltip": {"mode": "single", "sort": "desc"},
        },
        "targets": [
            {
                "expr": expr,
                "format": "time_series",
                "instant": True,
                "legendFormat": legend,
                "refId": "A",
            }
        ],
        "title": title,
        "type": "piechart",
    }


def ratio_table(pid, title, x, y, w, h, expr, description=""):
    return {
        "datasource": ds(),
        "description": description,
        "fieldConfig": {
            "defaults": {
                "decimals": 2,
                "unit": "percentunit",
                "custom": {"align": "auto"},
            }
        },
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "id": pid,
        "options": {"showHeader": True, "sortBy": [{"displayName": "Value", "desc": True}]},
        "targets": [
            {
                "expr": expr,
                "format": "table",
                "instant": True,
                "refId": "A",
            }
        ],
        "title": title,
        "transformations": [
            {
                "id": "organize",
                "options": {
                    "excludeByName": {
                        "Time": True,
                        "__name__": True,
                        "job": True,
                        "instance": True,
                        "engine": True,
                        "source": True,
                    },
                    "renameByName": {
                        "Value": "Share of RSS",
                    },
                },
            }
        ],
        "type": "table",
    }


def dash_link(title: str, uid: str) -> dict:
    return {
        "asDropdown": False,
        "icon": "dashboard",
        "includeVars": True,
        "keepTime": True,
        "tags": [],
        "targetBlank": False,
        "title": title,
        "tooltip": "",
        "type": "link",
        "url": f"/d/{uid}",
    }


def resource_panels() -> list:
    panels = []
    pid = 1
    panels.append(row(pid, "Insert (remote_write)", 0))
    pid += 1
    panels.append(
        timeseries(
            pid,
            "Write speed (samples/s, 20s rate)",
            0,
            1,
            24,
            8,
            "ops",
            [
                tgt(
                    with_version(
                        'rate(bench_ingest_samples_total{engine="clickhouse"}[20s])',
                        "clickhouse",
                    ),
                    engine_legend("clickhouse"),
                    "A",
                ),
                tgt(
                    with_version(
                        'rate(bench_ingest_samples_total{engine="victoriametrics"}[20s])',
                        "victoriametrics",
                    ),
                    engine_legend("victoriametrics"),
                    "B",
                ),
            ],
        )
    )
    pid += 1
    panels.append(
        timeseries(
            pid,
            "CPU during insert (20s rate, cores)",
            0,
            9,
            12,
            8,
            "short",
            [
                tgt(
                    gated(cpu(CH), "clickhouse", "insert"),
                    engine_legend("clickhouse"),
                    "A",
                ),
                tgt(
                    gated(cpu(VM), "victoriametrics", "insert"),
                    engine_legend("victoriametrics"),
                    "B",
                ),
            ],
        )
    )
    pid += 1
    panels.append(
        timeseries(
            pid,
            "Memory during insert (working set)",
            12,
            9,
            12,
            8,
            "bytes",
            [
                tgt(
                    gated(mem(CH), "clickhouse", "insert"),
                    engine_legend("clickhouse"),
                    "A",
                ),
                tgt(
                    gated(mem(VM), "victoriametrics", "insert"),
                    engine_legend("victoriametrics"),
                    "B",
                ),
            ],
        )
    )
    pid += 1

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

    panels.append(row(pid, "Query (HTTP query_range · alternating engines)", 25))
    pid += 1
    panels.append(
        timeseries(
            pid,
            "CPU during query (20s rate)",
            0,
            26,
            12,
            8,
            "short",
            [
                tgt(
                    gated(cpu(CH), "clickhouse", "query"),
                    engine_legend("clickhouse"),
                    "A",
                ),
                tgt(
                    gated(cpu(VM), "victoriametrics", "query"),
                    engine_legend("victoriametrics"),
                    "B",
                ),
            ],
        )
    )
    pid += 1
    panels.append(
        timeseries(
            pid,
            "Memory during query (working set)",
            12,
            26,
            12,
            8,
            "bytes",
            [
                tgt(
                    gated(mem(CH), "clickhouse", "query"),
                    engine_legend("clickhouse"),
                    "A",
                ),
                tgt(
                    gated(mem(VM), "victoriametrics", "query"),
                    engine_legend("victoriametrics"),
                    "B",
                ),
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
    return panels


def dashboard(
    *,
    title: str,
    uid: str,
    panels: list,
    templating: list,
    links: list,
    version: int,
    refresh: str = "5s",
) -> dict:
    return {
        "annotations": annotations(),
        "editable": True,
        "fiscalYearStartMonth": 0,
        "graphTooltip": 1,
        "links": links,
        "liveNow": True,
        "panels": panels,
        "refresh": refresh,
        "schemaVersion": 39,
        "tags": ["clickhouse", "victoriametrics", "cadvisor", "bench"],
        "templating": {"list": templating},
        "time": {"from": "now-1h", "to": "now"},
        "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m", "5m"]},
        "timezone": "browser",
        "title": title,
        "uid": uid,
        "version": version,
    }


def ch_sql_timeseries_tgt(sql: str, ref: str) -> dict:
    return {
        "datasource": ch_ds(),
        "editorType": "sql",
        "format": 0,
        "queryType": "timeseries",
        "rawQuery": True,
        "rawSql": sql,
        "refId": ref,
    }


def metric_log_gauge_sql(metric: str) -> str:
    col = f"CurrentMetric_{metric}"
    return (
        f"SELECT event_time AS time, {col} AS `{metric}` "
        f"FROM system.metric_log "
        f"WHERE $__timeFilter(event_time) "
        f"ORDER BY event_time"
    )


def ch_sql_timeseries(pid, title, x, y, w, h, unit, sql, description=""):
    panel = timeseries(
        pid,
        title,
        x,
        y,
        w,
        h,
        unit,
        [ch_sql_timeseries_tgt(sql, "A")],
        bars=True,
    )
    panel["datasource"] = ch_ds()
    panel["description"] = description
    panel["fieldConfig"]["defaults"]["custom"]["spanNulls"] = False
    return panel


def ch_async_insert_panels() -> list:
    desc = (
        "1s CurrentMetric_* from system.metric_log "
        "(collect_interval_milliseconds=1000). These are gauges, not rates."
    )
    specs = (
        ("AsynchronousInsertQueueSize", "short", 0, 1),
        ("AsynchronousInsertQueueBytes", "bytes", 12, 1),
        ("PendingAsyncInsert", "short", 0, 11),
        ("AsynchronousInsertThreadsActive", "short", 12, 11),
    )
    panels = [row(1, "system.metric_log · 1s", 0)]
    pid = 2
    for metric, unit, x, y in specs:
        panels.append(
            ch_sql_timeseries(
                pid,
                metric,
                x,
                y,
                12,
                10,
                unit,
                metric_log_gauge_sql(metric),
                desc,
            )
        )
        pid += 1
    return panels


CH_CACHE_HISTOGRAMS = (
    "MarkCacheBytes",
    "CompiledExpressionCacheBytes",
    "SerializationCacheBytesInMemoryAllocated",
    "IndexMarkCacheBytes",
    "QueryCacheBytes",
    "UncompressedCacheBytes",
    "PageCacheBytes",
    "PrimaryIndexCacheBytes",
    "StatisticsCacheBytes",
    "TimeSeriesTagsDeduplicationCacheBytes",
)


def ch_memory_panels() -> list:
    desc = (
        "Label metric= is the ClickHouse name from system.asynchronous_metrics "
        "or system.metrics. Ratio is vs MemoryResident."
    )
    panels = []
    pid = 1
    panels.append(row(pid, "ClickHouse", 0))
    pid += 1
    for i, metric in enumerate(
        ("MemoryResident", "MemoryTracking", "QueriesMemoryUsage")
    ):
        panels.append(
            stat(
                pid,
                metric,
                i * 8,
                1,
                8,
                4,
                "bytes",
                f'bench_mem_bytes{{engine="clickhouse",metric="{metric}"}}',
                1,
                True,
                "lastNotNull",
            )
        )
        pid += 1
    panels.append(
        timeseries(
            pid,
            "MemoryResident / MemoryTracking / jemalloc.allocated / QueriesMemoryUsage",
            0,
            5,
            24,
            8,
            "bytes",
            [
                tgt(
                    'bench_mem_bytes{engine="clickhouse",metric=~"MemoryResident|MemoryTracking|TrackedMemory|jemalloc[.]allocated|jemalloc[.]resident|QueriesMemoryUsage|QueriesPeakMemoryUsage"}',
                    "{{metric}}",
                    "A",
                )
            ],
        )
    )
    pid += 1
    cache_re = "|".join(CH_CACHE_HISTOGRAMS)
    panels.append(
        timeseries(
            pid,
            "Caches · change in bytes per second",
            0,
            13,
            24,
            10,
            "Bps",
            [
                tgt(
                    f'deriv(bench_mem_bytes{{engine="clickhouse",metric=~"{cache_re}"}}[$__rate_interval])',
                    "{{metric}}",
                    "A",
                )
            ],
            bars=True,
        )
    )
    pid += 1
    panels.append(
        ratio_table(
            pid,
            "All collected metrics · share of MemoryResident",
            0,
            23,
            24,
            14,
            'bench_mem_ratio{engine="clickhouse"}',
            desc,
        )
    )
    return panels


def vm_memory_panels() -> list:
    desc = (
        "Label metric= is the name from VictoriaMetrics /metrics. "
        "vm_cache_size_bytes keeps its original type= label. Ratio vs process_resident_memory_bytes."
    )
    panels = []
    pid = 1
    panels.append(row(pid, "VictoriaMetrics", 0))
    pid += 1
    for i, metric in enumerate(
        (
            "process_resident_memory_bytes",
            "go_memstats_heap_inuse_bytes",
            "go_memstats_sys_bytes",
        )
    ):
        panels.append(
            stat(
                pid,
                metric,
                i * 8,
                1,
                8,
                4,
                "bytes",
                f'bench_mem_bytes{{engine="victoriametrics",metric="{metric}"}}',
                1,
                True,
                "lastNotNull",
            )
        )
        pid += 1
    panels.append(
        timeseries(
            pid,
            "process_resident_memory_bytes / go_memstats_heap_inuse_bytes",
            0,
            5,
            24,
            8,
            "bytes",
            [
                tgt(
                    'bench_mem_bytes{engine="victoriametrics",metric=~"process_resident_memory_bytes|go_memstats_heap_inuse_bytes|go_memstats_sys_bytes"}',
                    "{{metric}}",
                    "A",
                )
            ],
        )
    )
    pid += 1
    panels.append(
        timeseries(
            pid,
            "vm_cache_size_bytes · B/s",
            0,
            13,
            24,
            8,
            "Bps",
            [
                tgt(
                    'deriv(bench_mem_bytes{engine="victoriametrics",metric="vm_cache_size_bytes"}[$__rate_interval])',
                    "{{type}}",
                    "A",
                )
            ],
            bars=True,
        )
    )
    pid += 1
    panels.append(
        ratio_table(
            pid,
            "All collected metrics · share of process_resident_memory_bytes",
            0,
            21,
            24,
            14,
            'bench_mem_ratio{engine="victoriametrics"}',
            desc,
        )
    )
    return panels


def write_dash(name: str, dash: dict) -> None:
    out = Path(__file__).with_name(name)
    out.write_text(json.dumps(dash, indent=2) + "\n")
    print(f"wrote {out} panels={len(dash['panels'])} uid={dash['uid']}")


def main() -> None:
    reports = [
        ("ch-vm-overview", "Benchmark Overview", analysis.overview),
        ("ch-vm-write", "Write amplification", analysis.writes),
        ("ch-vm-query-latency", "Query latency & correctness", analysis.latency),
        ("ch-vm-history", "History · A/B", analysis.history),
        ("ch-vm-rollup", "Rollup cache", rollup.build),
    ]
    live = [
        ("ch-vm-resources", "CPU & memory", resource_panels, "5s"),
        ("ch-memory", "CH memory", ch_memory_panels, "5s"),
        ("vm-memory", "VM memory", vm_memory_panels, "5s"),
        ("ch-async-insert", "CH async insert", ch_async_insert_panels, "5s"),
    ]
    links = [dash_link(title, uid) for uid, title, *_ in reports + live]
    for uid, title, build in reports:
        panels, variables = build()
        write_dash(uid + ".json", dashboard(title="CH vs VM · " + title, uid=uid, panels=panels,
                                           templating=variables, links=[link for link in links if link["title"] != title], version=5, refresh=""))
    for uid, title, build, refresh in live:
        write_dash(uid + ".json", dashboard(title="CH vs VM · " + title, uid=uid, panels=build(),
                                           templating=[], links=[link for link in links if link["title"] != title], version=5, refresh=refresh))


if __name__ == "__main__":
    main()
