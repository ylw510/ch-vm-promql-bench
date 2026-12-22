"""Project benchmark records into bounded Prometheus gauges and typed Grafana files."""
import hashlib
import json
import math
import os
from collections import Counter
from pathlib import Path
from statistics import median

STATUSES = ("passed", "semantic_diff", "label_diff", "precision_diff", "invalid_input", "failed", "unchecked", "legacy")
CHECK_FIELDS = "points value_bad early_points early_bad full_points full_bad ch_bad vm_bad input_series"
ENGINES = ("clickhouse", "victoriametrics")
INGEST = ("samples_per_second seconds samples requests connections wire_payload_bytes "
          "payload_bytes_per_second client_cpu_seconds p50_ms p95_ms p99_ms failed retries "
          "tail_probe_seconds").split()
PARTS = ("new_parts new_bytes merges merge_bytes merge_bytes_at_ack active_parts active_bytes "
         "post_ack_merge_seconds wa wa_at_ack avg_part_bytes errors").split()
DIAGNOSTICS = ("query_duration_ms read_rows read_bytes cpu_us memory_usage selected_marks "
               "selected_parts compressed_bytes os_read_bytes file_opens").split()
RESOURCES = ("duration_seconds cpu_seconds cpu_per_million avg_cores rss_peak_bytes cpu_p50 "
             "cpu_p90 cpu_peak mem_p50 mem_p90 mem_peak observations").split()
SCHEMAS = {
    "runs": ("run started ch_version vm_version mode timing dataset_id load_id query_key environment profile reference_version window_phase",
             "series samples_per_series total_samples step_ms batch_series batch_points workers rate_limit "
             "iters semantic_diff label_diff precision_diff invalid_input passed failed unchecked legacy timed timeout_ms adaptive max_bytes flushes avg_samples observation_seconds"),
    "ingest": ("run engine", " ".join(INGEST)),
    "parts": ("run target", " ".join(PARTS)),
    "resources": ("run engine phase source", " ".join(RESOURCES)),
    "cells": ("run scenario family func status reason error ch_promql vm_promql input_kind ch_ref vm_ref reference_version verification",
              "step window ch_ms vm_ms ratio logical_samples read_amp log_count expected_logs "
              "vm_execution_ms " + CHECK_FIELDS + " " + " ".join(DIAGNOSTICS)),
}


def number(value):
    if value is None or value == "":
        return None
    n = float(value)
    return n if math.isfinite(n) else None


def fields(row, names):
    return {name: number(row.get(name)) for name in names}


def midpoint(values):
    valid = [n for v in values if (n := number(v)) is not None]
    return median(valid) if valid else None


def reason(error):
    if not error:
        return ""
    for term in ("label", "timestamp", "grid", "value", "count", "http", "timeout", "series"):
        if term in error.lower():
            return term
    return "other"


def signature(*values):
    if any(v is None or v == "" for v in values):
        return ""
    return json.dumps(values, separators=(",", ":"))


def cell_row(rec, cell):
    func = cell["func"]
    scenario = "full_scan" if func.startswith("full_") else rec.get("query_mode", "unknown")
    status = cell.get("status", "legacy")
    error = cell.get("error") or cell.get("detail") or ""
    logs = [row for row in cell.get("ch_query_log", []) if row]
    stats = {key: midpoint(row.get(key) for row in logs) for key in DIAGNOSTICS}
    logical = rec.get("samples_per_series") if scenario == "single" else (
        rec.get("total_samples") if scenario in ("all", "full_scan") else None)
    if scenario == "all" and cell.get("input_series") and rec.get("samples_per_series"):
        logical = cell["input_series"] * rec["samples_per_series"]
    ch, vm = number(cell.get("ch_ms")), number(cell.get("vm_ms"))
    ratio = ch / vm if status == "passed" and ch is not None and vm and vm > 0 else None
    family = cell.get("family") or ("full_scan" if scenario == "full_scan" else "legacy")
    return dict(run=rec["run"], scenario=scenario, family=family, func=func, status=status, reason=reason(error) if status == "failed" else status,
                verification=("rechecked" if "first_attempt" in cell else
                              "reviewed" if "reference_version" in cell else
                              "three-way" if cell.get("ch_ref") and cell["ch_ref"] != "off" else
                              "paired" if cell.get("ch_ref") == "off" else "archived"),
                input_kind=cell.get("input_kind"), reference_version=cell.get("reference_version", rec.get("reference_version")),
                ch_ref=cell.get("ch_ref"), vm_ref=cell.get("vm_ref"), **fields(cell, CHECK_FIELDS.split()),
                error=error, step=cell["step"], window=cell["window"], ch_ms=ch, vm_ms=vm, ratio=ratio,
                logical_samples=logical, log_count=len(logs), expected_logs=len(cell.get("ch_query_ids", [])),
                read_amp=stats["read_rows"] / logical if logical and stats["read_rows"] is not None else None,
                vm_execution_ms=midpoint(cell.get("vm_execution_ms", [])),
                ch_promql=cell.get("ch_promql", cell.get("query", "")),
                vm_promql=cell.get("vm_promql", cell.get("query", "")), **stats)


def reviewed_record(path):
    """Attach a later audit to the exact archived payload without changing its timings."""
    raw = path.read_bytes()
    rec = json.loads(raw)
    review = path.parent / "reviews" / path.name
    if not review.is_file():
        return rec
    evidence = json.loads(review.read_text())
    if hashlib.sha256(raw).hexdigest() != evidence["sha256"]:
        raise ValueError(f"Review does not match {path.name}")
    failed = {(q["func"], q["step"], q["window"]): q for q in rec["queries"] if q.get("status") == "failed"}
    for row in evidence["checks"]:
        key = row["func"], row["step"], row["window"]
        if key not in failed or row["status"] not in {"semantic_diff", "precision_diff", "label_diff", "invalid_input"}:
            raise ValueError(f"Invalid review for {path.name} {key}")
        cell = failed.pop(key)
        for field in (*CHECK_FIELDS.split(), "input_kind", "ch_ref", "vm_ref", "status"):
            cell[field] = row[field]
        cell["reference_version"] = evidence["reference_version"]
        cell["error"] = "Reviewed · " + cell.get("error", "")
    return rec


def project(rec):
    run = rec["run"]
    dataset = rec.get("dataset") or {}
    ingest = rec.get("ingest") or {}
    parts = (ingest.get("clickhouse") or {}).get("parts") or {}
    settings = parts.get("settings") or {}
    flush = parts.get("async_insert") or {}
    cells = [cell_row(rec, c) for c in rec.get("queries") or []]
    counts = Counter(c["status"] for c in cells)
    digest = dataset.get("sha256", "")
    mode = rec.get("query_mode", "")
    step = dataset.get("step_ms", rec.get("step_ms"))
    main = {k: rec.get(k) for k in ("started", "ch_version", "vm_version", "timing", "series",
                                     "samples_per_series", "total_samples", "workers", "rate_limit", "iters")}
    phase = rec.get("window_phase", "both")
    main.update(window_phase=phase, profile=rec.get("profile"), reference_version=rec.get("reference_version"), run=run, dataset_id=digest, mode=mode, step_ms=step,
                environment=rec.get("environment", rec.get("measurement", "")),
                load_id=signature(digest, rec.get("workers"), rec.get("rate_limit")),
                query_key=signature(digest, mode, rec.get("timing"), rec.get("iters"), step, phase),
                batch_series=dataset.get("series_per_request"), batch_points=dataset.get("samples_per_series_per_request"),
                timeout_ms=settings.get("async_insert_busy_timeout_max_ms"),
                adaptive=settings.get("async_insert_use_adaptive_busy_timeout"),
                max_bytes=settings.get("async_insert_max_data_size"), flushes=flush.get("flushes"),
                avg_samples=flush.get("avg_samples"), observation_seconds=parts.get("observation_seconds"),
                timed=sum(c["ratio"] is not None for c in cells),
                **{key: counts[key] for key in STATUSES})
    resources = []
    for engine, phases in (rec.get("resources") or {}).items():
        for phase, row in phases.items():
            source = row.get("source", "proc" if "cpu_seconds" in row else "cadvisor")
            stats = fields(row, RESOURCES)
            if source == "proc" and stats["rss_peak_bytes"] is None:
                stats["rss_peak_bytes"] = stats.pop("mem_peak")
                stats["mem_p50"] = stats["mem_p90"] = None
            resources.append(dict(run=run, engine=engine, phase=phase, source=source, **stats))
    return {
        "runs": [main], "cells": cells, "resources": resources,
        "ingest": [dict(run=run, engine=e, **fields(r, INGEST)) for e, r in ingest.items() if r],
        "parts": [dict(run=run, target=t, **fields(r, PARTS)) for t, r in (parts.get("tables") or {}).items()],
    }


def snapshots(folder: Path, records):
    """Publish one complete file at a time, including schemas for an empty history."""
    folder.mkdir(parents=True, exist_ok=True)
    tables = {name: [] for name in SCHEMAS}
    for rec in records:
        for name, rows in project(rec).items():
            tables[name].extend(rows)
    for name, (strings, numbers) in SCHEMAS.items():
        text, nums = strings.split(), numbers.split()
        path = folder / (name + ".jsonl")
        tmp = path.with_suffix(".tmp")
        with tmp.open("w") as out:
            print(json.dumps(text + nums), file=out)
            print(json.dumps(["String"] * len(text) + ["Nullable(Float64)"] * len(nums)), file=out)
            for row in tables[name]:
                values = [str(row.get(k) or "") for k in text] + [number(row.get(k)) for k in nums]
                print(json.dumps(values, allow_nan=False), file=out)
        os.replace(tmp, path)


def gauges(rec, esc):
    data = project(rec)
    run = esc(rec["run"])

    def emit(prefix, row, keys, **tags):
        labels = "".join(f',{k}="{esc(str(v))}"' for k, v in tags.items())
        for k in keys:
            value = number(row.get(k))
            if value is not None:
                name = k
                if k.endswith(("_ms", "_us")):
                    name = k[:-3] + "_seconds"
                    value /= 1e3 if k.endswith("_ms") else 1e6
                yield f'bench_history_{prefix}{name}{{run="{run}"{labels}}} {value}'

    main = data["runs"][0]
    yield from emit("async_", main, ("flushes", "avg_samples", "timeout_ms", "max_bytes", "adaptive"))
    for status in STATUSES:
        yield f'bench_history_query_cells{{run="{run}",status="{status}"}} {main[status]}'
    for row in data["ingest"]:
        yield from emit("ingest_", row, INGEST[1:], engine=row["engine"])
    for row in data["parts"]:
        yield from emit("part_", row, PARTS, target=row["target"])
    for row in data["resources"]:
        yield from emit("resource_", row, RESOURCES, engine=row["engine"], phase=row["phase"], source=row["source"])
    for scenario in sorted({c["scenario"] for c in data["cells"]}):
        cells = [c for c in data["cells"] if c["scenario"] == scenario and c["ratio"] is not None]
        keys = DIAGNOSTICS + ["read_amp", "ratio"]
        yield from emit("query_median_", {k: midpoint(c[k] for c in cells) for k in keys}, keys, scenario=scenario)
