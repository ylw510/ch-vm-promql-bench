"""Publish complete run summaries in the existing read-only Grafana mount."""
from collections import Counter
import csv
import json
import os
from pathlib import Path
import tempfile

TEXT = "run profile family case_id title status promql ch_version vm_version ch_sha vm_sha".split()
NUM = """workers rounds inputs samples interval step span requests points output_series threads read_ahead
ch_on ch_off vm_on vm_off ch_on_mean ch_off_mean vm_on_mean vm_off_mean
ch_on_p95 ch_off_p95 vm_on_p95 vm_off_p95 ch_on_qps ch_off_qps vm_on_qps vm_off_qps
ch_full ch_partial ch_miss ch_bypass ch_prefetch ch_coalesced ch_read_points ch_written_points
ch_read_rows ch_cpu_us ch_overflow ch_rejected vm_full vm_partial vm_miss vm_oversize""".split()


def schema():
    return (json.dumps(TEXT+NUM) + "\n"
            + json.dumps(["String"]*len(TEXT) + ["Nullable(Float64)"]*len(NUM)) + "\n")


TRACE_SCHEMA = (
    '["run","profile","case_id","workers","seq","engine","ms"]\n'
    '["String","String","String","UInt32","UInt64","String","Float64"]\n'
)


QUERY_SCHEMA = (
    '["run","profile","case_id","workers","seq","promql"]\n'
    '["String","String","String","UInt32","UInt64","String"]\n'
)


def trace(base, out, queries):
    """Number requests within each cache-on arm in submission order, including concurrent batches."""
    out.write(TRACE_SCHEMA)
    queries.write(QUERY_SCHEMA)
    for path in sorted(base.glob("*/requests.jsonl")):
        counts = Counter()
        with path.open() as requests:
            for line in requests:
                row = json.loads(line)
                if row["mode"] != "on":
                    continue
                key = (row["case_id"], row["workers"], row["engine"])
                counts[key] += 1
                point = [base.name, path.parent.name, row["case_id"], row["workers"],
                         counts[key], row["engine"], row["ms"]]
                print(json.dumps(point, allow_nan=False), file=out)
                if row["engine"] == "ch":
                    print(json.dumps(point[:5] + [row["query"]]), file=queries)


def prepare(folder):
    folder.mkdir(exist_ok=True, parents=True)
    for name, header in [("rollup_empty", schema()), ("rolltrace_empty", TRACE_SCHEMA),
                         ("rollqueries_empty", QUERY_SCHEMA)]:
        path = folder / f"{name}.jsonl"
        if not path.exists():
            path.write_text(header)


def record_case(base, row):
    with (base/"summary.jsonl").open("a") as summary:
        print(json.dumps(row, allow_nan=False), file=summary)


def write_csv(folder):
    columns = ("profile family case_id title workers inputs output_series span step interval "
               "requests status ch_on ch_off vm_on vm_off ch_on_p95 vm_on_p95 ch_full ch_partial "
               "ch_miss vm_full vm_partial vm_miss ch_rejected promql").split()
    with (folder/"summary.jsonl").open() as summary, (folder/"comparison.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for line in summary:
            writer.writerow(json.loads(line))


def publish(base):
    """Expose the whole run with a single rename so interrupted runs stay out of Grafana."""
    write_csv(base)
    for summary in base.glob("*/summary.jsonl"):
        write_csv(summary.parent)
    folder = base.parents[1] / "dashboard"
    prepare(folder)
    path = folder / f"rollup_{base.name}.jsonl"
    with tempfile.TemporaryDirectory(dir=folder) as staging:
        staged = Path(staging) / path.name
        with staged.open("w") as out, (base/"summary.jsonl").open() as summary:
            out.write(schema())
            for line in summary:
                row = json.loads(line)
                print(json.dumps([row[k] for k in TEXT+NUM], allow_nan=False), file=out)
        points = Path(staging) / f"rolltrace_{base.name}.jsonl"
        queries = Path(staging) / f"rollqueries_{base.name}.jsonl"
        with points.open("w") as out, queries.open("w") as expressions:
            trace(base, out, expressions)
        for extra in (points, queries):
            extra.chmod(0o644)
            os.replace(extra, folder / extra.name)
        staged.chmod(0o644)
        os.replace(staged, path)
