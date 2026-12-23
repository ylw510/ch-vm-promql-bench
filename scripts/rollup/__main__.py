"""Run isolated, paired rollup benchmarks and publish typed Grafana snapshots."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import sys
import time

from .cases import (AGGREGATE, DENSE, ERRORS, GAUGE, HIT_INPUTS, HIT_OUTPUTS, HOUR,
                    PROFILES, REQUESTS, SPARSE, WINDOW_SERIES, select)
from .measure import check, measure, metrics
from .servers import ROOT, load, servers, sql, verify_count
from .snapshot import publish, record_case


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(4194304), b""):
            result.update(block)
    return result.hexdigest()


class LiveGrid:
    """Extend a separate live fixture on the real clock, at a 15-second scrape interval."""
    def __init__(self, clients, series):
        self.clients = clients
        self.series = series
        self.origin = 0
        self.last = 0
        self.metric = None

    def append(self, end):
        start = self.last + 15
        if start <= end:
            load(self.clients, self.metric, self.series, start, (end-start)//15+1,
                 15, self.series, self.origin)
            self.last = end

    def prepare(self, case, metric):
        # Reusing a grid across panels could skip the write when two refreshes share a timestamp.
        self.metric = metric
        anchor = int(time.time()) // case.refresh * case.refresh
        self.origin = anchor + case.seed[0].start - 300
        self.last = self.origin - 15
        self.append(anchor - case.refresh)
        return anchor

    def advance(self, end):
        remaining = end - time.time()
        if remaining > 0:
            time.sleep(remaining)
        self.append(end)
        return end


def history(clients, cases, profile, end, panel):
    series, interval, duration = PROFILES[profile]
    queries = [q for case in cases if not case.live for q in case.seed + case.targets]
    fixtures = {}
    start = end - duration + interval

    # Preserve the nominal dataset. Only the selected series receive older history.
    main = [q for q in queries if REQUESTS in q.query]
    if cases:
        total = load(clients, REQUESTS, series, start, duration//interval, interval, panel, start)
        check(total == series * (duration//interval), "Incomplete primary fixture")
        verify_count(clients, REQUESTS, start, end, total)
        first = min((q.start - (900 if "[15m]" in q.query else 300) for q in main), default=start)
        extra = 0
        if first < start:
            # A six-hour H1/H2 on D needs the preceding range selector for 100,000 series.
            # Other queries with earlier starts match only the narrower dashboard window.
            boundary = max(first, end-duration-300)
            width = min(series, max(panel, WINDOW_SERIES))
            head = max(width, HIT_INPUTS["H1"]) if any('fleet="yes"' in q.query for q in main) else width
            extra = load(clients, REQUESTS, head, boundary, (start-boundary)//interval, interval, panel, start)
            if first < boundary:
                extra += load(clients, REQUESTS, width, first, (boundary-first)//interval, interval, panel, start)
            verify_count(clients, REQUESTS, first, end, total+extra)
        fixtures[REQUESTS] = dict(series=series, samples=total, lookback_samples=extra, step=interval)

    # The fixed-cardinality controls are separate metrics when the main dataset is too small.
    for name, n, step, span in [
        (AGGREGATE, HIT_INPUTS["H1"], 15, 6*HOUR+300),
        (DENSE, HIT_INPUTS["H3"], 15, 6*HOUR+300),
        (SPARSE, HIT_INPUTS["H5"], 240, 6*HOUR+240),
        (GAUGE, panel, interval, 24*HOUR),
        (ERRORS, panel, interval, 24*HOUR),
    ]:
        if not any(name in q.query for q in queries):
            continue
        first = end-span if name == SPARSE else end-span+step
        total = load(clients, name, n, first, span//step, step, panel, first)
        verify_count(clients, name, first, end, total)
        fixtures[name] = dict(series=n, samples=total, step=step)
    return fixtures


def run_profile(args, base, meta, profile, end, cases):
    out = base / profile
    out.mkdir()
    series, interval, duration = PROFILES[profile]
    panel = min(args.panel_series, series)
    with servers(args, out) as clients:
        sql(clients, "CREATE TABLE rc ENGINE=TimeSeries")
        ch_version = sql(clients, "SELECT version()")
        vm = metrics(clients)
        check(vm["limit"] == 256 * 1024**2, f"Unexpected VM rollup budget {vm}")
        fixtures = history(clients, cases, profile, end, panel)
        live = LiveGrid(clients, panel)
        config = dict(meta, profile=profile, ch_version=ch_version, vm_version=vm["version"],
                      ch_build_id=sql(clients, "SELECT buildId()"), fixtures=fixtures, end=end)
        (out/"config.json").write_text(json.dumps(config, indent=2))
        with (out/"requests.jsonl").open("x") as requests:
            for index, case in enumerate(cases):
                print(f"{profile} {case.name} {case.title} × {case.workers}", flush=True)
                vm, summary, rows = measure(clients, case, f"rc{index}", args, vm, live)
                for row in rows:
                    requests.write(json.dumps(dict(row, case_id=case.name, workers=case.workers)) + "\n")
                requests.flush()
                inputs = case.inputs(profile, panel)
                if case.name in HIT_OUTPUTS:
                    check(all(r["series"] == HIT_OUTPUTS[case.name] for r in rows),
                          f"Wrong output cardinality for {profile}/{case.name}")
                record = dict(summary, run=base.name, profile=profile, family=case.family, case_id=case.name,
                              title=case.title, workers=case.workers, rounds=args.rounds, inputs=inputs,
                              samples=series*(duration//interval), interval=case.interval(profile),
                              ch_version=ch_version, vm_version=vm["version"], ch_sha=meta["ch_sha"],
                              vm_sha=meta["vm_sha"], threads=args.threads, read_ahead=args.read_ahead)
                case_dir = out / case.name
                case_dir.mkdir(exist_ok=True)
                queries = list(dict.fromkeys(r["query"] for r in rows))
                (case_dir/f"{case.workers}.json").write_text(
                    json.dumps(dict(record, queries=queries), indent=2, allow_nan=False))
                record_case(out, record)
                print(summary["status"], "CH / VM on ms", round(summary["ch_on"], 3),
                      round(summary["vm_on"], 3), flush=True)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ch-bin", type=Path, default=os.getenv("CH_BIN") or ROOT/"third_party/p10/clickhouse")
    parser.add_argument("--vm-bin", type=Path, default=os.getenv("VM_BIN") or ROOT/"third_party/victoria-metrics")
    parser.add_argument("--profiles", nargs="+", choices=PROFILES, default=list(PROFILES))
    parser.add_argument("--cases", nargs="+", help="Families or IDs, e.g. C2 S1.rate E R1 P3")
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--ticks", type=int, default=128, help="Historical one-step slides per round")
    parser.add_argument("--live-steps", type=int, default=1, help="Wall-clock refreshes per round")
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 4, 8, 16])
    parser.add_argument("--dataset-dir", type=Path, help="reuse prepared historical segments, keyed by exact plan")
    parser.add_argument("--generator-workers", type=int, default=8)
    parser.add_argument("--ingest-workers", type=int, default=6)
    parser.add_argument("--shard-mib", type=int, default=256)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--panel-series", type=int, default=128, help="Per-series and live panel width")
    parser.add_argument("--read-ahead", type=int, default=7)
    parser.add_argument("--list", action="store_true", help="Print cases and fixture sizes only")
    parser.add_argument("--standard", action="store_true",
                        help="Run every case on every selected scale (also the default)")
    parser.add_argument("--resume", metavar="RUN", help="Continue an interrupted run using its saved settings")
    args = parser.parse_args()
    if args.resume:
        if len(sys.argv) != 3 or Path(args.resume).name != args.resume or args.resume in (".", ".."):
            parser.error("Use --resume RUN alone with a run directory name")
        return args
    if (min(args.ticks, args.rounds, args.live_steps, args.threads, args.panel_series, args.generator_workers,
            args.ingest_workers, args.shard_mib, *args.concurrency) < 1
            or args.ticks > 180 or max(args.concurrency) > 16 or args.read_ahead < 0):
        parser.error("Use positive dimensions, at most 180 ticks and 16 clients, and nonnegative read-ahead")
    if args.dataset_dir:
        args.dataset_dir = args.dataset_dir.expanduser().resolve()
    if max(args.generator_workers, args.ingest_workers) > 1024:
        parser.error("At most 1024 generation or ingestion workers")
    if len(set(args.profiles)) != len(args.profiles) or len(set(args.concurrency)) != len(args.concurrency):
        parser.error("Duplicate profiles or concurrency levels")
    for key in ("ch_bin", "vm_bin"):
        path = getattr(args, key).expanduser().resolve()
        if not args.list and not (path.is_file() and os.access(path, os.X_OK)):
            parser.error(f"Missing executable {path}")
        setattr(args, key, path)
    return args


def resume_run(base):
    check(base.is_dir() and not (base/"complete").exists(), "Expected an incomplete run directory")
    manifest = json.loads((base/"manifest.json").read_text())
    options = argparse.Namespace(**manifest["options"])
    for engine in ("ch", "vm"):
        binary = Path(getattr(options, engine+"_bin"))
        check(digest(binary) == manifest[engine+"_sha"], f"{engine} binary changed since the first attempt")
        setattr(options, engine+"_bin", binary)
    if getattr(options, "dataset_dir", None):
        options.dataset_dir = Path(options.dataset_dir)
    check(sorted(os.sched_getaffinity(0)) == manifest["cpus"], "Use the original CPU affinity")
    return options, manifest


def assemble(base, plans):
    """Only complete scales can contribute to a published run."""
    combined = []
    for profile, cases in plans.items():
        out = base/profile
        check((out/"complete").exists(), f"Incomplete scale {profile}")
        rows = [json.loads(line) for line in (out/"summary.jsonl").read_text().splitlines()]
        expected = [(base.name, profile, c.name, c.workers) for c in cases]
        actual = [(r["run"], r["profile"], r["case_id"], r["workers"]) for r in rows]
        check(actual == expected, f"Unexpected workload matrix for {profile}")
        combined.extend(rows)
    staged = base/"summary.jsonl.new"
    with staged.open("w") as f:
        for row in combined:
            print(json.dumps(row, allow_nan=False), file=f)
    os.replace(staged, base/"summary.jsonl")


def main():
    args = arguments()
    root = ROOT/"data"/"rollup"
    if args.resume:
        base = root/args.resume
        args, meta = resume_run(base)
        check(meta.get("loader") == "remote-write-v2",
              "This run used the older SQL loader. Use its original revision to resume without mixing loaders.")
        end = meta["end"]
    else:
        end = int(time.time() - 86400) // 3600 * 3600
        base = root/datetime.now(timezone.utc).strftime("%Y-%m-%d_%H%M%S_%f")
        meta = None
    plans = {p: select(p, end, args) for p in args.profiles}
    known = {k for cases in plans.values() for c in cases for k in (c.name, c.name.split(".")[0], c.name[0])}
    unknown = set(args.cases or []) - known
    check(not unknown and known, f"No applicable cases for {unknown or args.profiles}")
    if args.list:
        for p, cases in plans.items():
            n, interval, duration = PROFILES[p]
            print(p, n, interval, duration, n*duration//interval, len(cases), "cases")
            for case in cases:
                print(case.name, case.workers, case.title, f"inputs={case.inputs(p, args.panel_series)}",
                      f"scrape={case.interval(p)}s", case.targets[0])
        return
    if meta is None:
        meta = dict(loader="remote-write-v2", ch_sha=digest(args.ch_bin), vm_sha=digest(args.vm_bin), cpus=sorted(os.sched_getaffinity(0)),
                    end=end, options={k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()})
        base.mkdir(parents=True)
        (base/"manifest.json").write_text(json.dumps(meta, indent=2))
    print(base, flush=True)
    for p, cases in plans.items():
        out = base/p
        if (out/"complete").exists():
            print(f"Reusing complete scale {p}", flush=True)
            continue
        if out.exists():
            archive = base/"interrupted"/str(time.time_ns())
            archive.mkdir(parents=True)
            out.rename(archive/p)
        print(f"Starting {p}: {len(cases)} workloads", flush=True)
        run_profile(args, base, meta, p, end, cases)
        (out/"complete").touch()
    assemble(base, plans)
    publish(base)
    (base/"complete").touch()
    port = os.getenv("ROLLUP_GRAFANA_PORT", "13000")
    print(f"Grafana http://127.0.0.1:{port}/d/ch-vm-rollup?var-run={base.name} (./run.sh --rollup-dashboard)")


def terminate(signum, frame):
    # Unwind the private server contexts and temporary stores on orderly cancellation.
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    main()
