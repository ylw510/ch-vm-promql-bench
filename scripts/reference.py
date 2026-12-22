"""Isolated Prometheus reference, independent of the monitoring TSDB."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.request
from contextlib import contextmanager, nullcontext

from . import signals
from .range_query import Endpoint

IMAGE = "prom/prometheus:v3.8.0"


def write_source(path, ctx, args, cases):
    needed = {c.name in signals.COUNTER_CASES and args.profile != "gauge" for c in cases}
    with path.open("w") as out:
        for counter, count in enumerate(signals.layout(ctx.series, args.profile)):
            if counter not in needed or not count:
                continue
            metric = signals.COUNTER if counter else signals.GAUGE
            for i in range(count if args.query_mode == "all" else 1):
                tags = signals.labels(metric, i, args.labels_per_series)
                labels = ",".join(f'{k}="{v}"' for k, v in tags.items() if k != "__name__")
                key = metric + "{" + labels + "}"
                for k in range(ctx.samples_per_series):
                    value = signals.sample(k, counter)
                    value = value * (i + 1) if counter else value + i
                    out.write(f"{key} {value!r} {ctx.start + k * ctx.step_sec}\n")
        out.write("# EOF\n")


class Reference:
    def __init__(self, url):
        self.endpoint = Endpoint(url)
        with urllib.request.urlopen(url.rstrip("/") + "/api/v1/status/buildinfo", timeout=5) as res:
            self.version = json.load(res)["data"]["version"]

    def fetch(self, expr, start, end, step):
        # Prometheus caps range responses at 11,000 steps. Keep the original evaluation grid.
        result = {}
        for first in range(start, end + 1, step * 10000):
            last = min(end, first + step * 9999)
            _, rows = self.endpoint.fetch(expr, first, last, step)
            chunk_keys = set()
            for row in rows:
                key = tuple(sorted(row["metric"].items()))
                if key in chunk_keys:
                    raise ValueError(f"duplicate labels from Prometheus {key}")
                chunk_keys.add(key)
                result.setdefault(key, dict(metric=row["metric"], values=[]))["values"].extend(row["values"])
        return list(result.values())


@contextmanager
def managed_url(ctx, args, cases):
    with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1] / "data") as tmp:
        root = Path(tmp)
        (root / "prom.yml").write_text("scrape_configs: []\n")
        write_source(root / "points.om", ctx, args, cases)
        docker = ["docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}",
                  "-v", f"{root}:/work"]
        subprocess.run([*docker, "--network", "none", "--entrypoint", "/bin/promtool", IMAGE, "tsdb",
                        "create-blocks-from", "openmetrics", "--max-block-duration=30d",
                        "/work/points.om", "/work/tsdb"], check=True)
        (root / "points.om").unlink()
        cid = subprocess.check_output([*docker, "-d", "-p", "127.0.0.1::9090", IMAGE,
            "--config.file=/work/prom.yml", "--storage.tsdb.path=/work/tsdb",
            "--storage.tsdb.retention.time=100y", "--enable-feature=promql-experimental-functions"],
            text=True).strip()
        try:
            address = subprocess.check_output(["docker", "port", cid, "9090/tcp"], text=True).strip()
            url = "http://" + address
            deadline = time.monotonic() + 60
            while True:
                try:
                    with urllib.request.urlopen(url + "/-/ready", timeout=2):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.25)
            yield url
        finally:
            subprocess.run(["docker", "stop", cid], check=True)


@contextmanager
def reference(ctx, args, cases):
    if not args.correctness or args.reference == "off":
        yield None
        return
    source = managed_url(ctx, args, cases) if args.reference == "auto" else nullcontext(args.reference)
    with source as url:
        ref = Reference(url)
        try:
            print("Prometheus reference", ref.version, flush=True)
            yield ref
        finally:
            ref.endpoint.conn.close()
