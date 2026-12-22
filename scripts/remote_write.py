#!/usr/bin/env python3
"""Generate synthetic samples and POST them via Prometheus remote_write.

Used by perf_compare_ch_vm.py to ingest identical data into ClickHouse and
VictoriaMetrics. Defaults match the one-billion-sample comparator workload.

The Python encoder is retained as an explicit compatibility baseline.
Production preparation and replay use the Go binary in scripts/replay.

Wire format:
    WriteRequest { repeated TimeSeries timeseries = 1; }
    TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
    Label        { string name = 1; string value = 2; }
    Sample       { double value = 1; int64 timestamp = 2; }
"""

from __future__ import annotations

import argparse
import hashlib
import subprocess
import tempfile
import shutil
from pathlib import Path
import json
import os
import struct
import time

import urllib.request

if __package__:
    from . import signals
else:
    import signals


def snappy_compress(data: bytes) -> bytes:
    # Prometheus remote_write expects the raw (block) snappy format,
    # not the streaming/framed format.
    from cramjam import snappy
    return bytes(snappy.compress_raw(data))


def varint(n: int) -> bytes:
    if n < 0:
        # two's complement uint64
        n &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def len_delim(field_no: int, payload: bytes) -> bytes:
    tag = (field_no << 3) | 2
    return varint(tag) + varint(len(payload)) + payload


def encode_label(name: str, value: str) -> bytes:
    nb = name.encode()
    vb = value.encode()
    return len_delim(1, nb) + len_delim(2, vb)


def report_ingest(
    progress_url: str,
    engine: str,
    *,
    samples: int = 0,
    total: int | None = None,
    reset: bool = False,
) -> None:
    if not progress_url or not engine:
        return
    payload: dict[str, object] = {"engine": engine, "reset": reset}
    if total is not None:
        payload["total"] = int(total)
    else:
        payload["samples"] = int(samples)
    try:
        req = urllib.request.Request(f"{progress_url.rstrip('/')}/ingest",
                                     data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=0.5):
            pass
    except OSError:
        pass


def prepare_python(directory, series, points, rows, batch, t0_ms, step_ms, name, labels=3, profile="gauge"):
    """Write time-major batches. A group never spans multiple replay workers."""
    if min(series, points, rows, batch, step_ms) < 1 or labels < 3:
        raise ValueError("positive dimensions and at least three labels are required")
    gauges, counters = signals.layout(series, profile)
    directory.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    requests_index = []
    started = time.monotonic()
    with (directory / "payload.bin").open("xb") as out:
        for first in range(0, points, batch):
            limit = min(first + batch, points)
            grid = []
            for k in range(first, limit):
                stamp = b"\x10" + varint(t0_ms + k * step_ms)
                prefix = b"\x12" + varint(9 + len(stamp)) + b"\x09"
                grid.append((prefix, signals.sample(k, False), signals.sample(k, True), stamp))
            for base in range(0, series, rows):
                messages = []
                for i in range(base, min(base + rows, series)):
                    counter = i >= gauges
                    index = i - gauges if counter else i
                    tags = signals.labels(signals.COUNTER if counter else name, index, labels)
                    header = b"".join(len_delim(1, encode_label(k, v)) for k, v in sorted(tags.items()))
                    values = b"".join(prefix + struct.pack("<d", count * (index + 1) if counter else wave + index) + stamp
                                      for prefix, wave, count, stamp in grid)
                    messages.append(len_delim(1, header + values))
                payload = snappy_compress(b"".join(messages))
                requests_index.append(dict(offset=out.tell(), size=len(payload),
                                           group=base // rows, samples=len(messages) * len(grid)))
                out.write(payload)
                digest.update(payload)
        size = out.tell()
    meta = dict(profile=profile, gauge_series=gauges, counter_series=counters, series=series, samples_per_series=points, series_per_request=rows,
                samples_per_series_per_request=batch, t0_ms=t0_ms, step_ms=step_ms,
                labels=labels, name=name, samples=series * points, sha256=digest.hexdigest(),
                payload_bytes=size, prepare_seconds=time.monotonic() - started)
    (directory / "manifest.json").write_text(json.dumps(dict(meta, requests=requests_index)))
    print("Prepared", meta, flush=True)
    return meta


def build_replay(directory):
    go = shutil.which("go") or "/usr/local/go/bin/go"
    binary = Path(directory).resolve() / "replay"
    subprocess.run([go, "build", "-o", binary, "./scripts/replay"],
                   cwd=Path(__file__).resolve().parents[1], check=True)
    return binary


def plan(series, points, rows, batch, t0_ms, step_ms, name, labels=3,
         profile="gauge", *, panel=0, origin_ms=0):
    return dict(profile=profile, name=name, series=series, samples_per_series=points,
                series_per_request=rows, samples_per_series_per_request=batch,
                t0_ms=t0_ms, step_ms=step_ms, labels=labels, panel_series=panel, origin_ms=origin_ms)


def prepare_plan(directory, spec, binary, workers, shard_mib):
    subprocess.run([binary, "-prepare", "-dir", directory, "-workers", str(workers),
                    "-shard-mib", str(shard_mib)], input=json.dumps(spec), text=True, check=True)
    return metadata(directory)


def prepare(directory, series, points, rows, batch, t0_ms, step_ms, name, labels=3,
            profile="gauge", *, binary=None, workers=8, shard_mib=256, panel=0, origin_ms=0):
    """Build one deterministic request stream, shared by both engines."""
    spec = plan(series, points, rows, batch, t0_ms, step_ms, name, labels, profile,
                panel=panel, origin_ms=origin_ms)
    if binary:
        return prepare_plan(directory, spec, binary, workers, shard_mib)
    with tempfile.TemporaryDirectory() as tmp:
        return prepare_plan(directory, spec, build_replay(tmp), workers, shard_mib)


def stream(binary, spec, workers, writers, ch_url, vm_url):
    """Generate inputs once and load both stores outside query timing."""
    cmd = [binary, "-prepare", "-url", ch_url, "-mirror-url", vm_url,
           "-workers", str(workers), "-writers", str(writers)]
    result = subprocess.run(cmd, input=json.dumps(spec), stdout=subprocess.PIPE,
                            text=True, check=True)
    return json.loads(result.stdout)


def metadata(directory):
    record = json.loads((directory / "manifest.json").read_text())
    record.pop("requests", None)
    record.pop("shards", None)
    return record


def verify(directory, binary):
    subprocess.run([binary, "-dir", directory, "-verify"], check=True)


def replay(directory, url, workers, rate, engine, progress_url, binary=None, *, quiet=False):
    report_ingest(progress_url, engine, reset=True, total=0)
    cmd = [binary or directory / "replay", "-dir", directory, "-url", url,
           "-workers", str(workers), "-rate", str(rate)]
    result = None
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
        for line in proc.stdout:
            item = json.loads(line)
            if isinstance(item, int):
                report_ingest(progress_url, engine, total=item)
            else:
                result = item
        if proc.wait() or result is None:
            raise RuntimeError(f"{engine} replay failed, see stderr for accepted and failed counts")
    report_ingest(progress_url, engine, total=result["samples"])
    if not quiet:
        print(engine, result, flush=True)
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:9093/write")
    p.add_argument("--series", type=int, default=500)
    p.add_argument("--samples-per-series", type=int, default=2_000_000)
    p.add_argument("--batch", "--samples-per-series-per-request", type=int, default=50_000)
    p.add_argument("--series-per-request", type=int, default=1)
    p.add_argument("--labels-per-series", type=int, default=3)
    p.add_argument("--step-ms", type=int, default=1000)
    p.add_argument("--t0-ms", type=int, default=1_704_067_200_000)
    p.add_argument("--profile", choices=("gauge", "counter", signals.PROFILE), default=signals.PROFILE)
    p.add_argument("--name", default="bench_metric")
    p.add_argument("--generator", choices=("go", "python"), default="go")
    p.add_argument("--generator-workers", type=int, default=8)
    p.add_argument("--shard-mib", type=int, default=256)
    p.add_argument("--replay-bin", type=Path)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--rate-limit", type=int, default=0)
    p.add_argument("--engine", default="")
    p.add_argument("--progress-url", default=os.environ.get("BENCH_PHASE_URL", ""))
    source = p.add_mutually_exclusive_group()
    source.add_argument("--prepare-dir", type=Path)
    source.add_argument("--replay-dir", type=Path, help="verify and send a prepared dataset")
    source.add_argument("--verify-dir", type=Path, help="check a prepared dataset without writing")
    a = p.parse_args()
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
        if a.replay_dir or a.verify_dir:
            binary = a.replay_bin or build_replay(temp)
            if a.verify_dir:
                verify(a.verify_dir, binary)
            else:
                replay(a.replay_dir, a.url, a.workers, a.rate_limit, a.engine, a.progress_url, binary)
            return
        directory = a.prepare_dir or Path(temp)
        args = (directory, a.series, a.samples_per_series, a.series_per_request,
                a.batch, a.t0_ms, a.step_ms, a.name, a.labels_per_series, a.profile)
        binary = a.replay_bin
        if a.generator == "go" or not a.prepare_dir:
            binary = binary or build_replay(temp)
        if a.generator == "python":
            prepare_python(*args)
        else:
            meta = prepare(*args, binary=binary, workers=a.generator_workers, shard_mib=a.shard_mib)
            print("Prepared", meta, flush=True)
        if not a.prepare_dir:
            replay(directory, a.url, a.workers, a.rate_limit, a.engine, a.progress_url, binary)


if __name__ == "__main__":
    main()
