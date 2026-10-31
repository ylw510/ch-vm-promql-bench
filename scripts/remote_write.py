#!/usr/bin/env python3
"""Generate synthetic samples and POST them via Prometheus remote_write.

Used by perf_compare_ch_vm.py to ingest identical data into ClickHouse and
VictoriaMetrics. Defaults below are for a small smoke test; the comparator
overrides series / samples / workers for the full 100M-sample bench.

Wire format is hand-encoded (no .proto generation):
    WriteRequest { repeated TimeSeries timeseries = 1; }
    TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
    Label        { string name = 1; string value = 2; }
    Sample       { double value = 1; int64 timestamp = 2; }
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import math
import os
import struct
import sys
import time

import requests
from cramjam import snappy as _snappy


def snappy_compress(data: bytes) -> bytes:
    # Prometheus remote_write expects the raw (block) snappy format,
    # not the streaming/framed format.
    return bytes(_snappy.compress_raw(data))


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


def encode_sample(value: float, ts_ms: int) -> bytes:
    # field 1, wire type 1 (fixed64) -> tag 0x09
    body = bytes([0x09]) + struct.pack("<d", value)
    # field 2, wire type 0 (varint) -> tag 0x10
    body += bytes([0x10]) + varint(ts_ms)
    return body


def encode_timeseries(labels: list[tuple[str, str]], samples: list[tuple[float, int]]) -> bytes:
    parts = []
    for name, value in labels:
        parts.append(len_delim(1, encode_label(name, value)))
    for v, t in samples:
        parts.append(len_delim(2, encode_sample(v, t)))
    return b"".join(parts)


def encode_write_request(timeseries_msgs: list[bytes]) -> bytes:
    return b"".join(len_delim(1, ts) for ts in timeseries_msgs)


def report_ingest(progress_url: str, engine: str, samples: int, reset: bool = False) -> None:
    if not progress_url or not engine:
        return
    payload = json.dumps(
        {"engine": engine, "samples": samples, "reset": reset}
    ).encode()
    try:
        requests.post(
            f"{progress_url.rstrip('/')}/ingest",
            data=payload,
            headers={"Content-Type": "application/json"},
            timeout=2,
        )
    except requests.RequestException:
        pass


def post_request(url: str, body: bytes, retries: int = 3) -> tuple[int, str]:
    compressed = snappy_compress(body)
    headers = {
        "Content-Encoding": "snappy",
        "Content-Type": "application/x-protobuf",
        "X-Prometheus-Remote-Write-Version": "0.1.0",
        "User-Agent": "ch-bench/1.0",
    }
    last = None
    for attempt in range(retries):
        try:
            r = requests.post(url, data=compressed, headers=headers, timeout=120)
            if 200 <= r.status_code < 300:
                return r.status_code, r.text
            last = (r.status_code, r.text[:200])
        except requests.RequestException as e:
            last = (-1, str(e))
        time.sleep(0.5 * (attempt + 1))
    return last  # type: ignore[return-value]


def gen_batch(series_idx: int, start_idx: int, batch_size: int, t0_ms: int, step_ms: int, name: str) -> bytes:
    labels = [
        ("__name__", name),
        ("job", "bench"),
        ("instance", f"i-{series_idx}"),
    ]
    samples = []
    base_ts_ms = t0_ms + start_idx * step_ms
    for k in range(batch_size):
        ts = base_ts_ms + k * step_ms
        # deterministic, reasonably varied values to exercise min/max/avg branches
        v = math.sin((start_idx + k) * 0.0007) * 100.0 + series_idx + (start_idx + k) % 53
        samples.append((v, ts))
    ts_msg = encode_timeseries(labels, samples)
    return encode_write_request([ts_msg])


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:9093/write")
    p.add_argument("--series", type=int, default=10)
    p.add_argument("--samples-per-series", type=int, default=1_000_000)
    p.add_argument("--batch", type=int, default=50_000)
    p.add_argument("--step-ms", type=int, default=1000)
    p.add_argument("--t0-ms", type=int, default=1_704_067_200_000)  # 2024-01-01 UTC
    p.add_argument("--name", default="bench_metric")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--engine", default="", help="clickhouse|victoriametrics for ingest metrics")
    p.add_argument(
        "--progress-url",
        default=os.environ.get("BENCH_PHASE_URL", ""),
        help="phase-exporter base URL (env: BENCH_PHASE_URL)",
    )
    args = p.parse_args()
    report_ingest(args.progress_url, args.engine, 0, reset=True)

    total = args.series * args.samples_per_series
    print(
        f"target: {total:,} samples = {args.series} series x {args.samples_per_series:,}",
        flush=True,
    )

    tasks: list[tuple[int, int, int]] = []
    for s in range(args.series):
        idx = 0
        while idx < args.samples_per_series:
            sz = min(args.batch, args.samples_per_series - idx)
            tasks.append((s, idx, sz))
            idx += sz
    print(f"batches: {len(tasks)} (batch_size={args.batch}, workers={args.workers})", flush=True)

    sent = 0
    failed = 0
    t_start = time.time()
    last_print = t_start

    def work(t: tuple[int, int, int]) -> tuple[int, str, int]:
        s, idx, sz = t
        body = gen_batch(s, idx, sz, args.t0_ms, args.step_ms, args.name)
        code, txt = post_request(args.url, body)
        return code, txt, sz

    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        for code, txt, sz in ex.map(work, tasks):
            if 200 <= code < 300:
                sent += sz
                report_ingest(args.progress_url, args.engine, sz)
            else:
                failed += sz
                if failed <= 200_000:  # cap logs
                    print(f"  fail code={code} {txt[:160]}", file=sys.stderr)
            now = time.time()
            if now - last_print >= 2.0:
                rate = sent / (now - t_start)
                pct = 100.0 * (sent + failed) / total
                print(
                    f"  progress {sent + failed:>12,}/{total:,} ({pct:5.1f}%)  "
                    f"ok={sent:,} fail={failed:,}  rate={rate:,.0f}/s",
                    flush=True,
                )
                last_print = now

    dt = time.time() - t_start
    print(
        f"done in {dt:.1f}s  ok={sent:,}  fail={failed:,}  rate={sent/dt:,.0f} samples/s",
        flush=True,
    )
    return 0 if failed == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
