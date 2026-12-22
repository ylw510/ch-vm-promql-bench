"""Compare full query_range responses outside the HTTP timing interval."""
import http.client
import json
import math
import select
import statistics
import time
import uuid
from urllib.parse import urlencode, urlsplit

from . import signals, validation
from .promql_cases import AGGREGATES, CALENDAR, CASES, TWO_SAMPLE


class Endpoint:
    def __init__(self, base, vm=False):
        url = urlsplit(base)
        if url.scheme not in ("http", "https"):
            raise ValueError("Expected HTTP(S) query base URL")
        cls = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
        self.conn = cls(url.hostname, url.port, timeout=600)
        self.path = url.path.rstrip("/") + "/api/v1/query_range"
        self.vm = vm
        self.id_prefix = "bench_" + uuid.uuid4().hex + "_"
        self.index = 0
        self.last_read = None
        self.diagnostic = None

    def fetch(self, expression, start, end, step):
        params = dict(query=expression, start=start, end=end, step=step)
        headers = {}
        if self.vm:
            params["nocache"] = 1
        else:
            # The default long-series workload exceeds ClickHouse's 11,000 point limit.
            points = (end - start) // step + 1
            if points > 11000:
                params["promql_max_points_per_series"] = points
            self.index += 1
            headers["X-ClickHouse-Query-Id"] = self.id_prefix + str(self.index)
        path = self.path + "?" + urlencode(params)
        # Long queries on the other engine may outlive this idle keep-alive socket.
        # Close a stale connection before starting the timer. Never replay a failed query.
        if self.last_read is not None and self.conn.sock is not None:
            if time.monotonic() - self.last_read >= 3 or select.select([self.conn.sock], [], [], 0)[0]:
                self.conn.close()
        before = time.perf_counter_ns()
        try:
            self.conn.request("GET", path, headers=headers)
            res = self.conn.getresponse()
            data = res.read()
        except Exception:
            self.conn.close()
            raise
        elapsed = (time.perf_counter_ns() - before) / 1e6
        self.last_read = time.monotonic()
        if res.status != 200:
            raise ValueError(f"HTTP {res.status} {data[:500]!r}")
        body = json.loads(data)
        if body.get("status") != "success" or body["data"]["resultType"] != "matrix":
            raise ValueError(f"invalid range response {data[:500]!r}")
        self.diagnostic = (body.get("stats") or {}).get("executionTimeMsec") if self.vm else headers["X-ClickHouse-Query-Id"]
        return elapsed, body["data"]["result"]


def matrix(result, start, end, step):
    series = {}
    for item in result:
        key = tuple(sorted(item["metric"].items()))
        if key in series:
            raise ValueError(f"duplicate labels {key}")
        points = {}
        for stamp, value in item["values"]:
            if stamp < start:
                continue  # Only the synthetic pre-data warmup is outside the comparison.
            if stamp > end or (stamp - start) % step:
                raise ValueError(f"off-grid timestamp {stamp}")
            if stamp in points:
                raise ValueError(f"duplicate timestamp {stamp} {key}")
            points[stamp] = None if value is None else float(value)
        series[key] = points
    return series


def compare(ch, vm, ctx, fn, step, window, rel, absolute, *, reference=None, tan_input=0,
            invalid_input=False, diagnostics=None):
    info = diagnostics if diagnostics is not None else {}
    info.update(points=0, early_points=0, full_points=0, early_bad=0, full_bad=0,
                value_bad=0, label_diff=False, ch_bad=None, vm_bad=None,
                ch_ref="off", vm_ref="off")
    status = "invalid_input" if invalid_input else "passed"

    start = CASES[fn].start(ctx, step, window) if fn in TWO_SAMPLE else ctx.start
    if getattr(ctx, "eval_start", None) is not None:
        start = ctx.eval_start
    left, right = (matrix(result, start, ctx.end, step) for result in (ch, vm))
    oracle = None
    if reference is not None:
        oracle = matrix(reference, start, ctx.end, step)
        info.update(ch_bad=0, vm_bad=0, ch_ref="pass", vm_ref="pass")
    absent = fn == "absent_over_time"
    if absent and window >= ctx.step_sec:
        if any(left.values()) or any(right.values()) or (oracle and any(oracle.values())):
            raise ValueError("unexpected absent result on populated grid")
        return status
    if oracle is not None:
        if left.keys() != oracle.keys():
            info["ch_ref"] = "labels"
        if right.keys() != oracle.keys():
            info["vm_ref"] = "labels"
        if info["ch_ref"] == "labels":
            raise ValueError("CH label mismatch against Prometheus")
        if info["vm_ref"] == "labels" and fn in validation.NAME_RETENTION:
            right = validation.without_name(right)
            info["label_diff"] = True
            status = "label_diff"
            info["detail"] = "VM retains __name__"
    if left.keys() != right.keys():
        raise ValueError(f"label mismatch CH={len(left)} VM={len(right)}, CH-only={next(iter(left.keys()-right.keys()), None)}, VM-only={next(iter(right.keys()-left.keys()), None)}")
    inputs = 1 if "instance=" in ctx.selector else ctx.series
    expected = 1 if fn in AGGREGATES else inputs
    ranked = fn in ("topk", "bottomk")
    if ranked:
        # Membership can change over time, so check cardinality per instant.
        sizes = {}
        for points in left.values():
            for stamp in points:
                sizes[stamp] = sizes.get(stamp, 0) + 1
        if any(sizes.get(t) != min(3, inputs) for t in range(start, ctx.end + 1, step)):
            raise ValueError(f"expected {min(3, inputs)} series per {fn} instant")
    elif not absent and len(left) != expected:
        raise ValueError(f"expected {expected} series, got {len(left)}")
    full_grid = (ctx.end - start) // step + 1
    sparse = None
    if fn in TWO_SAMPLE and window < 2 * ctx.step_sec:
        # Range selectors exclude the left boundary. Sparse inputs can have gaps.
        sparse = {t for t in range(start, ctx.end + 1, step)
                  if (t - ctx.start) % ctx.step_sec + ctx.step_sec < window}
        full_grid = len(sparse)
    exact = fn.startswith("ts_of_") or fn in (*CALENDAR, "timestamp", "count", "group", "gt_bool",
           "count_over_time", "changes", "resets", "present_over_time", "absent_over_time")
    def close(a, b):
        return a == b if exact else math.isclose(a, b, rel_tol=rel, abs_tol=absolute)
    unexplained = None
    for key, points in left.items():
        other = right[key]
        if oracle is not None:
            if points.keys() != oracle[key].keys():
                info["ch_ref"] = "timestamps"
            if other.keys() != oracle[key].keys():
                info["vm_ref"] = "timestamps"
            if "timestamps" in (info["ch_ref"], info["vm_ref"]):
                raise ValueError(f"timestamp mismatch against Prometheus {key}")
        if points.keys() != other.keys():
            raise ValueError(f"missing timestamp {next(iter(points.keys() ^ other.keys()))} {key}")
        if sparse is not None and points.keys() != sparse:
            raise ValueError(f"unexpected two-sample grid {key}")
        dense = not window or fn in TWO_SAMPLE or window >= ctx.step_sec
        if not absent and not ranked and (not points or (dense and len(points) != full_grid)):
            raise ValueError(f"incomplete grid {key}: got {len(points)}, expected {full_grid}")
        for stamp, a in points.items():
            b = other[stamp]
            if a is None or b is None or math.isnan(a) or math.isnan(b):
                raise ValueError(f"null/NaN at {stamp} {key}")
            if fn == "count" and a != inputs:
                raise ValueError(f"expected count {inputs} at {stamp}, got {a}")
            phase = "early" if window and stamp < ctx.start + window else "full"
            info["points"] += 1
            info[phase + "_points"] += 1
            ch_ok = vm_ok = True
            if oracle is not None:
                value = oracle[key][stamp]
                if value is None or not math.isfinite(value):
                    raise ValueError(f"invalid Prometheus value at {stamp}")
                ch_ok, vm_ok = close(a, value), close(b, value)
                if not ch_ok:
                    info["ch_bad"] += 1
                    info["ch_ref"] = "values"
                if not vm_ok:
                    info["vm_bad"] += 1
                    info["vm_ref"] = "values"
            pair_ok = close(a, b)
            if not pair_ok:
                info["value_bad"] += 1
                info[phase + "_bad"] += 1
            if pair_ok and ch_ok and vm_ok:
                continue
            message = f"value mismatch at {stamp} {key}: CH={a}, VM={b}"
            if oracle is not None:
                message += f", Prometheus={value}"
            info.setdefault("detail", message)
            if invalid_input:
                continue
            kind = None
            if oracle is not None and ch_ok and not vm_ok and not pair_ok:
                kind = validation.explain(fn, stamp, key, ctx, window, value, b, rel, absolute, tan_input)
            if kind is None or status not in ("passed", kind):
                unexplained = unexplained or message
            else:
                status = kind
    if unexplained:
        raise ValueError(unexplained)
    if invalid_input:
        info["detail"] = "Counter function evaluated on gauge data"
    return status


def measure(endpoints, expressions, ctx, fn, step, window, args, expected_count=None, warmup=True,
            ref=None, invalid_input=False):
    times = [[], []]
    diagnostics = [[], []]
    state = "unchecked"
    result = dict(ch_ms=None, vm_ms=None, winner=None)
    start = ctx.start
    if warmup:
        start = CASES[fn].start(ctx, step, window) if fn in CASES else ctx.start - window
    if getattr(ctx, "eval_start", None) is not None:
        start = ctx.eval_start
    try:
        if start > ctx.end or (fn in TWO_SAMPLE and window <= ctx.step_sec):
            raise ValueError(f"insufficient samples for {fn} at this step and window")
        reference = None
        if ref:
            try:
                reference = ref.fetch(expressions[0], max(start, ctx.start), ctx.end, step)
            except (ValueError, OSError, http.client.HTTPException) as exc:
                raise ValueError(f"Prometheus reference query: {exc}") from exc
        baseline = None
        for iteration in range(-int(args.correctness), 0 if args.no_bench else args.iters):
            responses = [None, None]
            for i in ((0, 1) if iteration % 2 else (1, 0)):
                try:
                    elapsed, responses[i] = endpoints[i].fetch(expressions[i], start, ctx.end, step)
                except (ValueError, OSError, http.client.HTTPException) as exc:
                    engine = ("ClickHouse", "VictoriaMetrics")[i]
                    raise ValueError(f"{engine} query: {exc}") from exc
                if iteration >= 0:
                    times[i].append(elapsed)
                    if getattr(args, "server_stats", False):
                        diagnostics[i].append(endpoints[i].diagnostic)
            if args.correctness:
                try:
                    info = {}
                    observed = compare(*responses, ctx, fn, step, window, args.rel_tol, args.abs_tol,
                                       reference=reference, tan_input=getattr(args, "tan_input_tol", 0),
                                       invalid_input=invalid_input, diagnostics=info)
                    counts = {k: v for k, v in info.items() if k != "detail"}
                    if baseline is not None and (observed, counts) != baseline:
                        raise ValueError("validation result changed across iterations")
                    baseline = observed, counts
                    if state != "failed":
                        result.update(info)
                    if expected_count is not None:
                        count = float(responses[0][0]["values"][0][1])
                        if count != expected_count:
                            raise ValueError(f"expected {expected_count} samples, got {count}")
                except ValueError as exc:
                    # Retain diagnostic timings for a semantic mismatch, never rank the cell.
                    if state != "failed":
                        result.update(info)
                    result.setdefault("error", str(exc))
                    state = "failed"
                else:
                    if state != "failed":
                        state = observed
        if not args.no_bench:
            for key, samples in zip(("ch", "vm"), times):
                result[key + "_ms"] = statistics.median(samples)
                result[key + "_runs_ms"] = samples
            if diagnostics[0]:
                result["ch_query_ids"], result["vm_execution_ms"] = diagnostics
            if state == "passed":
                result["winner"] = "CH" if result["ch_ms"] <= result["vm_ms"] else "VM"
    except (ValueError, TypeError, KeyError, OSError, http.client.HTTPException) as exc:
        state = "failed"
        result["error"] = str(exc)
    result["status"] = state
    return result


def wait_visible(url, vm, ctx, rows, workers, timeout=60, profile="gauge"):
    gauges, _ = signals.layout(ctx.series, profile)
    # Probe the last series on each ordered worker lane.
    groups = (ctx.series + rows - 1) // rows
    pending = set(min(g * rows + rows, ctx.series) - 1 for g in range(max(0, groups-workers), groups))
    endpoint = Endpoint(url, vm)
    started = time.monotonic()
    stamp = ctx.start + (ctx.samples_per_series - 1) * ctx.step_sec
    try:
        while pending:
            for i in list(pending):
                metric = signals.GAUGE if i < gauges else signals.COUNTER
                index = i if i < gauges else i - gauges
                expr = f'count_over_time({metric}{{job="bench",instance="i-{index}"}}[1s])'
                _, result = endpoint.fetch(expr, stamp, stamp, 1)
                if len(result) == 1 and result[0]["values"] and float(result[0]["values"][-1][1]) == 1:
                    pending.remove(i)
            if pending:
                if time.monotonic() - started > timeout:
                    raise TimeoutError(f"{url} missing last sample for series {pending}")
                time.sleep(0.2)
    finally:
        endpoint.conn.close()
    return time.monotonic() - started


def full_scan(endpoints, ctx, args, fn):
    """Reduce all source series to one point at the final sample timestamp."""
    from types import SimpleNamespace
    span = ctx.samples_per_series * ctx.step_sec
    stamp = ctx.start + span - ctx.step_sec
    profile = getattr(args, "profile", "gauge")
    metrics = {"gauge": [signals.GAUGE], "counter": [signals.COUNTER],
               signals.PROFILE: [signals.GAUGE, signals.COUNTER]}[profile]
    query = " + ".join(f'sum({fn}({metric}{{job="bench"}}[{span}s]))' for metric in metrics)
    point = SimpleNamespace(start=stamp, end=stamp, step_sec=ctx.step_sec, selector="", series=1)
    result = measure(endpoints, [query, query], point, fn, span, span, args,
                     expected_count=ctx.total_samples if fn == "count_over_time" else None, warmup=False)
    return dict(func="full_" + fn, family="full_scan", input_kind="all series", step=span, window=span, query=query, **result)
