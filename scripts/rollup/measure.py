"""Keep all parsing, response comparisons, cache resets and diagnostics outside HTTP timing."""
from array import array
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
import http.client
import json
import math
import re
import statistics
import threading
import time
from urllib.parse import urlencode

from .cases import GAUGE
from .servers import request, sql


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def matrix(raw, query, allow_phase=False):
    body = json.loads(raw)
    check(body.get("status") == "success" and body["data"]["resultType"] == "matrix", "Bad query response")
    data = {}
    names = set()
    phase = None
    for row in body["data"]["result"]:
        labels = row["metric"]
        name = labels.pop("__name__", "")
        check(name in ("", GAUGE) and (not name or GAUGE in query.query), f"Unexpected metric name {name}")
        names.add(name)
        key = tuple(sorted(labels.items()))
        points = row["values"]
        check(points and key not in data, f"Missing samples or duplicate labels {key}")
        if phase is None:
            phase = points[0][0] - query.start if allow_phase else 0
        check(phase in (0, -15), f"Unexpected evaluation shift {phase}")
        lo, hi = query.start + phase, query.end + phase
        stamps, values = array("q"), array("d")
        for stamp, val in points:
            v = float(val)
            if not (lo <= stamp <= hi and (stamp-lo) % query.step == 0 and
                    (not stamps or stamp > stamps[-1]) and math.isfinite(v)):
                raise ValueError(f"Invalid sample {stamp} {val} in {query}")
            stamps.append(int(stamp))
            values.append(v)
        if "rc_sparse" not in query.query:
            check(len(stamps) == (hi-lo)//query.step + 1, f"Truncated grid for {key} in {query}")
        data[key] = stamps, values
    check(data and len(names) == 1, f"Empty result or mixed label policy for {query}")
    return data, names.pop(), phase


def compare(a, b):
    left, lname, lphase = a
    right, rname, rphase = b
    check(left.keys() == right.keys(), "Different output series")
    if lphase != rphase:
        return "grid_diff"
    for key, (ts, values) in left.items():
        other_ts, other = right[key]
        check(ts == other_ts, f"Different time grids for {key}")
        if values != other:
            for idx, (x, y) in enumerate(zip(values, other, strict=True)):
                if not math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-12):
                    raise ValueError(f"Different values for {key} at {ts[idx]}: {x} vs {y}")
    return "label_diff" if lname != rname else "passed"


def metrics(clients):
    text = request(clients["vm"], "/metrics").decode()
    data = {k: int(v) for k, v in re.findall(r"^vm_rollup_result_cache_(\w+)_total (\d+)$", text, re.M)}
    data["too_big"] = int(re.search(r"^vm_too_big_rollup_results_total (\d+)$", text, re.M)[1])
    data["limit"] = int(re.search(r'^vm_cache_size_max_bytes\{type="promql/rollupResult"\} (\d+)$', text, re.M)[1])
    data["version"] = re.search(r'^vm_app_version\{version="([^"]+)"', text, re.M)[1]
    return data


def vm_delta(clients, before, rounds, seeds):
    # VM caches its metrics response for one second. No other queries use this instance.
    deadline = time.monotonic() + 5
    while True:
        after = metrics(clients)
        if after["resets"] != before["resets"]:
            break
        check(time.monotonic() < deadline, "No VM reset visible")
        time.sleep(0.1)
    check(after["resets"] - before["resets"] == rounds, "Unexpected VM auto-reset")
    result = {}
    for name, key in (("full", "full_hits"), ("partial", "partial_hits"), ("miss", "miss")):
        result["vm_"+name] = after[key] - before[key] - seeds[name]
    check(min(result.values()) >= 0 and sum(result.values()) + sum(seeds.values()) ==
          after["requests"] - before["requests"], f"VM lookup counter mismatch {result}")
    result["vm_oversize"] = after["too_big"] - before["too_big"]
    return after, result


def ch_stats(clients, prefix, expected):
    sql(clients, "SYSTEM FLUSH LOGS query_log")
    fields = dict(FullHits="full", PartialHits="partial", Misses="miss", ReadPoints="read_points",
                  WrittenPoints="written_points", PrefetchedSteps="prefetch", CoalescedScans="coalesced",
                  ShortRangeBypasses="bypass", WriteOverflows="overflow", RejectedWrites="rejected")
    events = ", ".join(f"ProfileEvents['TimeSeriesRollupCache{k}'] AS {v}" for k, v in fields.items())
    rows = sql(clients, f"""SELECT query_id, read_rows, read_bytes, memory_usage,
        ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us, {events}
        FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'{prefix}_')
        AND is_initial_query FORMAT JSONEachRow""")
    logs = {}
    for line in rows.splitlines():
        row = json.loads(line)
        ident = row.pop("query_id")
        check(ident not in logs, f"Duplicate query ID {ident}")
        logs[ident] = {k: int(v) for k, v in row.items()}
    check(logs.keys() == expected, "Incomplete ClickHouse query log")
    return logs


def seed(clients, query, seeds):
    # Trace only the untimed VM seed so its lookups can be subtracted from case totals.
    for engine in ("ch", "vm"):
        params = asdict(query)
        if engine == "vm":
            params["trace"] = 1
        raw = request(clients[engine], "/api/v1/query_range?" + urlencode(params))
        if engine == "vm":
            trace = json.dumps(json.loads(raw)["trace"])
            full = trace.count("the result is fully cached")
            partial = trace.count("partial cache hit")
            seeds["full"] += full
            seeds["partial"] += partial
            seeds["miss"] += trace.count("rollup cache get series:") - full - partial


def wave(pool, clients, engine, queries, mode, prefix):
    barrier = threading.Barrier(len(queries), timeout=45)
    def send(index):
        query = queries[index]
        params = asdict(query)
        if mode == "off":
            params["nocache"] = 1
        ident = f"{prefix}_{mode}_{index}"
        headers = {"X-ClickHouse-Query-Id": ident} if engine == "ch" else {}
        path = "/api/v1/query_range?" + urlencode(params)
        conn = clients[engine][index]
        if len(queries) > 1:
            barrier.wait()
        start = time.perf_counter_ns()
        body = request(conn, path, headers=headers)
        stop = time.perf_counter_ns()
        return ident, start, stop, body
    return list(pool.map(send, range(len(queries)))) if len(queries) > 1 else [send(0)]


def paired(pool, sockets, case, queries, prefix, turn, rows):
    reference = {}
    status = "passed"
    order = ("ch", "vm") if turn % 2 else ("vm", "ch")
    for mode in (("off", "on") if turn % 4 < 2 else ("on", "off")):
        for engine in order:
            replies = wave(pool, sockets, engine, queries, mode, prefix)
            span = (max(r[2] for r in replies) - min(r[1] for r in replies)) / 1e6
            for i, (ident, start, end, raw) in enumerate(replies):
                query = queries[i]
                answer = matrix(raw, query, case.name == "K7" and engine == "vm" and mode == "on")
                if query in reference:
                    diff = compare(reference[query], answer)
                    if diff != "passed":
                        status = diff
                else:
                    reference[query] = answer
                rows.append(dict(id=ident, engine=engine, mode=mode, ms=(end-start)/1e6,
                                 batch_ms=span, bytes=len(raw), series=len(answer[0]), shift=answer[2],
                                 points=sum(len(x[0]) for x in answer[0].values()), **asdict(query)))
    return status


def measure(clients, case, prefix, args, before, live_grid):
    rows, seeds = [], dict(full=0, partial=0, miss=0)
    status = "passed"
    sockets = {e: [http.client.HTTPConnection("127.0.0.1", clients[e].port, timeout=210)
                   for _ in range(case.workers)] for e in ("ch", "vm")}
    try:
        with ThreadPoolExecutor(case.workers) as pool:
            for connections in sockets.values():
                for conn in connections:
                    conn.connect()
            for iteration in range(args.rounds):
                sql(clients, "SYSTEM CLEAR TIME SERIES CACHES rc")
                request(clients["vm"], "/internal/resetRollupResultCache")
                targets = case.targets
                if case.live:
                    metric = f"live_requests_{prefix}_{iteration}_total"
                    anchor = live_grid.prepare(case, metric)
                    target = replace(targets[0], query=targets[0].query.replace("live_requests_total", metric))
                    seed(clients, target.shift(anchor - case.refresh), seeds)
                    waves = ((target.shift(live_grid.advance(anchor + n * case.refresh)),) * case.workers
                             for n in range(args.live_steps))
                else:
                    for query in case.seed:
                        seed(clients, query, seeds)
                    if case.family == "Concurrency":
                        waves = [targets * case.workers if len(targets) == 1 else targets]
                    else:
                        waves = [(q,) for q in targets]
                for tick, queries in enumerate(waves):
                    result = paired(pool, sockets, case, queries, f"{prefix}_{iteration}_{tick}",
                                    (iteration * 3) + tick, rows)
                    if result != "passed":
                        status = result
                    if case.live and time.time() >= queries[0].end + case.refresh:
                        status = "live_overrun"
    finally:
        for connections in sockets.values():
            for conn in connections:
                conn.close()
    logs = ch_stats(clients, prefix, {r["id"] for r in rows if r["engine"] == "ch"})
    after, result = vm_delta(clients, before, args.rounds, seeds)
    for row in rows:
        if row["engine"] == "ch":
            row.update(logs[row["id"]])
            if row["mode"] == "off":
                check(row["full"] + row["partial"] + row["miss"] == 0, "CH bypass failed")
    on = [r for r in rows if r["engine"] == "ch" and r["mode"] == "on"]
    for field in ("full", "partial", "miss", "bypass", "overflow", "rejected", "prefetch", "coalesced",
                  "read_points", "written_points", "read_rows", "cpu_us"):
        result["ch_"+field] = sum(r[field] for r in on)
    if result["vm_oversize"] or result["ch_overflow"]:
        status = "cache_limit"
    elif result["ch_rejected"]:
        status = "write_rejected"
    elif not case.live and case.name != "K7":
        for engine in ("ch", "vm"):
            check(sum(result[engine+"_"+k] for k in ("full", "partial", "miss")) > 0,
                  f"{engine} cache not exercised in {case.name}")
            if case.name.startswith("H") and result[engine+"_full"] != len(on):
                status = "not_full"
    result.update(status=status, requests=len(on), output_series=on[0]["series"], points=on[0]["points"],
                  promql=on[0]["query"], step=on[0]["step"], span=on[0]["end"]-on[0]["start"])
    for engine in ("ch", "vm"):
        for mode in ("off", "on"):
            group = [r for r in rows if r["engine"] == engine and r["mode"] == mode]
            times = sorted(r["ms"] for r in group)
            key = f"{engine}_{mode}"
            result[key] = statistics.median(times)
            result[key+"_p95"] = times[math.ceil(.95*len(times))-1] if len(times) >= 20 else None
            result[key+"_mean"] = statistics.mean(times)
            result[key+"_qps"] = len(group)*1000 / sum(r["batch_ms"] for r in group[::case.workers])
    return after, result, rows
