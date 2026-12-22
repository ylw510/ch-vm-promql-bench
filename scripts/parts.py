"""Measure the internal tables owned by the current TimeSeries table."""
import json
import subprocess
import time


def query(client, sql):
    return subprocess.check_output([client, "--query", sql], text=True, timeout=120).strip()


def rows(client, sql):
    out = query(client, sql + " SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
    return [json.loads(line) for line in out.splitlines()]


def start(client):
    uuid = query(client, "SELECT toString(uuid) FROM system.tables WHERE database='default' AND name='prometheus' AND engine='TimeSeries'")
    if not uuid:
        raise RuntimeError("Missing default.prometheus TimeSeries table")
    scope = f"database='default' AND endsWith(table, '.{uuid}') AND startsWith(table, '.inner_id.')"
    settings = rows(client, """SELECT name,value FROM system.settings WHERE name IN
        ('async_insert','async_insert_busy_timeout_max_ms','async_insert_max_data_size',
         'async_insert_use_adaptive_busy_timeout','max_threads')""")
    query(client, "SYSTEM FLUSH LOGS")
    return scope, {s['name']: s['value'] for s in settings}


def finish(client, scope, settings, run, quiet=8, timeout=120):
    """Track active parts until unchanged for a quiet interval, including post-ACK merges."""
    begin = changed = time.monotonic()
    previous = None
    while True:
        snapshot = query(client, f"""SELECT count(),sum(bytes_on_disk),groupBitXor(cityHash64(name,table)),
            (SELECT count() FROM system.merges WHERE {scope})
            FROM system.parts WHERE active AND {scope}""")
        now = time.monotonic()
        if snapshot != previous or int(snapshot.split()[-1]):
            previous = snapshot
            changed = now
        if now - changed >= quiet:
            break
        if now - begin > timeout:
            raise TimeoutError("TimeSeries parts did not stabilize")
        time.sleep(0.5)

    query(client, "SYSTEM FLUSH LOGS")
    since = run["start_us"]
    ack = run["ack_us"]
    events = rows(client, f"""SELECT splitByChar('.',table)[3] AS target,
        countIf(event_type='NewPart') AS new_parts,
        sumIf(size_in_bytes,event_type='NewPart') AS new_bytes,
        countIf(event_type='MergeParts') AS merges,
        sumIf(size_in_bytes,event_type='MergeParts') AS merge_bytes,
        sumIf(size_in_bytes,event_type='MergeParts' AND toUnixTimestamp64Micro(event_time_microseconds)<={ack}) AS merge_bytes_at_ack,
        maxIf(toUnixTimestamp64Micro(event_time_microseconds),event_type='MergeParts') AS last_merge_us,
        countIf(error!=0) AS errors
        FROM system.part_log WHERE {scope} AND toUnixTimestamp64Micro(event_time_microseconds)>={since}
        AND event_type IN ('NewPart','MergeParts') GROUP BY target""")
    if not events or any(row["errors"] for row in events):
        raise RuntimeError(f"Missing or failed part log events: {events}")
    parts = rows(client, f"""SELECT splitByChar('.',table)[3] AS target, count() AS active_parts,
        sum(bytes_on_disk) AS active_bytes FROM system.parts WHERE active AND {scope} GROUP BY target""")
    totals = {}
    for row in events + parts:
        key = row.pop("target")
        totals.setdefault(key, {}).update(row)
    totals["all"] = {k: sum(row.get(k, 0) for row in totals.values())
                     for k in ("new_parts","new_bytes","merges","merge_bytes","merge_bytes_at_ack",
                               "active_parts","active_bytes")}
    totals["all"]["last_merge_us"] = max(row.get("last_merge_us", 0) for row in totals.values())
    for row in totals.values():
        row["post_ack_merge_seconds"] = max(0, row.pop("last_merge_us", 0) - ack) / 1e6
        new = row.get("new_bytes", 0)
        row["wa"] = 1 + row["merge_bytes"] / new if new else None
        row["wa_at_ack"] = 1 + row["merge_bytes_at_ack"] / new if new else None
        row["avg_part_bytes"] = new / row["new_parts"] if row.get("new_parts") else None
    if not totals["all"]["new_parts"]:
        raise RuntimeError("No NewPart events for the benchmark table")
    flush = rows(client, f"""SELECT uniqExactIf(flush_query_id,status='Ok') AS flushes,
        count() AS requests,countIf(status!='Ok') AS errors FROM system.asynchronous_insert_log
        WHERE database='default' AND table='prometheus'
        AND toUnixTimestamp64Micro(event_time_microseconds)>={since}""")[0]
    if flush["errors"] or (settings.get("async_insert") == "1" and flush["requests"] != run["requests"]):
        raise RuntimeError(f"Unexpected async log coverage: {flush}, expected {run['requests']}")
    flush["avg_samples"] = run["samples"] / flush["flushes"] if flush["flushes"] else None
    return dict(settings=settings, tables=totals, async_insert=flush, observation_seconds=now-begin)


def query_diagnostics(client, prefix, cells):
    """Collect engine diagnostics in one batch after all timed queries."""
    query(client, "SYSTEM FLUSH LOGS")
    records = rows(client, f"""SELECT query_id, query_duration_ms, read_rows, read_bytes,
        ProfileEvents['SelectedMarks'] AS selected_marks, ProfileEvents['SelectedParts'] AS selected_parts,
        ProfileEvents['ReadCompressedBytes'] AS compressed_bytes, ProfileEvents['OSReadBytes'] AS os_read_bytes,
        ProfileEvents['FileOpen'] AS file_opens,
        memory_usage, ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
        FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'{prefix}')""")
    by_id = {r["query_id"]: r for r in records}
    for cell in cells:
        if "ch_query_ids" in cell:
            cell["ch_query_log"] = [by_id.get(qid) for qid in cell["ch_query_ids"]]
