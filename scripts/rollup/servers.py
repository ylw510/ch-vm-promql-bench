"""Start two private loopback servers and load identical integer-valued samples."""
import http.client
import json
import os
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[2]
BUILD = ROOT / "build"


def request(conn, path, body=None, headers=None):
    if conn.sock is not None and select.select([conn.sock], [], [], 0)[0]:
        conn.close()
    conn.request("GET" if body is None else "POST", path, body, headers or {})
    response = conn.getresponse()
    data = response.read()
    if response.status not in (200, 204):
        raise RuntimeError(f"{path} HTTP {response.status} {data[:700]!r}")
    return data


def launch(stack, args, port, work, log, threads):
    stream = stack.enter_context(log.open("xb"))
    env = dict(os.environ, CLICKHOUSE_WATCHDOG_ENABLE="0", GOMAXPROCS=str(threads), TMPDIR=str(work))
    process = subprocess.Popen(args, cwd=work, stdout=stream, stderr=subprocess.STDOUT, env=env)

    def stop():
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=60)

    stack.callback(stop)
    deadline = time.monotonic() + 45
    while process.poll() is None and time.monotonic() < deadline:
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise RuntimeError(f"Server startup failed. See {log}")


@contextmanager
def servers(options, out):
    BUILD.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out) as directory, ExitStack() as stack:
        work = Path(directory)
        with ExitStack() as sockets:
            ports = []
            for _ in range(3):
                sock = sockets.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                ports.append(sock.getsockname()[1])
        sql, prom, vm = ports
        cfg = out / "clickhouse.xml"
        cfg.write_text(f"""<clickhouse>
<logger><level>warning</level><console>true</console></logger>
<path>{escape(str(work))}/ch/</path><tmp_path>{escape(str(work))}/ch-tmp/</tmp_path>
<listen_host>127.0.0.1</listen_host><http_port>{sql}</http_port>
<max_server_memory_usage>20000000000</max_server_memory_usage>
<query_log><flush_interval_milliseconds>1000</flush_interval_milliseconds></query_log>
<profiles><default>
    <max_threads>{options.threads}</max_threads>
    <enable_time_series_table>1</enable_time_series_table>
    <enable_time_series_aggregate_functions>1</enable_time_series_aggregate_functions>
    <use_time_series_rollup_cache>1</use_time_series_rollup_cache>
    <time_series_rollup_cache_timestamp_offset>300</time_series_rollup_cache_timestamp_offset>
    <time_series_rollup_cache_read_ahead_steps>{options.read_ahead}</time_series_rollup_cache_read_ahead_steps>
    <use_query_cache>0</use_query_cache><use_query_condition_cache>0</use_query_condition_cache>
    <max_memory_usage>14000000000</max_memory_usage>
    <log_queries>1</log_queries><log_profile_events>1</log_profile_events>
</default></profiles>
<users><default><password></password><networks><ip>127.0.0.1</ip></networks>
<profile>default</profile><quota>default</quota></default></users><quotas><default/></quotas>
<prometheus><port>{prom}</port><handlers><range>
    <url>/api/v1/query_range</url><handler><type>query_api</type><table>default.rc</table></handler>
</range></handlers></prometheus>
</clickhouse>""")
        vm_args = [str(options.vm_bin.resolve()), f"-httpListenAddr=127.0.0.1:{vm}",
                   "-storageDataPath=vm", "-memory.allowedBytes=4294967296",
                   f"-search.maxWorkersPerQuery={options.threads}", "-search.cacheTimestampOffset=5m",
                   "-search.disableAutoCacheReset", "-search.maxResponseSeries=1000000",
                   # VM accounts for selected storage blocks, including samples outside a short query range.
                   "-search.maxSamplesPerQuery=2000000000",
                   "-search.maxUniqueTimeseries=1200000", "-search.maxConcurrentRequests=16",
                   "-search.latencyOffset=0s", "-search.maxQueryDuration=180s", "-import.maxLineLen=8MB"]
        ch_args = [str(options.ch_bin.resolve()), "server", "--config-file", str(cfg)]
        (out / "commands.json").write_text(json.dumps([ch_args, vm_args], indent=2))
        for name, args, port in [("ch", ch_args, prom), ("vm", vm_args, vm)]:
            launch(stack, args, port, work, BUILD / f"rollup_{out.parent.name}_{out.name}_{name}_{time.time_ns()}.log", options.threads)
        clients = {}
        for name, port in zip(("sql", "ch", "vm"), ports):
            clients[name] = http.client.HTTPConnection("127.0.0.1", port, timeout=210)
            stack.callback(clients[name].close)
        yield clients


def sql(clients, statement):
    return request(clients["sql"], "/", statement.encode()).decode().strip()


INSERT = """INSERT INTO rc (metric_name, tags, samples)
SELECT metric['__name__'], mapFilter((k,v) -> k != '__name__',metric),
       arrayZip(arrayMap(t -> fromUnixTimestamp64Milli(t),timestamps),values)
FROM input('metric Map(String,String), timestamps Array(Int64), values Array(Float64)') FORMAT JSONEachRow"""


def load(clients, metric, series, start, points, interval, panel, origin):
    """Generate bounded batches once in ClickHouse and send identical JSON lines to both engines."""
    if metric == "cpu_usage":
        value = "((i * 37 + number * 43) % 1009)"
    elif metric == "rc_sparse":
        value = "((i + number) % 101)"
    else:
        slope = "(1 + number % 3)" if metric == "http_errors_total" else "(90 + 15 * (number % 7))"
        value = f"({1000000 + (start-origin)//interval} + i) * {slope}"
    rows = max(1, 1000000 // points)

    def send(conns, pos):
        width = min(rows, series - pos)
        offset = "(number % 4) * 60" if metric == "rc_sparse" else "0"
        query = f"""SELECT map('__name__','{metric}', 'job', toString(number % 100),
                 'instance',toString(number),'panel',if(number < {panel},'yes','no'),
                 'window',if(number < 10000,'yes','no'),'fleet',if(number < 100000,'yes','no'),
                 'long_grid',if(number < 1000,'yes','no')) AS metric,
                 arrayMap(i -> ({start} + {offset} + i * {interval}) * 1000, range({points})) AS timestamps,
                 arrayMap(i -> {value}, range({points})) AS values
                 FROM numbers({pos},{width}) SETTINGS output_format_json_quote_64bit_integers=0
                 FORMAT JSONEachRow"""
        payload = request(conns["sql"], "/", query.encode())
        request(conns["vm"], "/api/v1/import", payload)
        request(conns["sql"], "/?" + urlencode({"query": INSERT}), payload)
        return width * points

    def shard(worker):
        with ExitStack() as stack:
            conns = {}
            for name in ("sql", "vm"):
                conn = http.client.HTTPConnection("127.0.0.1", clients[name].port, timeout=210)
                stack.callback(conn.close)
                conns[name] = conn
            total = 0
            for pos in range(worker * rows, series, workers * rows):
                total += send(conns, pos)
                if worker == 0 and (pos // rows) % (workers * 25) == 0:
                    print(f"{metric} loading shard at series {pos:,}/{series:,}", flush=True)
            return total

    # Each series belongs to a single writer. No query is timed during ingestion.
    workers = min(6, (series+rows-1)//rows)
    if workers == 1:
        total = send(clients, 0)
    else:
        with ThreadPoolExecutor(workers) as pool:
            total = sum(pool.map(shard, range(workers)))
    request(clients["vm"], "/internal/force_flush")
    return total


def verify_count(clients, metric, start, end, expected):
    ch_count = int(sql(clients, f"SELECT sum(length(samples)) FROM rc WHERE metric_name='{metric}'"))
    params = dict(query=f"sum(count_over_time({metric}[{end-start+1}s]))", time=end, nocache=1)
    body = json.loads(request(clients["vm"], "/api/v1/query?" + urlencode(params)))
    vm_count = int(body["data"]["result"][0]["value"][1])
    if expected != ch_count or expected != vm_count:
        raise ValueError(f"{metric} expected {expected} samples, CH {ch_count}, VM {vm_count}")
    print(f"Checked {metric} in both stores: {expected:,} samples", flush=True)
