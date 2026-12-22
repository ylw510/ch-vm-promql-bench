"""Start two private loopback servers and load identical integer-valued samples."""
import hashlib
import http.client
import json
import os
from contextlib import ExitStack, contextmanager
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from xml.sax.saxutils import escape

from .. import remote_write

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
        binary = remote_write.build_replay(work)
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
</range><ingest>
    <url>/write</url><handler><type>remote_write</type><table>default.rc</table></handler>
</ingest></handlers></prometheus>
</clickhouse>""")
        vm_args = [str(options.vm_bin.resolve()), f"-httpListenAddr=127.0.0.1:{vm}",
                   "-storageDataPath=vm", "-memory.allowedBytes=4294967296",
                   f"-search.maxWorkersPerQuery={options.threads}", "-search.cacheTimestampOffset=5m",
                   "-search.disableAutoCacheReset", "-search.maxResponseSeries=1000000",
                   # VM accounts for selected storage blocks, including samples outside a short query range.
                   "-search.maxSamplesPerQuery=2000000000",
                   "-search.maxUniqueTimeseries=1200000", "-search.maxConcurrentRequests=16",
                   "-search.latencyOffset=0s", "-search.maxQueryDuration=180s"]
        ch_args = [str(options.ch_bin.resolve()), "server", "--config-file", str(cfg)]
        (out / "commands.json").write_text(json.dumps([ch_args, vm_args], indent=2))
        for name, args, port in [("ch", ch_args, prom), ("vm", vm_args, vm)]:
            launch(stack, args, port, work, BUILD / f"rollup_{out.parent.name}_{out.name}_{name}_{time.time_ns()}.log", options.threads)
        clients = {}
        for name, port in zip(("sql", "ch", "vm"), ports):
            clients[name] = http.client.HTTPConnection("127.0.0.1", port, timeout=210)
            stack.callback(clients[name].close)
        clients["loader"] = RollupLoader(binary, out, options)
        yield clients


def sql(clients, statement):
    return request(clients["sql"], "/", statement.encode()).decode().strip()


class RollupLoader:
    """Prepare a single stream for each history segment or live append."""

    def __init__(self, binary, out, options):
        self.binary = binary
        self.out = out
        self.options = options

    def write(self, clients, metric, series, start, points, interval, panel, origin):
        # Keep a whole series together when possible. Split very long ranges
        # on time boundaries, keeping each group on one replay connection.
        batch = min(points, 100_000)
        rows = min(series, 1_000_000 // batch)
        spec = remote_write.plan(series, points, rows, batch, start * 1000, interval * 1000,
                                 metric, labels=7, profile="rollup-v1", panel=panel, origin_ms=origin * 1000)
        endpoints = {"ch": f"http://127.0.0.1:{clients['ch'].port}/write",
                     "vm": f"http://127.0.0.1:{clients['vm'].port}/api/v1/write"}
        if self.options.dataset_dir and not metric.startswith("live_requests_"):
            result = self.cached(spec, endpoints)
        else:
            meta = remote_write.stream(self.binary, spec, self.options.generator_workers,
                                       self.options.ingest_workers, endpoints["ch"], endpoints["vm"])
            result = dict(mode="stream", dataset=meta)
        meta = result["dataset"]
        if meta["samples"] != series * points:
            raise ValueError(f"Incomplete {metric} replay")
        request(clients["vm"], "/internal/force_flush")
        with (self.out / "loads.jsonl").open("a") as log:
            print(json.dumps(result), file=log)
        return meta["samples"]

    def cached(self, spec, endpoints):
        # History segments have distinct time ranges and counter origins.
        key = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
        directory = self.options.dataset_dir / key
        reused = directory.exists()
        if reused:
            meta = remote_write.metadata(directory)
            if any(meta.get(k, 0) != v for k, v in spec.items()):
                raise ValueError(f"Wrong dataset in {directory}")
        else:
            directory.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=directory.parent) as tmp:
                staging = Path(tmp) / "new"
                meta = remote_write.prepare_plan(staging, spec, self.binary,
                                                 self.options.generator_workers, self.options.shard_mib)
                staging.rename(directory)
        stats = {name: remote_write.replay(directory, url, self.options.ingest_workers,
                                          0, name, "", self.binary, quiet=True)
                 for name, url in endpoints.items()}
        return dict(mode="replay", key=key, reused=reused, dataset=meta, ingest=stats)


def load(clients, metric, series, start, points, interval, panel, origin):
    return clients["loader"].write(clients, metric, series, start, points, interval, panel, origin)


def verify_count(clients, metric, start, end, expected):
    ch_count = int(sql(clients, f"SELECT sum(length(samples)) FROM rc WHERE metric_name='{metric}'"))
    params = dict(query=f"sum(count_over_time({metric}[{end-start+1}s]))", time=end, nocache=1)
    body = json.loads(request(clients["vm"], "/api/v1/query?" + urlencode(params)))
    vm_count = int(body["data"]["result"][0]["value"][1])
    if expected != ch_count or expected != vm_count:
        raise ValueError(f"{metric} expected {expected} samples, CH {ch_count}, VM {vm_count}")
    print(f"Checked {metric} in both stores: {expected:,} samples", flush=True)
