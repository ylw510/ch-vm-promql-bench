# ch-vm-promql-bench

Compare [ClickHouse](https://clickhouse.com/) `prometheusQuery` against [VictoriaMetrics](https://victoriametrics.com/) PromQL on the same synthetic dataset.

This repository packages the comparator and its external helpers (VM lifecycle + Prometheus remote_write ingest) so nothing depends on machine-specific paths under `/root/ClickHouse/...`.

## What it does

1. Optionally starts a local single-node VictoriaMetrics.
2. Optionally clears ClickHouse + VM storage and ingests a synthetic dataset via Prometheus remote_write.
3. Runs correctness checks (CH vs VM series values).
4. Runs a best-of-N latency benchmark:
   - **CH**: `system.query_log.query_duration_ms` after `count()` + `SYSTEM FLUSH LOGS`
   - **VM**: `/api/v1/query_range` `stats.executionTimeMsec` with `nocache=1`

Default dataset: 50 series × 2,000,000 samples @ 1s ≈ **100M samples**.

## Layout

```
.
├── perf_compare_ch_vm.py      # main comparator
├── run.sh                     # loads config.env and runs the comparator
├── config.example.env         # copy to config.env
├── requirements.txt
├── scripts/
│   ├── vm_start.sh            # start VictoriaMetrics (env-configurable)
│   ├── vm_stop.sh             # stop VictoriaMetrics
│   └── remote_write.py        # Prometheus remote_write ingest
├── sql/
│   └── setup_clickhouse.sql   # TimeSeries table
└── config/
    └── clickhouse-prometheus.xml  # example remote_write listener
```

## Prerequisites

- Python 3.10+
- `clickhouse-client` and a ClickHouse server with:
  - experimental `TimeSeries` table engine
  - `prometheusQuery`
  - Prometheus remote_write listener (see `config/clickhouse-prometheus.xml`)
- VictoriaMetrics single-node binary (`victoria-metrics`)
- `curl` (used by `scripts/vm_start.sh`)

## Quick start

```bash
# 1. Python deps (for remote_write ingest)
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Configure paths
cp config.example.env config.env
# edit CH_CLIENT / VM_BIN / URLs as needed

# 3. Place or point to the VictoriaMetrics binary
#    either: export VM_BIN=/path/to/victoria-metrics
#    or:     mkdir -p third_party && cp /path/to/victoria-metrics third_party/

# 4. Create the CH table + enable remote_write (once)
clickhouse-client --multiquery < sql/setup_clickhouse.sql
# install config/clickhouse-prometheus.xml into ClickHouse config.d and restart

# 5. Run
./run.sh --refresh-data            # wipe + ingest + correctness + bench
./run.sh                           # reuse data; only ensure VM is up
./run.sh --bench-only              # performance only
./run.sh --query-mode all          # query all series
```

## Configuration

All machine-specific paths are overridable via **CLI flags** or **environment variables**.

| Purpose | CLI | Env | Default |
|--------|-----|-----|---------|
| ClickHouse client | `--ch-client` | `CH_CLIENT` | `clickhouse-client` |
| CH remote_write URL | `--ch-write-url` | `CH_WRITE_URL` | `http://127.0.0.1:9093/write` |
| VM base URL | `--vm-url` | `VM_URL` | `http://127.0.0.1:8428` |
| VM write URL | `--vm-write-url` | `VM_WRITE_URL` | `http://127.0.0.1:8428/api/v1/write` |
| VM storage path | `--vm-data-path` | `VM_DATA` | `<repo>/data/vm-data` |
| VM pid file | `--vm-pid-file` | `VM_PID` | `<repo>/data/victoria-metrics.pid` |
| VM start script | `--vm-start-script` | `VM_START_SCRIPT` | `<repo>/scripts/vm_start.sh` |
| Ingest script | `--remote-write-script` | `REMOTE_WRITE_SCRIPT` | `<repo>/scripts/remote_write.py` |
| VM binary (start script) | — | `VM_BIN` | `<repo>/third_party/victoria-metrics` |
| VM max points/series | — | `VM_MAX_POINTS` | `500000` |

`./run.sh` automatically sources `config.env` if present and exports the `VM_*` paths used by both the Python driver and `scripts/vm_start.sh`.

### Useful flags

```text
--refresh-data              clear CH + VM and re-ingest before queries
--skip-start                do not start VM (already running)
--skip-clear / --skip-ingest
--series N                  default 50
--samples-per-series N      default 2000000
--query-mode {single,all}   default single (instance=i-0)
--only fn1,fn2              subset of CH function names
--iters N                   best-of-N for latency (default 3)
--no-correctness / --no-bench / --bench-only
```

## Notes on correctness

- Query grid start is shifted by `-window` so ClickHouse sliding-window ramp-up falls into a pre-data region (NULLs), aligning with VictoriaMetrics from `T0` onward.
- VictoriaMetrics function name differences are remapped (e.g. `ts_of_*` → `tfirst/tlast/...`, `changes` → `changes_prometheus`).
- In `--query-mode all`, multi-series correctness is only checked for additive functions.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
