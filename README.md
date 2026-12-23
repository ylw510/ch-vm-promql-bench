# ch-vm-promql-bench

Compare [ClickHouse](https://clickhouse.com/) PromQL against [VictoriaMetrics](https://victoriametrics.com/) PromQL on the same synthetic dataset, and plot insert/query CPU and memory in Grafana via cAdvisor.

For a cache-on and cache-off comparison, see [Rollup cache comparison](#rollup-cache-comparison).

## What it does

1. Ensures a **ClickHouse** binary via `clickhousectl` (default: newest version already downloaded locally). Missing tools prompt `Enter` to install.
2. Packages that binary into a Docker image. **VictoriaMetrics** is the official image `victoriametrics/victoria-metrics` (default `v1.155.0`), started with `-retentionPeriod=100y`, `-search.maxPointsPerTimeseries=500000`, and `-search.disableCache` (rollup result cache off). Then starts **Prometheus + Grafana + cAdvisor**.
3. Runs the Go comparator. With `--refresh-data` it prepares one Snappy-compressed Remote Write dataset for both engines.
4. Measures wall time through receipt of the complete HTTP response from both `/api/v1/query_range` endpoints. Each reported cell uses the median of the measured iterations.
5. Validates one untimed warmup and each timed response against a separate Prometheus reference outside the timer. Only strictly matching results participate in rankings.
6. Resource curves: cAdvisor scrapes the two engine containers; Grafana shows CPU and memory at five-second intervals for **insert** vs **query**, plus peaks.

The default write workload is **1,000,000,000 samples** across 500 series of 2,000,000 points at one-second spacing. Each request carries 50,000 points. The Docker ClickHouse profile sets `async_insert_max_data_size` to 10 MiB (10,485,760 bytes). Reserve disk space for the compressed request stream and both databases. Replay buffers are bounded. The smaller examples below override these defaults.

## Shared generator and replay

The [ordinary benchmark](internal/promql) and the [RollupCache benchmark](internal/rollup)
both call the [Go dataset package](internal/dataset) directly. They also share the
[range request timer and matrix decoder](internal/rangeapi).
See the [design](DATASET_DESIGN.md) and the [100-million-sample measurements](DATASET_BENCHMARK.md).

Build on Linux with Go 1.19+, cgo, a C compiler and the system math library.
Run `go mod download` before working offline. The Go encoder and Prometheus reference
export share the same sample functions. Both use libm for deterministic gauge values.

```bash
make build
./build/bench promql --list-functions --only avg_over_time,rate

# Prepare and verify 8,000 samples offline.
./build/bench dataset generate --output data/replay/example \
  --series 8 --samples-per-series 1000 --series-per-request 2 \
  --batch 250 --step-ms 15000 --profile mixed-v1 --workers 2
./build/bench dataset verify --input data/replay/example

# Replay into dedicated benchmark stores. These commands append data.
./build/bench dataset replay --input data/replay/example --engine clickhouse --workers 2
./build/bench dataset replay --input data/replay/example --engine vm --workers 2
```

`dataset replay` uses `CH_WRITE_URL` or `VM_WRITE_URL`. Pass `--url` to override the
endpoint. `dataset generate --profile A` through `--profile D` creates only the primary
RollupCache metric for the selected scale. For a custom shape, use `--profile rollup-v1`.
Generation never starts a database. Set `--t0-ms` to pin the first sample.

The benchmark, data tools, monitoring commands and dashboard generator use Go.
Run `make build` to create `./build/bench`, or use `./scripts/bench.sh` to build
and run the same CLI. Set `BENCH_BIN` to reuse an existing executable.
`./run.sh` loads `config.env`, prepares the Docker stack and publishes history.
Direct commands use the process environment.

| Task | Command |
|---|---|
| Ordinary benchmark | `./run.sh` or `./build/bench promql` (the default subcommand) |
| RollupCache | `./run.sh --rollup` or `./build/bench rollup` |
| Local ClickHouse versions | `./run.sh --list-ch-versions` or `./build/bench ch-version list` |
| Resolve an executable | `./build/bench ch-version resolve --version VERSION` |
| Prepare, verify or replay a dataset | `./build/bench remote-write` with `--prepare-dir DIR`, `--verify-dir DIR` or `--replay-dir DIR` |
| Monitoring and history | `./build/bench annotate\|peaks\|history\|snapshots\|exporter\|plugin` |
| Regenerate provisioned dashboards | `make dashboards` |

The former interpreter launchers have been removed. Pass their options to the
corresponding Go subcommand. A custom `--remote-write-script` must be executable
and accept the preparation flags of `bench remote-write`.

Run `make test` for Go tests, including CLI, dataset and dashboard compatibility.
To exercise all eight RollupCache families on a private 40-series fixture, set
`ROLLUP_TEST_CH` and `ROLLUP_TEST_VM` to absolute executable paths and run
`go test -count=1 -run ^TestTinyRollup$ ./internal/rollup`. The test uses temporary
storage, reduced fixed-cardinality controls and two clients. It leaves the project
history and Grafana files untouched.

The benchmark uses up to eight encoders by default, with a 512 MiB buffer budget.
`--generator-workers` limits benchmark generation. The standalone Go dataset commands use `--workers` (default 4). `--shard-mib` sets a target
compressed file size (default 256 MiB). Large requests stay intact. Each file
holds at most 32,768 requests. The last write publishes `manifest.json`.
Single-file datasets keep the inline request index. Larger datasets use an
index and checksum per shard. The same request stream has the same SHA-256
across worker counts and shard sizes. Existing manifests remain readable.
Use a new directory for each preparation. For the original single-file layout
with an inline request index, use `bench remote-write --generator single`.
The old `--generator python` spelling is an alias for `single`. Both use Go.

Replay verifies checksums and indexes before sending any data. Reads during
replay are included in wall time. The payload queue uses at most 256 MiB by
default. Per-request latency statistics and indexes require additional memory.
For custom limits, build `go build -o build/replay ./scripts/replay` and inspect
`build/replay -help`. The manifest distinguishes elapsed `prepare_seconds` from
accumulated `encode_worker_seconds` and `compress_worker_seconds`. These stages
overlap, so their sum is not the wall time.

## Rollup cache comparison

See the [RollupCache test catalogue in Chinese](rollup-cache/README.md) for all 49 cases,
warmup queries, time grids and expected cache behavior. The per-scale tables contain
the full PromQL for each workload, including the 16-client variants of P5.

Run the rollup suite with the [shared generator prerequisites](#shared-generator-and-replay). It starts private processes on
loopback ports, creates a fresh `TimeSeries` table and VM store for each scale, and removes
those stores on exit. Existing benchmark containers and databases stay in place. Use the
P10 build of ClickHouse and the project's single-node VictoriaMetrics executable. Supply
the paths with `--ch-bin` and `--vm-bin`, or set `CH_BIN` and `VM_BIN` in `config.env`.
The defaults are `third_party/p10/clickhouse` and `third_party/victoria-metrics`.
These local binaries are excluded from Git. The rollup runner never downloads or replaces them.

```bash
./run.sh --rollup --standard --list
./run.sh --rollup --ch-bin third_party/p10/clickhouse --standard --threads 8 --rounds 2
./run.sh --rollup-dashboard
```

Open [Rollup cache](http://127.0.0.1:13000/d/ch-vm-rollup) and filter by run, scale,
category, case, clients or validation status. Hover over a bar to read the executed PromQL.
The first latency table includes the expression. **Executed PromQL · all variants** lists
every distinct timed expression, including each P5 lookback and each live metric.
The standalone viewer uses Docker Compose, the existing
Grafana plugin installer and a separate ClickHouse container to read snapshots. The
viewer binds to loopback on `ROLLUP_GRAFANA_PORT` (default `13000`). Stop it with
`docker compose -f docker-compose.rollup.yml down`. The normal Grafana stack also
includes this dashboard under `/d/ch-vm-rollup`.

Before starting either database, RollupCache writes and verifies the primary data,
lookback samples and companion metrics for the selected scale. The default directory
is `data/replay/rollup/<plan-hash>/`. Use `--dataset-dir PATH` to choose a different
parent. Matching plans reuse the files after verification. A change to the time grid
creates a new directory, so reserve space for each retained dataset and both stores.
The runner replays each segment from disk to ClickHouse `/write` and then VM
`/api/v1/write`. Live seeds and appends use temporary files removed after each batch.
Each scale's `loads.jsonl` records the sample counts, checksum, reuse status, path
for retained segments and per-engine replay statistics.

The runner prints a run directory before loading the first scale. To continue after
an interruption, use `./run.sh --rollup --resume <run-directory-name>` with the original
CPU affinity and loader revision. The runner restores the grids and settings from
`manifest.json`, checks both binary hashes, and keeps completed scales. It moves the unfinished scale under
`interrupted/` and restarts that scale with fresh stores. Only a complete matrix
passes the final coverage check and appears in Grafana.

### Workloads

The default and `--standard` both run the full matrix. Each profile runs the same
49 IDs in C, H, S, Z, K, E, R, P order. The three sliding expressions and four
client counts expand to 81 workloads per profile, 324 in total. Each workload
includes ClickHouse and VM with caching both on and off. Use `--profiles` or
`--cases` for explicit subsets. Use `--list` to inspect query grids and input widths.

| Scale | Series | Scrape | Primary history | Primary samples | Cases | Workloads |
|---|---:|---:|---:|---:|---:|---:|
| A | 1,000 | 1 s | 24 h | 86,400,000 | 49 | 81 |
| B | 10,000 | 15 s | 24 h | 57,600,000 | 49 | 81 |
| C | 100,000 | 15 s | 24 h | 576,000,000 | 49 | 81 |
| D | 1,000,000 | 15 s | 24 h | 5,760,000,000 | 49 | 81 |

| IDs | What the client does |
|---|---|
| C1–C4 | Start cold with a per-series rate, grouped rate, hourly p95 or rolling mean. |
| H1–H5 | Repeat the exact grid after seeding. Compare one aggregate, 100 jobs, 10,000 dense series, 1,000 long series and 10,000 sparse series. |
| S1–S7 | Shift a six-hour grid by +1, +5, +30, +180, −5, −180 or +361 minutes. Each has `.rate`, `.group` and `.avg` variants. S1 advances 128 times per round by default. |
| Z1–Z6 | Shrink to one or three hours, expand to eight or 24 hours, change resolution, or fill the gap between two seeded ranges. |
| K1–K7 | Change resolution, range selector, filter, function, grouping or timestamp phase. |
| E1–E7 | Seed one or both branches, then change the surrounding arithmetic, grouping or time range. |
| R1–R7 | Append 15-second samples and refresh a five-minute through seven-day panel. Each panel and round has a separate live series set. |
| P1–P6 | Issue parallel cold, warm, tail, mixed-window, mixed-expression and live batches at 1, 4, 8 and 16 clients. The runner rejects more than 16 clients. No singleflight-specific checks. |

**Query inputs.** The scale describes the background dataset. The `inputs` column
shows series per target selector. The runner checks the primary sample count in both
stores before adding lookback data. Companion metrics and additional history are
accounted for separately in each profile's `config.json`.

- C2 scans every primary series. C1, grouped slides, zooms, most key changes and
  P1–P5 use up to 10,000 series. K4 filters this set to job 0. The per-series slides,
  gauges, K6, expression branches and live panels use `--panel-series` (default 128).
- H1 and H2 always use 100,000 series. H3 and H5 use 10,000. H4 uses 1,000.
  The runner creates 15-second control metrics for H1/H2 on A and B and for H3 on A.
  The H5 sparse series have staggered four-minute samples. All five cases verify output
  cardinality. H1–H3 and H5 have 361 evaluation slots per series and H4 has 5,761.
- D has 5,760 samples per series. The full matrix adds 21 earlier samples to
  the first 10,000 series for the five-minute lookback on the 24-hour grids.
  These 210,000 samples are reported separately.
- R1–R7 and P6 use independent 15-second streams with the requested history, up to
  seven days. Each realtime round seeds the prior window, writes the new tail,
  then measures one refresh by default. Increase `--live-steps` for a sustained run.
  Further steps follow the real clock at 15, 60 or 300 seconds per refresh.

```bash
./run.sh --rollup --profiles B --cases S1.rate S1.group E7 --ticks 128 --rounds 3
./run.sh --rollup --profiles B --cases R2 --live-steps 20
./run.sh --rollup --profiles B --cases P --concurrency 1 8 16 --rounds 5
./run.sh --rollup --profiles C --cases H1 H2 --ch-bin /path/to/clickhouse
```

### Reading the results

Each round resets both rollup caches before any seed requests. The OS page cache stays
warm. P10 and VM each have a 256 MiB rollup budget and a five-minute cache timestamp
offset. The isolated VM uses `-search.maxSamplesPerQuery=6000000000` so it can verify
the entire D fixture in one request. Automatic cache reset for backfilled data is
disabled for this synthetic dataset. The ClickHouse SQL query
cache is off. `--read-ahead` controls ClickHouse rollup prefetch (default 7 steps).
The runner alternates engine and cache order across rounds. All four measurements
use the same `/api/v1/query_range` grid, with `nocache=1` for the two OFF controls.
HTTP timing includes the entire response body. Generation, seeding, validation and
counter reads occur outside the timer.

- **CH / VM** divides cache-on P50 latencies. Below 1 means ClickHouse is faster.
  **Gain** divides each engine's OFF P50 by its ON P50. Above 1 means the cache helped.
- P95 requires 20 requests per arm. QPS uses measured batch durations and excludes idle
  time. The individual request chart shows cache-on latency in submission order,
  defaulting to S1.rate when available. Two rounds are useful for a coverage check. Use more rounds for stable rankings.
- The runner compares series, timestamps and numeric values across all four responses.
  A retained metric name (`label_diff`) or VM's K7 grid alignment (`grid_diff`) keeps
  the row visible but excludes it from rankings. Other value or shape errors stop the run.
  The same ranking exclusion applies to `live_overrun`, `not_full`, `write_rejected`
  and `cache_limit`. Lookups include subexpressions. VM counts exclude seed lookups.
- Results are grouped by scale, case and client count. For example,
  `data/rollup/<UTC-run>/D/P5/16.json` contains the timings and all 16 expressions.
  Each scale also has `summary.jsonl`, `requests.jsonl`, `config.json` and `commands.json`.
  The run-level `summary.jsonl` combines the scales in execution order. Both levels
  include a `comparison.csv` export. A `complete` marker identifies finished runs.
  Logs are in `build/`.
  Only finished runs publish typed snapshots in `data/dashboard/rollup_*.jsonl`,
  `data/dashboard/rolltrace_*.jsonl` and `data/dashboard/rollqueries_*.jsonl`.

## Reproducible write and read comparison

Build `./build/bench` as described above. Use dedicated benchmark instances. The
`--refresh-data` option clears both stores unless you also pass `--skip-clear`.
For empty, running instances you can bypass the Docker bootstrap entirely.

```bash
./build/bench promql --skip-start --skip-clear --refresh-data \
  --series 100000 --samples-per-series 1000 --step-sec 15 \
  --series-per-request 10000 --samples-per-series-per-request 100 \
  --labels-per-series 5 --ingest-workers 4 --iters 5 --full-scan \
  --dataset-dir data/replay/100m --t0 1797339600
```

Set `CH_CLIENT`, `CH_WRITE_URL`, `VM_URL` and `VM_WRITE_URL` for custom ports. The
ClickHouse query base URL defaults to the parent of the write endpoint. Override it with
`--ch-url`. Choose a recent `--t0` for the recent-samples path. A cached dataset must match
the requested dimensions, timestamps and checksum. Omit `--dataset-dir` to discard the
request stream after a run. Each replay reads the verified request stream through a bounded queue.

| Workload | Series | Samples per series | Series per request | Samples per series per request |
|---|---:|---:|---:|---:|
| Long series (default) | 500 | 2000000 | 1 | 50000 |
| Realtime | 100000 | 1000 | 1000 | 1 |
| Small batch | 100000 | 1000 | 1000 | 100 |
| Large batch | 100000 | 1000 | 10000 | 100 |
| High cardinality | 1000000 | 100 | 10000 | 10 |

`--ingest-batch` remains an alias for samples per series per request. Each group of
series stays on one worker in timestamp order. The Go client reuses HTTP connections,
has no application retries and stops on errors. `--rate-limit` sets an aggregate target
in samples per second. Zero selects maximum throughput. ACK latency includes the initial
connection. Tail visibility probes and merge observation run outside the replay timer.

The default `--server-stats` attaches ClickHouse `system.query_log` rows and VictoriaMetrics
`executionTimeMsec` to each timed cell. The runner flushes query logs once after timing.
These diagnostics have different scopes. Rankings always use HTTP wall time. Missing
entries remain null and observed zero durations remain zero. Use `--no-server-stats` to disable this step.

The JSON record includes request percentiles, client CPU, payload bytes and SHA-256.
For ClickHouse internal targets, it includes `NewPart`, `MergeParts`, active parts,
async flush counts and byte amplification at ACK and after eight seconds of stable parts.
Amplification equals one plus merged bytes divided by new part bytes. This measures
part output, excluding filesystem and device overhead. Run on an isolated host with
synchronized clocks and no competing writes. The client needs access to
`system.part_log`, `system.asynchronous_insert_log`, `system.parts`, `system.merges`
and `SYSTEM FLUSH LOGS`. The supplied Docker config enables these logs.

`--full-scan` adds global count and sum queries covering every series and sample.
`--query-mode all` returns per-series matrices and can require substantial client RAM.
The comparator checks label sets, timestamps and values over the evaluation grid. Global scans compare both stores directly and check the exact count against the requested total. The reference instance holds the series selected by the function suite. `--no-bench` runs ingestion only, or use `--no-bench --correctness` for
validation only. `--no-correctness` and `--bench-only` record unranked timings.

## PromQL functions

The default `--suite all` runs 65 named cases across 260 grids. Use `--suite extended` for the 45 added cases (120 grids), or `--suite legacy` for the original 20 cases (140 grids). `--full-scan` adds two separate global queries. List the exact expressions without starting services or touching the data.

```bash
./run.sh --list-functions
./run.sh --list-functions --suite rates
./run.sh --list-functions --only rate,abs,label_join,timeSeriesCountOverTimeToGrid
```

Use the dimensions and timestamp of the data already loaded. These examples query a 50-series dataset with 2,000,000 points per series and one-second sample spacing. They leave the data in place.

```bash
./run.sh --skip-bootstrap --series 50 --samples-per-series 2000000 --suite extended
./run.sh --skip-bootstrap --series 50 --samples-per-series 2000000 --only irate,deriv,sqrt,year
./run.sh --skip-bootstrap --series 50 --samples-per-series 2000000 --suite aggregate --query-mode all
```

| Suite | Cases |
|---|---|
| `rates` | `rate`, `irate`, `increase`, `delta`, `idelta`, `deriv` |
| `math` | `abs`, `ceil`, `floor`, `round`, `sgn`, `sin`, `cos`, `tan`, `sqrt`, `ln`, `log2`, `log10`, `clamp`, `clamp_min`, `clamp_max` |
| `time` | `timestamp`, `year`, `month`, `day_of_month`, `day_of_week`, `hour`, `minute` |
| `labels` | `label_join`, `label_replace` |
| `aggregate` | `sum`, `avg`, `count`, `min`, `max`, `stddev`, `stdvar`, `group`, `quantile`, `topk`, `bottomk` grouped by `job` |
| `binary` | `add_scalar`, `multiply_scalar`, `gt_bool`, `vector_match` with `on(instance)` |

### Input data and independent validation

The default `--profile mixed-v1` splits the requested series count between `bench_metric` (Gauge, rounded up) and `bench_counter_total` (Counter). It needs at least two series. The total sample budget stays fixed. The Counter increases every scrape, jumps every 37 scrapes and resets to zero every 10,007 scrapes. The `rate`, `irate`, `increase` and `resets` cases select the Counter. The other cases select the Gauge. Each metric has its own `i-0`. Use `--query-mode all` to select all series of the relevant metric. Full scans sum both metrics separately to avoid dropping series with the same instance labels.

Use `--profile gauge` to query an earlier Gauge-only load. Counter cases on those data are marked `invalid_input`. Use `--profile counter` with a selection of Counter cases for Counter-only loads. Recreate older cached payloads in a new directory. The manifest includes the profile and both series counts.

For a 100-million-point run against dedicated benchmark stores, use the following command. It refreshes the stores and runs the 260 function grids plus two global scans.

```bash
./run.sh --yes --refresh-data --series 50 --samples-per-series 2000000 --suite all --full-scan --iters 3
```

With validation enabled, `--reference auto` imports deterministic source samples using `promtool` from `prom/prometheus:v3.8.0`. An isolated container with experimental PromQL functions enabled listens on a temporary loopback port. Docker must have access to the project data directory. The service is stopped after the run. It does not share storage with monitoring Prometheus. Single-series mode imports only the selected instances. All-series mode also needs disk space for the selected source series in OpenMetrics format and TSDB blocks. A reference URL can point to an independently loaded compatible Prometheus. Use `--reference off` for strict two-engine comparisons. Reference failures remain visible.

One reference result per grid is built from chunks of up to 10,000 aligned evaluation timestamps. Each measured response and the warmup are validated against this result. Counts in the report describe one grid. Partial windows cover evaluation times before `t0 + window`, and complete windows start at that boundary. Both use the original step and are checked separately within the same HTTP response. This preserves the original latency workload. Use `--window-phase partial` or `--window-phase complete` to time only one phase. Grids with no evaluations in the selected phase are omitted. Instant functions and full scans keep their original scope. The history dashboard compares only runs with matching phase selection. Two-sample functions, including `predict_linear`, start at the first step on or after the second source point. With one input point, VM returns a value for `predict_linear` while Prometheus and ClickHouse omit that evaluation. Instant expressions use `window=0`.

| Status | Interpretation |
|---|---|
| `passed` | Strict match, eligible for latency ranking when timed |
| `semantic_diff` | CH matches Prometheus and the VM differences match an independent boundary and reset calculation on the generated data |
| `label_diff` | Only VM retains `__name__` on a supported function. All values still pass after a one-to-one label match |
| `precision_diff` | The strict numeric tolerance fails for `tan`, but the inverse angle difference is within `--tan-input-tol` (default `2e-10` radians) |
| `invalid_input` | A Counter function received a Gauge |
| `failed` | Unexplained difference or execution error |
| `unchecked` | Validation was disabled |

Grafana shows status cards, an independent CH/VM comparison with Prometheus, the first mismatch and counts for partial and complete windows. Select a run, family, function or status. Archived JSON remains unchanged. An optional audit in `data/history/reviews/<run>.json` can classify failed cells for display. It must match the archive SHA-256, cannot promote a cell to a pass, and keeps the original error visible with a Reviewed prefix. Only `passed` cells enter ratios, winner counts and paired A/B medians. Explained differences keep raw timings and do not cause a nonzero exit. Invalid inputs and unexplained failures return exit code 1. The default relative and absolute tolerances remain `1e-6` and `1e-4`. Timestamp and count checks remain exact.

Calendar expressions consume `timestamp`. Logarithms and square roots consume `abs(v) + 1`. The quantile is 0.5 and the ranking limit is 3. The checker permits changing top and bottom membership while requiring the correct cardinality at every evaluation.

### Original suite



| PromQL | Notes |
|--------|--------|
| `count/sum/avg/min/max_over_time` | original set |
| `stddev/stdvar_over_time` | |
| `present/absent_over_time` | |
| `first/last_over_time` | `last_over_time` was missing from the original list |
| `ts_of_first/last/min/max_over_time` | VM: `tfirst/tlast/tmin/tmax_over_time` |
| `quantile_over_time(0.5, v[d])` | |
| `mad_over_time` | |
| `predict_linear(v[d], d)` | extra scalar horizon = window |
| `changes` / `resets` | VM `changes_prometheus`; `resets` may differ by 1 |

## Quick start

```bash
make build
./run.sh --yes --refresh-data
```

`--yes` answers every install prompt with Enter/yes. Without it, missing pieces print a question; **press Enter** to install:

- `clickhousectl` via `curl https://clickhouse.com/cli | sh`
- ClickHouse: default is the **newest version already installed locally**. `clickhousectl local install` runs only when that version is missing (or when none are installed yet)
- Prometheus / Grafana / cAdvisor / VictoriaMetrics (`docker compose up`; VM is pulled, not built)

```bash
./run.sh --list-ch-versions
./run.sh --yes --ch-version 26.12.1.43 --refresh-data   # install only if not local
```

Set `CH_VERSION=26.12.1.43` in `config.env`, or `CH_BIN=/path/to/clickhouse` to pin a binary and skip clickhousectl. `--skip-bootstrap` still copies a newly selected version into `third_party/clickhouse` and rebuilds the ClickHouse container.

Then open Grafana (admin/admin; anonymous viewer is on):

- Benchmark Overview (default home) **http://127.0.0.1:3000/d/ch-vm-overview**
- Write amplification and async flushes **http://127.0.0.1:3000/d/ch-vm-write**
- Resources (CPU/memory, write speed): **http://127.0.0.1:3000/d/ch-vm-resources**
- Query latency (correctness, grid, read amplification): **http://127.0.0.1:3000/d/ch-vm-query-latency**
- History (per-run ingest/query comparison): **http://127.0.0.1:3000/d/ch-vm-history**
- ClickHouse memory by module: **http://127.0.0.1:3000/d/ch-memory**
- VictoriaMetrics memory by module: **http://127.0.0.1:3000/d/vm-memory**
- ClickHouse async insert queue (1s `metric_log`): **http://127.0.0.1:3000/d/ch-async-insert**

Each `./run.sh` writes `data/history/<timestamp>_<ch-version>.json` (ingest rate, cell latencies, cAdvisor peaks). The phase exporter exposes those as `bench_history_*`.

```bash
./run.sh --yes                  # reuse data, keep the stack
./run.sh --yes --correctness    # validation is on by default
./run.sh --yes --bench-only
./run.sh --skip-bootstrap ...   # stack already running
```

## Layout

```
.
├── run.sh                         # bootstrap + comparator + Grafana annotations
├── cmd/bench/                     # Go CLI
├── cmd/monitor/                   # static Go entry point for Compose
├── internal/dataset/              # generation, sharding, checksums, replay
├── internal/datasetcli/           # dataset commands and replay compatibility
├── internal/promql/               # function benchmark and validation
├── internal/rangeapi/             # shared HTTP timing and matrix decoding
├── internal/rollup/               # private servers, fixtures, workloads and snapshots
├── internal/monitor/              # exporter, history, resource sampling and annotations
├── internal/report/               # atomic JSON and typed ClickHouse files
├── internal/chversion/            # local ClickHouse version discovery and resolution
├── internal/grafana/              # dashboard renderer and query templates
├── docker-compose.yml             # CH, VM, cAdvisor, Prometheus, Grafana, phase-exporter
├── docker/
│   ├── Dockerfile.clickhouse
│   ├── Dockerfile.monitor
│   ├── prometheus/prometheus.yml
│   └── grafana/                   # provisioned dashboard JSON and data sources
└── scripts/
    ├── ensure_runtime.sh          # binaries + compose
    ├── bench.sh                   # build and launch the shared Go CLI
    ├── replay/                    # standalone Go Remote Write adapter
    └── rollup_dashboard.sh        # standalone Grafana viewer
```

## Grafana dashboards

The `phase-exporter` and `grafana-plugin` services build a static Go executable
from `docker/Dockerfile.monitor`. Rebuild them after changing the monitoring code
with `docker compose up -d --build phase-exporter grafana-plugin`. The exporter keeps
the existing port 9101, state file and POST routes. It publishes the latest 40 runs
as Prometheus metrics and all runs as typed files under `data/dashboard/`.

The ordinary runner invokes `bench annotate`, `bench peaks` and `bench history`
after the comparison. To rebuild only the five history tables from an archive copy,
run `HISTORY_DIR=/path/to/copy/history ./build/bench snapshots > history.prom`.
This writes the tables to the sibling `dashboard/` directory. RollupCache publishes
its own summary, traces and query text after verifying every selected workload.

The normal bootstrap verifies the SHA-256 of Grafana's ClickHouse plugin 4.8.2, provisions a read-only `bench_grafana` user and checks the data source. For an offline install, run `./scripts/bench.sh plugin --archive /path/to/plugin.zip` with the official Linux archive for the host architecture. Grafana binds to localhost. To open the dashboards without running or clearing a benchmark, use `docker compose up -d` after preparing the ClickHouse binary. Regenerate the tracked JSON with `make dashboards`.

**Live resources** use 5s cAdvisor housekeeping, Prometheus scraping, exporter memory polling, Grafana refresh and history sampling. CPU and ingest rates use 20s windows. Phase curves have gaps outside the active phase. A local cgroup v2 counter at each phase boundary supplies CPU seconds and insert CPU seconds per million accepted points. The phase includes replay startup, and query phases include both engines' alternating requests. An unavailable counter or a missing scrape leaves a blank. The async queue dashboard reads the finer 1s samples in `system.metric_log` every 5s.

**Benchmark Overview** opens the latest recorded run. Select a different run to inspect it. Reload the dashboard after recording a run. Historical panels use saved measurements independently of the time picker. The phase exporter rebuilds typed files under `data/dashboard` on startup and on `POST /reload-history`. ClickHouse reads them through a read-only mount. The exporter limits `bench_history_*` to the last 40 runs. Errors and PromQL remain in the files, outside Prometheus labels.

**Write amplification** separates `NewPart`, `MergeParts`, ACK and post-ACK work by inner table. **Query latency** separates validation failures, unchecked and legacy cells from ranked timings. The read ratio divides median `system.query_log.read_rows` by the logical points in the selected series or dataset. Metadata rows contribute to this ratio. The grid chart shows up to 20 paired cells sorted by CH/VM latency.

**History** compares a baseline A and candidate B. Percentage change is 100 × (B/A − 1). A zero baseline has no percentage. The replay requires the same payload digest, worker count and rate limit. Query comparisons require matching digest, scope, iterations, sampling interval and timing method. Only matching validated function, step and window pairs enter the medians. Runs without a verified payload, including query-only runs, remain available for individual inspection. Check host configuration separately and use `BENCH_ENVIRONMENT` to record CPU limits and other conditions.

**ClickHouse memory** uses `system.metrics` and `system.asynchronous_metrics`. The ratio denominator is `MemoryResident`.

**VictoriaMetrics memory** (`vm-memory`) uses process RSS, `go_memstats_*`, and `vm_cache_size_bytes{type}` from `http://victoriametrics:8428/metrics`. Cache bytes are a subset of the Go heap, not extra RSS.

This host runs **Docker 29** with the default **containerd snapshotter** (`Storage Driver: overlayfs`). cAdvisor **v0.49** cannot monitor those containers: it still looks up `/var/lib/docker/image/overlayfs/layerdb/mounts/<id>/mount-id`, which does not exist, so `/metrics` only has `id="/"`. **v0.54** talks to the Docker API (`--docker_only`) so `name` is `bench-clickhouse` rather than a 64-char id. Prometheus drops the `id` label so a compose recreate does not start a second series. Do not pass `--containerd`: that factory labels `name` as the containerd id, which is why Grafana used to draw every past ClickHouse container.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
