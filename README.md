# ch-vm-promql-bench

Compare [ClickHouse](https://clickhouse.com/) `prometheusQuery` against [VictoriaMetrics](https://victoriametrics.com/) PromQL on the same synthetic dataset, and plot insert/query CPU and memory in Grafana via cAdvisor.

## What it does

1. Ensures a **latest ClickHouse** binary (`clickhousectl local install latest`) and a **single-node VictoriaMetrics** binary. Missing tools prompt `Enter` to install.
2. Packages both binaries into Docker images and starts **Prometheus + Grafana + cAdvisor**.
3. Ingests a synthetic dataset via Prometheus remote_write.
4. Correctness: CH vs VM series values.
5. Latency: CH `query_log.query_duration_ms` vs VM `stats.executionTimeMsec` (`nocache=1`).
6. Resource curves: cAdvisor scrapes the two engine containers; Grafana shows per-minute CPU/memory for **insert** vs **query**, plus peaks.

Default dataset: 50 series × 2,000,000 samples @ 1s ≈ **100M samples**.

## PromQL functions

Range/`*_over_time` functions now include those ClickHouse added after this bench was first written:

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
pip3 install -r requirements.txt
./run.sh --yes --refresh-data
```

`--yes` answers every install prompt with Enter/yes. Without it, missing pieces print a question; **press Enter** to install:

- `clickhousectl` via `curl https://clickhouse.com/cli | sh`
- latest ClickHouse via `clickhousectl local install latest`
- VictoriaMetrics single-node tarball
- Prometheus / Grafana / cAdvisor (`docker compose up`)

Then open **http://127.0.0.1:3000/d/ch-vm-resources** (admin/admin; anonymous viewer is on).

```bash
./run.sh --yes                  # reuse data, keep the stack
./run.sh --yes --bench-only
./run.sh --skip-bootstrap ...   # stack already running
```

## Layout

```
.
├── run.sh                         # bootstrap + comparator + Grafana annotations
├── perf_compare_ch_vm.py
├── docker-compose.yml             # CH, VM, cAdvisor, Prometheus, Grafana, phase-exporter
├── docker/
│   ├── Dockerfile.clickhouse
│   ├── Dockerfile.victoriametrics
│   ├── prometheus/prometheus.yml
│   └── grafana/                   # provisioned dashboard
└── scripts/
    ├── ensure_runtime.sh          # binaries + compose
    ├── remote_write.py
    ├── phase_exporter.py          # bench_phase{engine,phase} for Grafana
    ├── grafana_annotate.py
    └── report_resource_peaks.py
```

## Resource dashboard

cAdvisor (`:8080`, image `gcr.io/cadvisor/cadvisor:v0.54.1`) exports container CPU/memory. Prometheus (`:9090`) scrapes it every 15s. The Grafana dashboard multiplies those series by `bench_phase` so insert and query are separate charts, with **max** stat panels for peaks.

This host runs **Docker 29** with the default **containerd snapshotter** (`Storage Driver: overlayfs`). cAdvisor **v0.49** cannot monitor those containers: it still looks up `/var/lib/docker/image/overlayfs/layerdb/mounts/<id>/mount-id`, which does not exist, so `/metrics` only has `id="/"`. v0.54+ reads the rootfs from the containerd spec instead (`--containerd-namespace=moby`).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
