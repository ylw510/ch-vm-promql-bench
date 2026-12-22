# 第一阶段造数基准

2026-12-23 在同一台 Linux 主机上对比旧版 `e6ca708` 与第一阶段 Go 实现。两端均绑定逻辑 CPU `2,4,6,8,10,12,14,16`。使用 Python 3.10.12、Go 1.26.6、`cramjam` 2.11.0 和 `github.com/golang/snappy` 1.0.0。下列数据是本机观测值，其他主机应重新测量。

## 普通 PromQL 数据准备

每轮从新目录开始，生成 100,000,000 个 `mixed-v1` 样本。每种形状各 5 轮。Go 二进制预先编译，生成线程上限为 8。旧 Python 生成器为单进程顺序编码。耗时从启动 Python 命令到进程退出，含造数、Protobuf 编码、Snappy 压缩、写文件和生成清单。文件通过系统页缓存写入，未额外强制刷盘。数据校验、数据库写入和查询在计时之外。

| 序列 × 每条点数 | Python 中位数 | Go 中位数 | 加速比 | Python → Go 峰值 RSS |
|---|---:|---:|---:|---:|
| 100,000 × 1,000 | 20.968 s | 0.953 s | 22.00× | 106.0 → 284.9 MiB |
| 50 × 2,000,000 | 16.585 s | 1.381 s | 12.01× | 46.8 → 38.9 MiB |

峰值 RSS 取 `/usr/bin/time` 在五轮中的最大读数。高基数形状每批 100 万点，需要同时持有多个编码缓冲，峰值内存升高。可通过 `--generator-workers` 减少同时编码的批数。

| 形状 | Python 各轮墙钟秒数 | Go 各轮墙钟秒数 |
|---|---|---|
| 高基数 | 22.084, 20.902, 20.848, 21.073, 20.968 | 1.106, 0.953, 0.865, 1.000, 0.855 |
| 长序列 | 20.964, 16.585, 16.717, 16.154, 16.341 | 1.415, 1.381, 1.313, 1.389, 1.229 |

每轮按请求索引依次读取所有分片，核对点数、压缩字节总量、压缩流 SHA-256，并逐请求解压后计算拼接的 Protobuf SHA-256。两种实现的五轮结果分别完全一致。

| 形状 | 压缩字节数 | 解压后 Protobuf SHA-256 |
|---|---:|---|
| 高基数 | 687,434,561 | `b30996618184777209c6bce48a4337f4bb46152aa607075faa76ddd8d97f60ab` |
| 长序列 | 1,152,529,397 | `b324c52bf758eda513d5995e36400145b1005b950dd14e4582dac6f0464b2a5d` |

### 复现离线生成

下面的 Bash 命令使用保留的 Python 基线和 Go 编码器。每次执行写入新目录，两种形状和两种实现合计约需 3.7 GB 磁盘。调整 CPU 列表以匹配本机。命令只准备并校验数据，不启动服务。重复五次采集中位数时应交替执行先后顺序。

```bash
set -euo pipefail
mkdir -p build
work=$(mktemp -d build/prepare.XXXXXXXX)
go build -o "$work/replay" ./scripts/replay
for shape in wide long; do
  if [[ $shape == wide ]]; then
    dims=(--series 100000 --samples-per-series 1000 --step-ms 15000
          --series-per-request 10000 --batch 100 --labels-per-series 5)
  else
    dims=(--series 50 --samples-per-series 2000000 --step-ms 1000
          --series-per-request 1 --batch 50000 --labels-per-series 3)
  fi
  for gen in python go; do
    dest="$work/$shape-$gen"
    taskset -c 2,4,6,8,10,12,14,16 /usr/bin/time -f '%e s, %M KiB' \
      python3 scripts/remote_write.py --prepare-dir "$dest" --generator "$gen" \
      --replay-bin "$work/replay" --generator-workers 8 --profile mixed-v1 \
      --t0-ms 1704067200000 "${dims[@]}"
    "$work/replay" -verify -dir "$dest"
  done
  python3 - "$work/$shape-python" "$work/$shape-go" <<'PY'
import json, sys
from pathlib import Path
manifests = [json.loads((Path(p) / "manifest.json").read_text()) for p in sys.argv[1:]]
assert all(m["samples"] == 100_000_000 for m in manifests)
assert manifests[0]["sha256"] == manifests[1]["sha256"]
print("Matched compressed stream", manifests[0]["sha256"])
PY
done
```

## RollupCache 装载

独立的 P10 与 VM 单机实例，每轮创建空库，8 个引擎线程、6 条写入通道。主指标 `http_requests_total` 有 100,000 条序列，每条 1,000 点，间隔 15 秒。每个请求包含 1,000 条序列。每轮包括完整的 1 亿点造数、两端写入、VM 强制刷入和两端点数核对。排除实例启动、编译和后续查询。使用自定义数据形状，没有执行 D 档。

| 路径 | 五轮墙钟秒数 | 中位数 |
|---|---|---:|
| 旧 SQL 生成 JSON 后双写 | 11.899, 10.388, 11.064, 10.909, 10.592 | 10.909 s |
| Go 先写分片再依次回放 | 13.383, 13.262, 13.281, 13.870, 13.579 | 13.383 s |
| Go 流式双写 | 9.987, 9.562, 9.801, 9.466, 9.498 | 9.562 s |

单独截取 SQL 生成并把 JSON 传回客户端的中位数为 1.240 s。Go 生成、压缩并把分片写入磁盘的内部计时为 1.262 s。两者交付的格式和落盘工作不同。流式路径将生成与写入重叠，完整装载比旧方案缩短约 12.4%。普通 PromQL 的 12～22 倍加速只适用于上面的 Python 造数基线。

每轮两端均确认 1 亿点。另核对 ClickHouse 样本值总和及两端 `sum by (job) (rate(http_requests_total[5m]))` 的结果。Go 流式和离线的压缩流摘要一致。旧 SQL 与新 Remote Write 的线上格式不同，未对两者开展全量原始字节比对。
