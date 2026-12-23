#!/usr/bin/env bash
# Build the shared Go CLI. Keep the caller's working directory for relative CLI paths.
set -euo pipefail
export BENCH_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [[ -n "${BENCH_BIN:-}" ]]; then
    exec "${BENCH_BIN}" "$@"
fi
export PATH="${PATH}:/usr/local/go/bin"
(
    cd "${BENCH_ROOT}"
    mkdir -p build
    go build -o build/bench ./cmd/bench
)
exec "${BENCH_ROOT}/build/bench" "$@"
