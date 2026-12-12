#!/usr/bin/env bash
# Local microbench harness (Linux/WSL). Requires wrk or wrk2 and a running
# rearm-server (or starts smoke-like echo-worker stack).
#
# Usage:
#   ./scripts/local-bench.sh                 # against REARM_BENCH_URL (default :8080)
#   REARM_BENCH_URL=http://127.0.0.1:18080 ./scripts/local-bench.sh
set -euo pipefail

URL="${REARM_BENCH_URL:-http://127.0.0.1:8080}"
THREADS="${REARM_BENCH_THREADS:-4}"
CONNECTIONS="${REARM_BENCH_CONNECTIONS:-64}"
DURATION="${REARM_BENCH_DURATION:-15s}"

if ! command -v wrk >/dev/null 2>&1; then
  echo "wrk not found; install wrk/wrk2 for local benches" >&2
  exit 1
fi

echo "==> health"
curl -sf "${URL}/__rearm/health" >/dev/null

echo "==> wrk GET /ping  threads=${THREADS} connections=${CONNECTIONS} duration=${DURATION}"
wrk -t"${THREADS}" -c"${CONNECTIONS}" -d"${DURATION}" --latency "${URL}/ping"

echo "==> wrk GET /__rearm/health (control plane)"
wrk -t"${THREADS}" -c"${CONNECTIONS}" -d"5s" --latency "${URL}/__rearm/health"

echo "BENCH OK — compare p99/RPS against equal-worker Swoole/FrankenPHP on the same host"
