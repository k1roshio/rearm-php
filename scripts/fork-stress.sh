#!/usr/bin/env bash
# Fork scale stress / regression checks (Linux/WSL).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PKG="${ROOT}/packages/octane-driver"
ECHO_WORKER="${PKG}/bin/echo-worker.php"
WORKDIR="$(mktemp -d /tmp/rearm-fork-stress.XXXXXX)"
PORT="${REARM_STRESS_PORT:-18081}"
REQUESTS="${REARM_STRESS_REQUESTS:-80}"
CONCURRENCY="${REARM_STRESS_CONCURRENCY:-8}"
SERVER_PID=""
LOG="${WORKDIR}/server.log"

if ! command -v cargo >/dev/null 2>&1; then
  # shellcheck disable=SC1091
  [[ -f "${HOME}/.cargo/env" ]] && source "${HOME}/.cargo/env"
fi
command -v cargo >/dev/null 2>&1 || { echo "cargo not found" >&2; exit 1; }
command -v php >/dev/null 2>&1 || { echo "php not found" >&2; exit 1; }
command -v curl >/dev/null 2>&1 || { echo "curl not found" >&2; exit 1; }

cleanup() {
  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

echo "==> workdir ${WORKDIR}"
if [[ ! -f "${PKG}/vendor/autoload.php" ]]; then
  (cd "${PKG}" && composer install --no-interaction --ignore-platform-reqs)
fi

echo "==> cargo build -p rearm-server"
(cd "${ROOT}" && cargo build -p rearm-server)
BIN="${ROOT}/target/debug/rearm-server"
[[ -x "${BIN}" ]] || BIN="${ROOT}/target/release/rearm-server"

mkdir -p "${WORKDIR}/app/public" "${WORKDIR}/uploads" "${WORKDIR}/socks"
echo ok >"${WORKDIR}/app/public/index.html"

export REARM_HTTP_ADDR="127.0.0.1:${PORT}"
export REARM_HTTP3=false
export REARM_WORKERS=2
export REARM_WORKERS_MAX=8
export REARM_FORK_SCALE=true
export REARM_APP_ROOT="${WORKDIR}/app"
export REARM_UPLOAD_DIR="${WORKDIR}/uploads"
export REARM_SOCK_DIR="${WORKDIR}/socks"
export REARM_WORKER_SCRIPT="${ECHO_WORKER}"
export REARM_PHP_BIN="${REARM_PHP_BIN:-php}"
export REARM_COMPRESS=off
export REARM_MAX_REQUESTS=20
export REARM_MAX_PENDING=256
export REARM_MAX_INFLIGHT=512
export REARM_MAX_INFLIGHT_BYTES=$((64 * 1024 * 1024))
export REARM_MAX_CONNECTIONS=1024
export REARM_SCALE_UP_WAITERS=1
export REARM_SCALE_UP_QUEUE_MS=10

echo "==> starting rearm-server (fork_scale=true) on ${REARM_HTTP_ADDR}"
"${BIN}" >"${LOG}" 2>&1 &
SERVER_PID=$!

ready=0
for _ in $(seq 1 80); do
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    echo "server died during boot" >&2
    cat "${LOG}" >&2 || true
    exit 1
  fi
  if curl -sf "http://127.0.0.1:${PORT}/__rearm/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.25
done
[[ "${ready}" -eq 1 ]] || { echo "health timeout" >&2; cat "${LOG}" >&2; exit 1; }

echo "==> burst ${REQUESTS} requests concurrency=${CONCURRENCY}"
fail=0
seq 1 "${REQUESTS}" | xargs -P "${CONCURRENCY}" -I{} bash -c '
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 15 "http://127.0.0.1:'"${PORT}"'/ping?i={}" || echo 000)
  if [[ "${code}" != "200" ]]; then
    echo "request {} -> HTTP ${code}" >&2
    exit 1
  fi
' || fail=1

if [[ "${fail}" -ne 0 ]]; then
  echo "burst had failures" >&2
  tail -n 80 "${LOG}" >&2 || true
  exit 1
fi

echo "==> recycle churn"
seq 1 "${REQUESTS}" | xargs -P "${CONCURRENCY}" -I{} \
  curl -sf --max-time 15 "http://127.0.0.1:${PORT}/ping?recycle={}" >/dev/null \
  || true

echo "==> zombie check"
sleep 1
zombies="$(ps -eo stat,pid,ppid,cmd | awk '$1 ~ /Z/ && $0 ~ /php|rearm/ {print}' || true)"
if [[ -n "${zombies}" ]]; then
  echo "found zombie processes:" >&2
  echo "${zombies}" >&2
  exit 1
fi

echo "==> metrics still ok + warm fork proof"
METRICS="$(curl -sf "http://127.0.0.1:${PORT}/__rearm/metrics")"
echo "${METRICS}" | grep -q rearm-server
python3 -c '
import json,sys
m=json.loads(sys.argv[1])
ops=int(m.get("fork_ops") or 0)
fb=int(m.get("fork_fallbacks") or 0)
eff=bool(m.get("effective_fork_scale"))
print(f"fork_ops={ops} fork_fallbacks={fb} effective_fork_scale={eff}")
if not eff:
    raise SystemExit("effective_fork_scale is false")
if ops <= 0:
    raise SystemExit("fork_ops must be > 0 for warm fork stress")
' "${METRICS}"

echo "FORK STRESS OK"
