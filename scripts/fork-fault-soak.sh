#!/usr/bin/env bash
# Linux/WSL warm-fork fault injection + short soak.
# Asserts committed fork_ops, exercises cancel/kill/partial clients, drain, zombies.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PKG="${ROOT}/packages/octane-driver"
ECHO_WORKER="${PKG}/bin/echo-worker.php"
WORKDIR="$(mktemp -d /tmp/rearm-fork-fault.XXXXXX)"
PORT="${REARM_FAULT_PORT:-18082}"
SOAK_SECS="${REARM_SOAK_SECS:-20}"
SOAK_CONC="${REARM_SOAK_CONC:-12}"
SERVER_PID=""
LOG="${WORKDIR}/server.log"
METRICS_JSON="${WORKDIR}/metrics.json"

if ! command -v cargo >/dev/null 2>&1; then
  # shellcheck disable=SC1091
  [[ -f "${HOME}/.cargo/env" ]] && source "${HOME}/.cargo/env"
fi
command -v cargo >/dev/null 2>&1 || { echo "cargo not found" >&2; exit 1; }
command -v php >/dev/null 2>&1 || { echo "php not found" >&2; exit 1; }
command -v curl >/dev/null 2>&1 || { echo "curl not found" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "python3 not found" >&2; exit 1; }

php -r 'exit(function_exists("pcntl_fork") && function_exists("pcntl_waitpid") ? 0 : 1);' \
  || { echo "PHP pcntl_fork/waitpid required for fork fault soak" >&2; exit 1; }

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
export REARM_WORKERS=1
export REARM_WORKERS_MAX=6
export REARM_FORK_SCALE=true
export REARM_APP_ROOT="${WORKDIR}/app"
export REARM_UPLOAD_DIR="${WORKDIR}/uploads"
export REARM_SOCK_DIR="${WORKDIR}/socks"
export REARM_WORKER_SCRIPT="${ECHO_WORKER}"
export REARM_PHP_BIN="${REARM_PHP_BIN:-php}"
export REARM_COMPRESS=off
export REARM_MAX_REQUESTS=30
export REARM_MAX_PENDING=256
export REARM_MAX_INFLIGHT=512
export REARM_MAX_INFLIGHT_BYTES=$((64 * 1024 * 1024))
export REARM_MAX_CONNECTIONS=1024
export REARM_SCALE_UP_WAITERS=1
export REARM_SCALE_UP_QUEUE_MS=5
export REARM_SCALE_UP_BATCH=4

echo "==> starting rearm-server (fork_scale=true min=1 max=6) on ${REARM_HTTP_ADDR}"
"${BIN}" >"${LOG}" 2>&1 &
SERVER_PID=$!

ready=0
for _ in $(seq 1 100); do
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

fetch_metrics() {
  curl -sf "http://127.0.0.1:${PORT}/__rearm/metrics" >"${METRICS_JSON}"
}

assert_json() {
  python3 - "${METRICS_JSON}" "$@" <<'PY'
import json, sys
path = sys.argv[1]
expr = sys.argv[2]
with open(path, encoding="utf-8") as f:
    m = json.load(f)
# Support nested keys like pools.short.fork_ops via flat top-level first.
ns = {"m": m}
# Flatten common locations
fork_ops = m.get("fork_ops")
fork_fallbacks = m.get("fork_fallbacks")
effective = m.get("effective_fork_scale")
if fork_ops is None and isinstance(m.get("pools"), dict):
    for pool in m["pools"].values():
        if isinstance(pool, dict) and "fork_ops" in pool:
            fork_ops = pool.get("fork_ops", fork_ops)
            fork_fallbacks = pool.get("fork_fallbacks", fork_fallbacks)
ns.update({
    "fork_ops": fork_ops if fork_ops is not None else 0,
    "fork_fallbacks": fork_fallbacks if fork_fallbacks is not None else 0,
    "effective_fork_scale": bool(effective) if effective is not None else False,
})
ok = eval(expr, {"__builtins__": {}}, ns)
if not ok:
    print(f"ASSERT FAILED: {expr}", file=sys.stderr)
    print(json.dumps(m, indent=2)[:4000], file=sys.stderr)
    sys.exit(1)
print(f"ok: {expr} -> fork_ops={ns['fork_ops']} fallbacks={ns['fork_fallbacks']} effective={ns['effective_fork_scale']}")
PY
}

echo "==> baseline metrics (effective fork)"
fetch_metrics
assert_json 'effective_fork_scale == True'

echo "==> scale burst to force warm forks"
fail=0
seq 1 60 | xargs -P 16 -I{} bash -c '
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 20 "http://127.0.0.1:'"${PORT}"'/ping?burst={}" || echo 000)
  [[ "${code}" == "200" ]] || exit 1
' || fail=1
if [[ "${fail}" -ne 0 ]]; then
  echo "scale burst failures" >&2
  tail -n 120 "${LOG}" >&2 || true
  exit 1
fi

fetch_metrics
assert_json 'fork_ops > 0'
# Happy-path soak may still see rare fallbacks; require ops dominate.
assert_json 'fork_ops >= fork_fallbacks'

echo "==> fault: cancelled / truncated clients (partial reads)"
for i in $(seq 1 40); do
  # Connect and abort immediately — server must not hang donor/reaper.
  timeout 0.05 curl -s "http://127.0.0.1:${PORT}/ping?cancel=${i}" >/dev/null 2>&1 || true
  # Incomplete HTTP then close (python; nc may be missing).
  python3 - "${PORT}" "${i}" <<'PY' >/dev/null 2>&1 || true
import socket, sys, time
port=int(sys.argv[1]); i=sys.argv[2]
s=socket.socket(); s.settimeout(0.2)
try:
    s.connect(("127.0.0.1", port))
    s.sendall(f"GET /ping?trunc={i} HTTP/1.1\r\nHost: x\r\n".encode())
    time.sleep(0.02)
finally:
    s.close()
PY
done

echo "==> fault: SIGKILL worker PHP only (preserve donor)"
load_pids=()
for _ in $(seq 1 "${SOAK_CONC}"); do
  (
    while true; do
      curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping?soak=1" >/dev/null 2>&1 || true
      sleep 0.01
    done
  ) &
  load_pids+=($!)
done
sleep 2
# Donors are direct children of rearm-server with REARM_WORKER_ROLE=donor.
# Warm-fork workers are children of the donor (still show donor in /proc/environ —
# putenv does not rewrite it). Cold workers are direct children with role=worker.
# Never bare `wait` (would wait on server).
killed=0
mapfile -t direct_kids < <(pgrep -P "${SERVER_PID}" 2>/dev/null || true)
for kid in "${direct_kids[@]+"${direct_kids[@]}"}"; do
  envf="/proc/${kid}/environ"
  [[ -r "${envf}" ]] || continue
  role="$(tr '\0' '\n' <"${envf}" | awk -F= '/^REARM_WORKER_ROLE=/{print $2; exit}')"
  if [[ "${role}" == "donor" ]]; then
    mapfile -t grand < <(pgrep -P "${kid}" 2>/dev/null || true)
    for g in "${grand[@]+"${grand[@]}"}"; do
      kill -9 "${g}" 2>/dev/null || true
      killed=$((killed + 1))
    done
  elif [[ "${role}" == "worker" ]]; then
    kill -9 "${kid}" 2>/dev/null || true
    killed=$((killed + 1))
  fi
done
echo "killed ${killed} worker PHP process(es)"
if [[ "${killed}" -lt 1 ]]; then
  echo "fault injection killed 0 workers (expected warm-fork children under donor)" >&2
  # Dump tree for diagnosis, then fail — otherwise soak is a no-op FI.
  ps -eo pid,ppid,stat,cmd | awk -v s="${SERVER_PID}" '
    NR==1 {print; next}
    $1==s || $2==s {print}
  ' >&2 || true
  pgrep -P "${SERVER_PID}" -a >&2 || true
  exit 1
fi
sleep 3
for p in "${load_pids[@]+"${load_pids[@]}"}"; do
  kill "${p}" 2>/dev/null || true
done
for p in "${load_pids[@]+"${load_pids[@]}"}"; do
  wait "${p}" 2>/dev/null || true
done

echo "==> recover traffic after worker kills (retry window)"
recovered=0
for attempt in $(seq 1 30); do
  if curl -sf --max-time 10 "http://127.0.0.1:${PORT}/ping?recover=${attempt}" >/dev/null; then
    recovered=1
    break
  fi
  sleep 0.5
done
if [[ "${recovered}" -ne 1 ]]; then
  echo "post-kill recover never got HTTP 200" >&2
  tail -n 160 "${LOG}" >&2 || true
  exit 1
fi
fail=0
seq 1 40 | xargs -P 8 -I{} bash -c '
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 20 "http://127.0.0.1:'"${PORT}"'/ping?recover={}" || echo 000)
  [[ "${code}" == "200" ]] || exit 1
' || fail=1
if [[ "${fail}" -ne 0 ]]; then
  echo "post-kill recover burst failures" >&2
  tail -n 160 "${LOG}" >&2 || true
  exit 1
fi

echo "==> soak ${SOAK_SECS}s open-loop concurrency=${SOAK_CONC}"
end=$((SECONDS + SOAK_SECS))
soak_fail=0
while (( SECONDS < end )); do
  seq 1 "${SOAK_CONC}" | xargs -P "${SOAK_CONC}" -I{} bash -c '
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "http://127.0.0.1:'"${PORT}"'/ping?t={}-{}" || echo 000)
    [[ "${code}" == "200" ]] || exit 1
  ' || soak_fail=1
done
if [[ "${soak_fail}" -ne 0 ]]; then
  echo "soak had HTTP failures" >&2
  tail -n 160 "${LOG}" >&2 || true
  exit 1
fi

fetch_metrics
assert_json 'fork_ops > 0'
echo "==> final metrics snapshot"
python3 - "${METRICS_JSON}" <<'PY'
import json, sys
m=json.load(open(sys.argv[1], encoding="utf-8"))
keys=("effective_fork_scale","fork_ops","fork_fallbacks","startup_mode")
print({k: m.get(k) for k in keys})
PY

echo "==> zombie check"
sleep 1
zombies="$(ps -eo stat,pid,ppid,cmd | awk '$1 ~ /Z/ && $0 ~ /php|rearm/ {print}' || true)"
if [[ -n "${zombies}" ]]; then
  echo "found zombie processes:" >&2
  echo "${zombies}" >&2
  exit 1
fi

echo "==> graceful shutdown under residual load"
(
  for _ in $(seq 1 30); do
    curl -sf --max-time 2 "http://127.0.0.1:${PORT}/ping?drain=1" >/dev/null 2>&1 || true
  done
) &
DRAIN_LOAD=$!
sleep 0.3
kill -TERM "${SERVER_PID}" 2>/dev/null || true
wait "${SERVER_PID}" 2>/dev/null || true
SERVER_PID=""
kill "${DRAIN_LOAD}" 2>/dev/null || true
wait "${DRAIN_LOAD}" 2>/dev/null || true

echo "==> post-shutdown zombie check"
sleep 1
zombies="$(ps -eo stat,pid,ppid,cmd | awk '$1 ~ /Z/ && $0 ~ /php|rearm/ {print}' || true)"
if [[ -n "${zombies}" ]]; then
  echo "zombies after shutdown:" >&2
  echo "${zombies}" >&2
  exit 1
fi

echo "FORK FAULT SOAK OK"
