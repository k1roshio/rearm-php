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
LOAD_PIDS=()
KEEP_WORKDIR=0
LOG="${WORKDIR}/server.log"
METRICS_JSON="${WORKDIR}/metrics.json"
BASELINE_FORK_OPS=0
PRE_KILL_FORK_OPS=0
# Isolate this harness run from other FI jobs / PID reuse.
RUN_ID="${REARM_FI_RUN_ID:-soak-$(date +%s)-$$}"
export REARM_FI_RUN_ID="${RUN_ID}"
# Per-run private state — never share /tmp/rearm-fi-state across soaks.
STATE_DIR="${REARM_FI_STATE_DIR:-/tmp/rearm-fi-${RUN_ID}}"
export REARM_FI_STATE_DIR="${STATE_DIR}"
mkdir -p "${STATE_DIR}"
: >"${STATE_DIR}/kill-fi.errors"
CURL_CONNECT=(--connect-timeout 2 --max-time 5)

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
  for p in "${LOAD_PIDS[@]+"${LOAD_PIDS[@]}"}"; do
    kill "${p}" 2>/dev/null || true
  done
  for p in "${LOAD_PIDS[@]+"${LOAD_PIDS[@]}"}"; do
    wait "${p}" 2>/dev/null || true
  done
  if [[ -n "${SERVER_PID}" ]] && kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill -TERM "${SERVER_PID}" 2>/dev/null || true
    for _ in $(seq 1 50); do
      kill -0 "${SERVER_PID}" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -f "${STATE_DIR}/fault-soak-${PORT}.pid" \
    "${STATE_DIR}/fault-soak-${PORT}.runid" \
    "${STATE_DIR}/fault-soak-${PORT}.identity"
  if [[ "${KEEP_WORKDIR}" -eq 1 ]]; then
    echo "preserved workdir/logs: ${WORKDIR}" >&2
  else
    rm -rf "${WORKDIR}"
  fi
}
trap cleanup EXIT
fail_keep() {
  KEEP_WORKDIR=1
  echo "$*" >&2
  exit 1
}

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

if curl -sf "${CURL_CONNECT[@]}" "http://127.0.0.1:${PORT}/__rearm/health" >/dev/null 2>&1; then
  fail_keep "port ${PORT} already has a healthy rearm instance; pick REARM_FAULT_PORT"
fi

# /proc/<pid>/stat starttime after final ')' (field 20 1-indexed) — safe with spaces in comm.
proc_starttime() {
  local pid="$1"
  python3 - "${pid}" <<'PY'
import sys
pid = sys.argv[1]
try:
    with open(f"/proc/{pid}/stat", encoding="utf-8", errors="replace") as f:
        stat = f.read()
except OSError:
    sys.exit(1)
after = stat.rsplit(")", 1)[-1].split()
# after[0]=state … after[19]=starttime
print(after[19] if len(after) > 19 else "")
PY
}

echo "==> starting rearm-server (fork_scale=true min=1 max=6) run_id=${RUN_ID} on ${REARM_HTTP_ADDR}"
"${BIN}" >"${LOG}" 2>&1 &
SERVER_PID=$!
printf '%s\n' "${SERVER_PID}" >"${STATE_DIR}/fault-soak-${PORT}.pid"
printf '%s\n' "${RUN_ID}" >"${STATE_DIR}/fault-soak-${PORT}.runid"
# Identity ASAP after spawn (pid run_id starttime) so early fail cleanup is scoped.
SPAWN_ST="$(proc_starttime "${SERVER_PID}" || true)"
if [[ -n "${SPAWN_ST}" ]]; then
  printf '%s %s %s\n' "${SERVER_PID}" "${RUN_ID}" "${SPAWN_ST}" >"${STATE_DIR}/fault-soak-${PORT}.identity"
else
  # Provisional: no starttime yet — not a strict proof identity.
  printf '%s %s\n' "${SERVER_PID}" "${RUN_ID}" >"${STATE_DIR}/fault-soak-${PORT}.identity"
fi

ready=0
for _ in $(seq 1 100); do
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    fail_keep "server died during boot"
  fi
  # Health must be our spawned PID (not a stranger on the port).
  if [[ -n "${SPAWN_ST}" ]]; then
    cur_st="$(proc_starttime "${SERVER_PID}" || true)"
    if [[ -n "${cur_st}" && "${cur_st}" != "${SPAWN_ST}" ]]; then
      fail_keep "PID reuse during boot: spawn_st=${SPAWN_ST} now=${cur_st}"
    fi
  fi
  if curl -sf "${CURL_CONNECT[@]}" "http://127.0.0.1:${PORT}/__rearm/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.25
done
[[ "${ready}" -eq 1 ]] || fail_keep "health timeout"

# Post-health: compare starttime; never silently rebind identity to a new process.
POST_ST="$(proc_starttime "${SERVER_PID}" || true)"
[[ -n "${POST_ST}" ]] || fail_keep "could not read server starttime after health"
if [[ -n "${SPAWN_ST}" ]]; then
  if [[ "${POST_ST}" != "${SPAWN_ST}" ]]; then
    fail_keep "starttime changed after health (PID reuse?): spawn=${SPAWN_ST} post=${POST_ST}"
  fi
  # Keep spawn identity unchanged (already has matching starttime).
else
  # Upgrade provisional identity now that starttime is known.
  printf '%s %s %s\n' "${SERVER_PID}" "${RUN_ID}" "${POST_ST}" >"${STATE_DIR}/fault-soak-${PORT}.identity"
fi

fetch_metrics() {
  curl -sf "${CURL_CONNECT[@]}" "http://127.0.0.1:${PORT}/__rearm/metrics" >"${METRICS_JSON}"
}

metric_num() {
  python3 - "${METRICS_JSON}" "$1" <<'PY'
import json, sys
m=json.load(open(sys.argv[1], encoding="utf-8"))
key=sys.argv[2]
v=m.get(key)
if isinstance(v, bool):
    raise SystemExit(f"{key} is bool, expected number")
if v is None and isinstance(m.get("pools"), dict):
    for pool in m["pools"].values():
        if isinstance(pool, dict) and key in pool:
            v=pool.get(key)
            break
if not isinstance(v, (int, float)):
    raise SystemExit(f"{key} missing or non-numeric: {v!r}")
print(int(v))
PY
}

metric_bool() {
  python3 - "${METRICS_JSON}" "$1" <<'PY'
import json, sys
m=json.load(open(sys.argv[1], encoding="utf-8"))
key=sys.argv[2]
v=m.get(key)
if isinstance(v, str):
    raise SystemExit(f"{key} is string {v!r}, expected bool")
if not isinstance(v, bool):
    raise SystemExit(f"{key} missing or non-bool: {v!r}")
print("true" if v else "false")
PY
}

assert_json() {
  python3 - "${METRICS_JSON}" "$@" <<'PY'
import json, sys
path = sys.argv[1]
expr = sys.argv[2]
with open(path, encoding="utf-8") as f:
    m = json.load(f)
fork_ops = m.get("fork_ops")
fork_fallbacks = m.get("fork_fallbacks")
effective = m.get("effective_fork_scale")
if fork_ops is None and isinstance(m.get("pools"), dict):
    for pool in m["pools"].values():
        if isinstance(pool, dict) and "fork_ops" in pool:
            fork_ops = pool.get("fork_ops", fork_ops)
            fork_fallbacks = pool.get("fork_fallbacks", fork_fallbacks)
if isinstance(effective, str):
    raise SystemExit(f"effective_fork_scale is string {effective!r}")
if not isinstance(fork_ops, (int, float)):
    raise SystemExit(f"fork_ops non-numeric: {fork_ops!r}")
if not isinstance(fork_fallbacks, (int, float)):
    raise SystemExit(f"fork_fallbacks non-numeric: {fork_fallbacks!r}")
ns = {
    "m": m,
    "fork_ops": int(fork_ops),
    "fork_fallbacks": int(fork_fallbacks),
    "effective_fork_scale": bool(effective) if isinstance(effective, bool) else False,
}
ok = eval(expr, {"__builtins__": {}}, ns)
if not ok:
    print(f"ASSERT FAILED: {expr}", file=sys.stderr)
    print(json.dumps(m, indent=2)[:4000], file=sys.stderr)
    sys.exit(1)
print(f"ok: {expr} -> fork_ops={ns['fork_ops']} fallbacks={ns['fork_fallbacks']} effective={ns['effective_fork_scale']}")
PY
}

scoped_zombies() {
  # Only descendants of our server (and the server itself).
  # Parse ppid/state after final ')' — comm may contain spaces/parens.
  python3 - "${SERVER_PID}" <<'PY'
import os, sys
root=int(sys.argv[1])

def parse_stat(pid):
    with open(f"/proc/{pid}/stat", encoding="utf-8", errors="replace") as f:
        stat = f.read()
    after = stat.rsplit(")", 1)[-1].split()
    # after[0]=state, after[1]=ppid
    return after[0], int(after[1])

def children(pid):
    out = []
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            _state, ppid = parse_stat(int(name))
            if ppid == pid:
                out.append(int(name))
        except Exception:
            pass
    return out

def walk(pid):
    yield pid
    for c in children(pid):
        yield from walk(c)

z = []
for pid in walk(root):
    try:
        state, _ppid = parse_stat(pid)
        if state == "Z":
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode(errors="replace")
            z.append(f"{pid} {cmd}")
    except Exception:
        pass
if z:
    print("\n".join(z))
    sys.exit(1)
PY
}

# Shared validators used by both production gate and negative controls.
assert_orphan_watch_clean() {
  local watch_name="$1"
  local -n watch_ref="$watch_name"
  for id in "${watch_ref[@]+"${watch_ref[@]}"}"; do
    local pid="${id%%:*}"
    local st="${id#*:}"
    if [[ -z "${st}" ]]; then
      echo "orphan watch entry missing starttime pid=${pid}" >&2
      return 1
    fi
    if [[ -e "/proc/${pid}" ]]; then
      local cur
      cur="$(proc_starttime "${pid}" || true)"
      # Unreadable identity while /proc exists = unresolved failure (not clean).
      if [[ -z "${cur}" ]]; then
        echo "orphan watch unresolved: pid=${pid} /proc live but starttime unreadable" >&2
        return 1
      fi
      if [[ "${cur}" == "${st}" ]]; then
        echo "orphan/surviving pid=${pid} starttime=${st} still live" >&2
        return 1
      fi
    fi
  done
  return 0
}

assert_clean_server_exit() {
  local code="$1"
  if [[ "${code}" -ne 0 ]]; then
    echo "server exit_code=${code} (expected 0 clean shutdown)" >&2
    return 1
  fi
  return 0
}

# Negative controls must invoke the SAME validators and observe failure.
run_negative_controls() {
  echo "==> negative controls (shared validators must fail on decoy / exit 42)"
  local decoy st
  # Argv must match production census filter (php worker).
  php -r 'sleep(300);' &
  decoy=$!
  export REARM_FI_RUN_ID="${RUN_ID}"
  st="$(proc_starttime "${decoy}" || true)"
  [[ -n "${st}" ]] || { kill -KILL "${decoy}" 2>/dev/null || true; fail_keep "negative control: could not read decoy starttime"; }

  local NEG_ORPHAN_WATCH=("${decoy}:${st}")
  if assert_orphan_watch_clean NEG_ORPHAN_WATCH; then
    kill -KILL "${decoy}" 2>/dev/null || true
    fail_keep "negative control: assert_orphan_watch_clean passed with live decoy"
  fi
  echo "ok: assert_orphan_watch_clean failed on live decoy (expected)"

  if assert_clean_server_exit 42; then
    kill -KILL "${decoy}" 2>/dev/null || true
    fail_keep "negative control: assert_clean_server_exit accepted 42"
  fi
  echo "ok: assert_clean_server_exit rejected 42 (expected)"

  kill -KILL "${decoy}" 2>/dev/null || true
  wait "${decoy}" 2>/dev/null || true
  # After kill, same validator must pass.
  if ! assert_orphan_watch_clean NEG_ORPHAN_WATCH; then
    fail_keep "negative control: decoy still reported live after kill"
  fi
  echo "ok: negative controls exercise shared failure + cleanup paths"
}

run_negative_controls

echo "==> baseline metrics (effective fork)"
fetch_metrics
assert_json 'effective_fork_scale == True'
BASELINE_FORK_OPS="$(metric_num fork_ops)"
BASELINE_FALLBACKS="$(metric_num fork_fallbacks)"

echo "==> scale burst to force warm forks"
fail=0
seq 1 60 | xargs -P 16 -I{} bash -c '
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 20 "http://127.0.0.1:'"${PORT}"'/ping?burst={}" || echo 000)
  [[ "${code}" == "200" ]] || exit 1
' || fail=1
if [[ "${fail}" -ne 0 ]]; then
  fail_keep "scale burst failures"
fi

fetch_metrics
assert_json 'fork_ops > 0'
assert_json 'effective_fork_scale == True'
WARM_FORK_OPS="$(metric_num fork_ops)"
WARM_FALLBACKS="$(metric_num fork_fallbacks)"
DELTA_OPS=$((WARM_FORK_OPS - BASELINE_FORK_OPS))
DELTA_FB=$((WARM_FALLBACKS - BASELINE_FALLBACKS))
if [[ "${DELTA_OPS}" -lt 1 ]]; then
  fail_keep "warm burst delta_fork_ops=${DELTA_OPS} (need >0)"
fi
if [[ "${DELTA_FB}" -ne 0 ]]; then
  fail_keep "warm healthy delta_fallbacks=${DELTA_FB} (need 0)"
fi
echo "ok: warm delta fork_ops=${DELTA_OPS} fallbacks=${DELTA_FB}"
# PRE_KILL baseline taken immediately before SIGKILL injection (not before cancel/load).
PRE_KILL_FORK_OPS=0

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
LOAD_PIDS=()
for _ in $(seq 1 "${SOAK_CONC}"); do
  (
    while true; do
      curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping?soak=1" >/dev/null 2>&1 || true
      sleep 0.01
    done
  ) &
  LOAD_PIDS+=($!)
done
sleep 2
fetch_metrics
PRE_KILL_FORK_OPS="$(metric_num fork_ops)"
echo "ok: pre-kill baseline fork_ops=${PRE_KILL_FORK_OPS}"
# Snapshot PHP worker PIDs before kill for orphan tracking after parent exit.
ORPHAN_WATCH=()
# Donors are direct children of rearm-server with REARM_WORKER_ROLE=donor.
# Warm-fork workers are children of the donor (still show donor in /proc/environ —
# putenv does not rewrite it). Cold workers are direct children with role=worker.
killed=0
mapfile -t direct_kids < <(pgrep -P "${SERVER_PID}" 2>/dev/null || true)
for kid in "${direct_kids[@]+"${direct_kids[@]}"}"; do
  envf="/proc/${kid}/environ"
  [[ -r "${envf}" ]] || continue
  role="$(tr '\0' '\n' <"${envf}" | awk -F= '/^REARM_WORKER_ROLE=/{print $2; exit}')"
  if [[ "${role}" == "donor" ]]; then
    mapfile -t grand < <(pgrep -P "${kid}" 2>/dev/null || true)
    for g in "${grand[@]+"${grand[@]}"}"; do
      starttime="$(proc_starttime "${g}" || true)"
      if [[ -z "${starttime}" ]]; then
        echo "skip kill grandchild pid=${g}: missing starttime (fail-closed)" >&2
        continue
      fi
      ORPHAN_WATCH+=("${g}:${starttime}")
      if kill -9 "${g}" 2>/dev/null; then
        dead=0
        for _ in $(seq 1 20); do
          if [[ ! -e "/proc/${g}" ]]; then dead=1; break; fi
          cur="$(proc_starttime "${g}" || true)"
          # Missing cur read ≠ death (could be permission flicker); require explicit mismatch or gone.
          if [[ -n "${cur}" && "${cur}" != "${starttime}" ]]; then dead=1; break; fi
          sleep 0.05
        done
        if [[ "${dead}" -eq 1 ]]; then
          killed=$((killed + 1))
        fi
      fi
    done
  elif [[ "${role}" == "worker" ]]; then
    starttime="$(proc_starttime "${kid}" || true)"
    if [[ -z "${starttime}" ]]; then
      echo "skip kill worker pid=${kid}: missing starttime (fail-closed)" >&2
      continue
    fi
    ORPHAN_WATCH+=("${kid}:${starttime}")
    if kill -9 "${kid}" 2>/dev/null; then
      dead=0
      for _ in $(seq 1 20); do
        if [[ ! -e "/proc/${kid}" ]]; then dead=1; break; fi
        cur="$(proc_starttime "${kid}" || true)"
        if [[ -n "${cur}" && "${cur}" != "${starttime}" ]]; then dead=1; break; fi
        sleep 0.05
      done
      if [[ "${dead}" -eq 1 ]]; then
        killed=$((killed + 1))
      fi
    fi
  fi
done
echo "killed ${killed} worker PHP process(es)"
if [[ "${killed}" -lt 1 ]]; then
  ps -eo pid,ppid,stat,cmd | awk -v s="${SERVER_PID}" 'NR==1 || $1==s || $2==s {print}' >&2 || true
  fail_keep "fault injection killed 0 workers"
fi
sleep 3
for p in "${LOAD_PIDS[@]+"${LOAD_PIDS[@]}"}"; do
  kill "${p}" 2>/dev/null || true
done
for p in "${LOAD_PIDS[@]+"${LOAD_PIDS[@]}"}"; do
  wait "${p}" 2>/dev/null || true
done
LOAD_PIDS=()

echo "==> recover traffic after worker kills (absolute deadline)"
recover_deadline=$((SECONDS + 20))
ok200=0
fail_n=0
attempts=0
while (( SECONDS < recover_deadline )); do
  attempts=$((attempts + 1))
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 3 \
    "http://127.0.0.1:${PORT}/ping?recover=${attempts}" || echo 000)
  if [[ "${code}" == "200" ]]; then
    ok200=$((ok200 + 1))
  else
    fail_n=$((fail_n + 1))
  fi
  if [[ "${ok200}" -ge 3 ]]; then
    break
  fi
  sleep 0.25
done
if [[ "${ok200}" -lt 3 ]]; then
  fail_keep "post-kill recover: only ${ok200}/3 successes within deadline (fails=${fail_n})"
fi
fail=0
seq 1 40 | xargs -P 8 -I{} bash -c '
  code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 20 "http://127.0.0.1:'"${PORT}"'/ping?recover={}" || echo 000)
  [[ "${code}" == "200" ]] || exit 1
' || fail=1
if [[ "${fail}" -ne 0 ]]; then
  fail_keep "post-kill recover burst failures"
fi

fetch_metrics
assert_json 'effective_fork_scale == True'
POST_KILL_OPS="$(metric_num fork_ops)"
DELTA_RECOVER=$((POST_KILL_OPS - PRE_KILL_FORK_OPS))
if [[ "${DELTA_RECOVER}" -lt 1 ]]; then
  fail_keep "after worker kill delta_fork_ops=${DELTA_RECOVER} (need warm recovery >0)"
fi
echo "ok: post-kill warm delta_fork_ops=${DELTA_RECOVER}"

echo "==> soak ${SOAK_SECS}s closed-loop batches concurrency=${SOAK_CONC}"
end=$((SECONDS + SOAK_SECS))
soak_fail=0
while (( SECONDS < end )); do
  seq 1 "${SOAK_CONC}" | xargs -P "${SOAK_CONC}" -I{} bash -c '
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "http://127.0.0.1:'"${PORT}"'/ping?t={}-{}" || echo 000)
    [[ "${code}" == "200" ]] || exit 1
  ' || soak_fail=1
done
if [[ "${soak_fail}" -ne 0 ]]; then
  fail_keep "soak had HTTP failures"
fi

fetch_metrics
assert_json 'fork_ops > 0'
assert_json 'effective_fork_scale == True'
echo "==> final metrics snapshot"
python3 - "${METRICS_JSON}" <<'PY'
import json, sys
m=json.load(open(sys.argv[1], encoding="utf-8"))
keys=("effective_fork_scale","fork_ops","fork_fallbacks","startup_mode")
print({k: m.get(k) for k in keys})
PY

echo "==> scoped zombie check (server tree)"
sleep 1
if ! scoped_zombies; then
  fail_keep "found zombie descendants of server"
fi

echo "==> graceful shutdown under residual load"
(
  for _ in $(seq 1 30); do
    curl -sf --max-time 2 "http://127.0.0.1:${PORT}/ping?drain=1" >/dev/null 2>&1 || true
  done
) &
DRAIN_LOAD=$!
LOAD_PIDS+=("${DRAIN_LOAD}")
sleep 0.3
kill -TERM "${SERVER_PID}" 2>/dev/null || true
# Bounded wait: do not hang forever on stuck shutdown.
exit_code=0
waited=0
while kill -0 "${SERVER_PID}" 2>/dev/null; do
  if [[ "${waited}" -ge 100 ]]; then
    kill -KILL "${SERVER_PID}" 2>/dev/null || true
    fail_keep "server did not exit within shutdown deadline"
  fi
  sleep 0.1
  waited=$((waited + 1))
done
# Correct status capture (do not invert with `if ! wait`).
wait "${SERVER_PID}" || exit_code=$?
if ! assert_clean_server_exit "${exit_code}"; then
  fail_keep "server exit_code=${exit_code} (expected 0 clean shutdown)"
fi
SERVER_PID=""
if ! assert_orphan_watch_clean ORPHAN_WATCH; then
  fail_keep "orphan watch reported surviving worker after server exit"
fi
# Fail if rearm-server/php workers still carry this harness run-id (reparented orphans).
# Ignore the soak shell itself (also exports REARM_FI_RUN_ID).
if leftover="$(python3 - "${RUN_ID}" <<'PY'
import os, sys
run_id = sys.argv[1]
me = os.getpid()
hit = []
for name in os.listdir("/proc"):
    if not name.isdigit():
        continue
    pid = int(name)
    if pid == me:
        continue
    try:
        cmd_b = open(f"/proc/{pid}/cmdline", "rb").read()
    except OSError:
        continue
    cmd = cmd_b.replace(b"\0", b" ").decode(errors="replace")
    interesting = (
        b"rearm-server" in cmd_b
        or b"echo-worker.php" in cmd_b
        or b"worker.php" in cmd_b
        or (b"php" in cmd_b and b"octane" in cmd_b)
    )
    if not interesting:
        continue
    try:
        env = open(f"/proc/{pid}/environ", "rb").read().split(b"\0")
    except OSError:
        continue
    marker = f"REARM_FI_RUN_ID={run_id}".encode()
    if marker in env:
        hit.append(f"{pid} {cmd}")
if hit:
    print("\n".join(hit))
    sys.exit(1)
PY
)"; then
  :
else
  fail_keep "orphans still carrying REARM_FI_RUN_ID=${RUN_ID}: ${leftover}"
fi
kill "${DRAIN_LOAD}" 2>/dev/null || true
wait "${DRAIN_LOAD}" 2>/dev/null || true
LOAD_PIDS=()

echo "==> post-shutdown socket cleanup"
if ls "${WORKDIR}/socks"/*.sock >/dev/null 2>&1; then
  fail_keep "UDS sockets remain after shutdown"
fi

echo "FORK FAULT SOAK OK"
