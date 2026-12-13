#!/usr/bin/env bash
# P1.7 — Production isolation / reliability soak against Laravel bench app.
#
# Phases (defaults match roadmap; override with P17_PHASE / P17_*_SECS):
#   isolation   30m  — single-worker, no cross-request state leak
#   mixed        2h  — mixed Laravel workload, memory/correctness/latency
#   saturation   1h  — sustained high offered RPS, backpressure/CPU/PSS
#   elastic      2h  — warm fork scale-up/down lifecycle
#   fault        1h  — donor death / worker crash / restart recovery
#   long       12–24h — leak / degradation soak
#
# Usage:
#   bash scripts/p17-isolation-soak.sh              # all phases
#   P17_PHASE=isolation bash scripts/p17-isolation-soak.sh
#   P17_PHASE=isolation P17_ISOLATION_SECS=1800 bash ...
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP="${BENCH_APP:-$HOME/rearm-bench/app}"
NATIVE="${REARM_NATIVE:-$HOME/rearm-bench}"
OUT_ROOT="${P17_OUT:-$APP/storage/bench-results/p17-soak-$(date -u +%Y%m%dT%H%M%SZ)}"
PORT="${P17_PORT:-8020}"
PHASE="${P17_PHASE:-all}"

ISOLATION_SECS="${P17_ISOLATION_SECS:-1800}"
MIXED_SECS="${P17_MIXED_SECS:-7200}"
SATURATION_SECS="${P17_SATURATION_SECS:-3600}"
ELASTIC_SECS="${P17_ELASTIC_SECS:-7200}"
FAULT_SECS="${P17_FAULT_SECS:-3600}"
LONG_SECS="${P17_LONG_SECS:-43200}"  # 12h default; set 86400 for 24h

SAMPLE_EVERY="${P17_SAMPLE_EVERY:-30}"
VEGETA_BIN="${VEGETA_BIN:-vegeta}"

mkdir -p "$OUT_ROOT" /tmp/rearm-p17-socks
SUMMARY="$OUT_ROOT/summary.md"
PROGRESS="$OUT_ROOT/progress.txt"
: >"$PROGRESS"
{
  echo "# P1.7 isolation / reliability soak"
  echo "- started: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "- out: $OUT_ROOT"
  echo "- phase selector: $PHASE"
  echo ""
} | tee "$SUMMARY"

log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$PROGRESS"; }
fail_phase() {
  local name="$1" reason="$2"
  echo "- **$name: FAIL** — $reason" | tee -a "$SUMMARY"
  log "FAIL $name: $reason"
  return 1
}
pass_phase() {
  local name="$1"
  echo "- **$name: PASS**" | tee -a "$SUMMARY"
  log "PASS $name"
}

# ---------- process helpers ----------
kill_server() {
  if [[ -f "$OUT_ROOT/rearm.pid" ]]; then
    local pid
    pid=$(cat "$OUT_ROOT/rearm.pid" || true)
    [[ -n "${pid:-}" ]] && kill -- "-$pid" 2>/dev/null || kill "$pid" 2>/dev/null || true
  fi
  fuser -k "${PORT}/tcp" 2>/dev/null || true
  pkill -f "rearm-p17-socks" 2>/dev/null || true
  sleep 1
}

count_orphans() {
  # PHP workers / rearm-server not belonging to our current pid file tree.
  pgrep -af 'octane-driver-rearm/bin/worker.php' 2>/dev/null | wc -l | tr -d ' '
}

metrics_json() {
  curl -sf --max-time 3 "http://127.0.0.1:${PORT}/__rearm/metrics?format=json&reset_timing=0" || echo '{}'
}

rss_kb() {
  local pid="$1"
  [[ -r "/proc/$pid/status" ]] || { echo 0; return; }
  awk '/^VmRSS:/ {print $2}' "/proc/$pid/status"
}

pss_kb_sum() {
  # Sum Pss across rearm-server + its PHP children (best-effort).
  local total=0 p
  for p in $(pgrep -f "rearm-server|octane-driver-rearm/bin/worker.php" 2>/dev/null || true); do
    if [[ -r "/proc/$p/smaps_rollup" ]]; then
      local v
      v=$(awk '/^Pss:/ {print $2}' "/proc/$p/smaps_rollup" 2>/dev/null || echo 0)
      total=$((total + v))
    fi
  done
  echo "$total"
}

start_server() {
  local workers="$1"
  local workers_max="${2:-$workers}"
  kill_server
  cd "$APP"
  rsync -a --delete --exclude vendor --exclude .git \
    "$ROOT/packages/octane-driver/" "$APP/vendor/k1roshio/octane-driver-rearm/" 2>/dev/null || true
  rsync -a "$ROOT/apps/bench/app/Http/Controllers/BenchController.php" \
    "$APP/app/Http/Controllers/BenchController.php" 2>/dev/null || true
  rsync -a "$ROOT/apps/bench/routes/bench.php" "$APP/routes/bench.php" 2>/dev/null || true

  export REARM_BIN="${REARM_BIN:-$NATIVE/bin/rearm-server}"
  export REARM_SOCK_DIR=/tmp/rearm-p17-socks
  export REARM_UPLOAD_DIR=/tmp/rearm-p17-uploads
  export REARM_COMPRESS=off REARM_LONG_PATHS=
  export REARM_FORK_SCALE=true
  export REARM_WORKERS="$workers" REARM_WORKERS_MAX="$workers_max"
  export REARM_APP_ROOT="$APP"
  export REARM_WORKER_SCRIPT="$APP/vendor/k1roshio/octane-driver-rearm/bin/worker.php"
  export REARM_PHP_BIN="$(command -v php)"
  export OCTANE_SERVER=rearm
  export REARM_HTTP_ADDR=127.0.0.1:${PORT}
  export REARM_IPC_TIMING=0
  export REARM_OCTANE_FLUSH_FASTPATH=1
  export REARM_OCTANE_TERMINATE_FASTPATH=0
  export REARM_OCTANE_GIVE_NEW_BATCH=0
  export REARM_OCTANE_HYDRATE_DIRECT=0
  mkdir -p "$REARM_SOCK_DIR" "$REARM_UPLOAD_DIR"

  setsid php artisan octane:start --server=rearm --host=127.0.0.1 --port="$PORT" \
    --workers="$workers" </dev/null >"$OUT_ROOT/rearm-${workers}w.log" 2>&1 &
  echo $! >"$OUT_ROOT/rearm.pid"
  for _ in $(seq 1 120); do
    curl -sf --max-time 2 "http://127.0.0.1:${PORT}/ping" >/dev/null && return 0
    sleep 0.25
  done
  log "server start failed workers=$workers"
  tail -50 "$OUT_ROOT/rearm-${workers}w.log" | tee -a "$PROGRESS"
  return 1
}

isolation_gate_once() {
  local default_locale after log_after mixed
  default_locale=$(curl -sf --max-time 5 "http://127.0.0.1:${PORT}/bench/state/probe?kind=locale" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["locale"])')
  curl -s -o /dev/null --max-time 5 \
    "http://127.0.0.1:${PORT}/bench/state/mutate?kind=locale&locale=fr" || true
  after=$(curl -sf --max-time 5 "http://127.0.0.1:${PORT}/bench/state/probe?kind=locale")
  echo "$after" | DEFAULT="$default_locale" python3 -c \
    'import os,json,sys; d=json.load(sys.stdin); sys.exit(0 if d["locale"]==os.environ["DEFAULT"] else 1)' \
    || return 1

  curl -s -o /dev/null --max-time 5 \
    "http://127.0.0.1:${PORT}/bench/state/mutate?kind=log" || true
  log_after=$(curl -sf --max-time 5 "http://127.0.0.1:${PORT}/bench/state/probe?kind=log")
  echo "$log_after" | python3 -c \
    'import json,sys; d=json.load(sys.stdin); c=d.get("shared") or {}; sys.exit(0 if "rearm_iso" not in c else 1)' \
    || return 1

  curl -s -o /dev/null --max-time 5 \
    "http://127.0.0.1:${PORT}/bench/state/mutate?kind=locale&locale=fr" || true
  curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping" >/dev/null
  mixed=$(curl -sf --max-time 5 "http://127.0.0.1:${PORT}/bench/state/probe?kind=locale")
  echo "$mixed" | DEFAULT="$default_locale" python3 -c \
    'import os,json,sys; d=json.load(sys.stdin); sys.exit(0 if d["locale"]==os.environ["DEFAULT"] else 1)' \
    || return 1
  return 0
}

sample_row() {
  local phase="$1" elapsed="$2" tag="$3"
  local m pss orphans busy waiters forget
  m=$(metrics_json)
  pss=$(pss_kb_sum)
  orphans=$(count_orphans)
  busy=$(echo "$m" | python3 -c 'import sys,json; d=json.load(sys.stdin); p=d.get("worker") or d.get("pools",{}).get("worker") or {}; print(p.get("busy",0))' 2>/dev/null || echo 0)
  waiters=$(echo "$m" | python3 -c 'import sys,json; d=json.load(sys.stdin); p=d.get("worker") or d.get("pools",{}).get("worker") or {}; print(p.get("waiters",0))' 2>/dev/null || echo 0)
  forget=$(echo "$m" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("forget_dropped",0))' 2>/dev/null || echo 0)
  echo "$elapsed,$tag,pss_kb=$pss,orphans=$orphans,busy=$busy,waiters=$waiters,forget_dropped=$forget" \
    >>"$OUT_ROOT/${phase}-samples.csv"
  echo "$m" >"$OUT_ROOT/${phase}-metrics-latest.json"
}

run_vegeta_bg() {
  local tag="$1" path="$2" rate="$3" duration="$4"
  echo "GET http://127.0.0.1:${PORT}${path}" | "$VEGETA_BIN" attack \
    -rate="${rate}/s" -duration="$duration" -connections=64 -http2=false -timeout=5s \
    >"$OUT_ROOT/${tag}.bin" &
  echo $! >"$OUT_ROOT/${tag}.vegeta.pid"
}

wait_vegeta() {
  local tag="$1"
  local pid
  pid=$(cat "$OUT_ROOT/${tag}.vegeta.pid" 2>/dev/null || true)
  [[ -n "${pid:-}" ]] && wait "$pid" 2>/dev/null || true
  if [[ -f "$OUT_ROOT/${tag}.bin" ]]; then
    "$VEGETA_BIN" report -type=json <"$OUT_ROOT/${tag}.bin" >"$OUT_ROOT/${tag}.json" || true
  fi
}

vegeta_ok_ratio() {
  local tag="$1"
  python3 - "$OUT_ROOT/${tag}.json" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
if not p.exists():
    print("0"); raise SystemExit
j=json.loads(p.read_text())
print(j.get("success",0))
PY
}

vegeta_p99_ms() {
  local tag="$1"
  python3 - "$OUT_ROOT/${tag}.json" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
if not p.exists():
    print("nan"); raise SystemExit
j=json.loads(p.read_text())
print(round(j["latencies"]["99th"]/1e6, 3))
PY
}

# ---------- phases ----------
phase_isolation() {
  local secs="$ISOLATION_SECS"
  local phase=isolation
  log "START $phase (${secs}s, workers=1)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  start_server 1 1 || { fail_phase "$phase" "server start"; return 1; }

  local baseline_pss fails=0 checks=0
  baseline_pss=$(pss_kb_sum)
  echo "$baseline_pss" >"$OUT_ROOT/${phase}-baseline-pss.txt"

  # Background light load so isolation runs under traffic.
  run_vegeta_bg "${phase}-load" /ping 50 "${secs}s"

  local start end elapsed
  start=$(date +%s)
  end=$((start + secs))
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    if ! isolation_gate_once; then
      fails=$((fails + 1))
      log "isolation gate FAIL at t=${elapsed}s"
      if (( fails >= 3 )); then
        wait_vegeta "${phase}-load" || true
        kill_server
        fail_phase "$phase" "repeated state leak (fails=$fails)"
        return 1
      fi
    else
      checks=$((checks + 1))
    fi
    sample_row "$phase" "$elapsed" gate
    sleep "$SAMPLE_EVERY"
  done

  wait_vegeta "${phase}-load"
  local ok p99 final_pss orphans forget
  ok=$(vegeta_ok_ratio "${phase}-load")
  p99=$(vegeta_p99_ms "${phase}-load")
  final_pss=$(pss_kb_sum)
  orphans=$(count_orphans)
  forget=$(python3 -c 'import json; d=json.load(open("'"$OUT_ROOT/${phase}-metrics-latest.json"'")); print(d.get("forget_dropped",0))' 2>/dev/null || echo 0)

  {
    echo "## isolation"
    echo "- duration_s: $secs"
    echo "- isolation_checks: $checks fails=$fails"
    echo "- vegeta_success: $ok p99_ms=$p99"
    echo "- pss_kb baseline=$baseline_pss final=$final_pss"
    echo "- orphans_at_end: $orphans forget_dropped=$forget"
  } | tee -a "$SUMMARY"

  kill_server
  # Expected: 0 workers after kill; allow brief settle
  sleep 2
  orphans=$(count_orphans)
  if (( fails > 0 )); then
    fail_phase "$phase" "had $fails isolation failures"
    return 1
  fi
  # success ratio under light load should be ~1.0
  python3 -c "import sys; sys.exit(0 if float('$ok') >= 0.99 else 1)" \
    || { fail_phase "$phase" "success ratio $ok < 0.99"; return 1; }
  pass_phase "$phase"
}

phase_mixed() {
  local secs="$MIXED_SECS"
  local phase=mixed
  log "START $phase (${secs}s, workers=8)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  start_server 8 8 || { fail_phase "$phase" "server start"; return 1; }
  local baseline_pss
  baseline_pss=$(pss_kb_sum)

  # Mixed path weights via rotating vegeta targets.
  cat >"$OUT_ROOT/mixed.targets" <<EOF
GET http://127.0.0.1:${PORT}/ping
GET http://127.0.0.1:${PORT}/bench/json
GET http://127.0.0.1:${PORT}/bench/mixed
GET http://127.0.0.1:${PORT}/bench/laravel
EOF
  "$VEGETA_BIN" attack -targets="$OUT_ROOT/mixed.targets" -rate=200/s \
    -duration="${secs}s" -connections=128 -http2=false -timeout=5s \
    >"$OUT_ROOT/${phase}-load.bin" &
  echo $! >"$OUT_ROOT/${phase}-load.vegeta.pid"

  local start elapsed fails=0
  start=$(date +%s)
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    # Spot isolation under multi-worker is probabilistic; still probe.
    if ! isolation_gate_once; then
      fails=$((fails + 1))
      log "mixed spot isolation FAIL t=${elapsed}s (informational under multi-worker)"
    fi
    sample_row "$phase" "$elapsed" sample
    # Abort on unexplained monotonic PSS growth > 3x baseline sustained
    local pss
    pss=$(pss_kb_sum)
    if (( baseline_pss > 0 && pss > baseline_pss * 4 )); then
      log "PSS blow-up pss=$pss baseline=$baseline_pss"
      kill "$(cat "$OUT_ROOT/${phase}-load.vegeta.pid")" 2>/dev/null || true
      kill_server
      fail_phase "$phase" "PSS grew >4x ($baseline_pss → $pss)"
      return 1
    fi
    sleep "$SAMPLE_EVERY"
  done
  wait_vegeta "${phase}-load"
  local ok p99
  ok=$(vegeta_ok_ratio "${phase}-load")
  p99=$(vegeta_p99_ms "${phase}-load")
  {
    echo "## mixed"
    echo "- duration_s: $secs"
    echo "- vegeta_success: $ok p99_ms=$p99"
    echo "- pss_kb baseline=$baseline_pss final=$(pss_kb_sum)"
    echo "- spot_isolation_fails: $fails"
  } | tee -a "$SUMMARY"
  kill_server
  python3 -c "import sys; sys.exit(0 if float('$ok') >= 0.99 else 1)" \
    || { fail_phase "$phase" "success $ok < 0.99"; return 1; }
  pass_phase "$phase"
}

phase_saturation() {
  local secs="$SATURATION_SECS"
  local phase=saturation
  log "START $phase (${secs}s, workers=8, rate=4000)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  start_server 8 8 || { fail_phase "$phase" "server start"; return 1; }
  run_vegeta_bg "${phase}-load" /ping 4000 "${secs}s"
  local start elapsed
  start=$(date +%s)
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    sample_row "$phase" "$elapsed" sample
    sleep "$SAMPLE_EVERY"
  done
  wait_vegeta "${phase}-load"
  local ok p99
  ok=$(vegeta_ok_ratio "${phase}-load")
  p99=$(vegeta_p99_ms "${phase}-load")
  {
    echo "## saturation"
    echo "- duration_s: $secs rate=4000/s workers=8"
    echo "- vegeta_success: $ok p99_ms=$p99"
    echo "- note: success may drop under open-loop overload; check backpressure/no hang"
    echo "- final_metrics: see ${phase}-metrics-latest.json"
  } | tee -a "$SUMMARY"
  # Gate: server still responsive after saturation
  if ! curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping" >/dev/null; then
    kill_server
    fail_phase "$phase" "server unresponsive after saturation"
    return 1
  fi
  kill_server
  pass_phase "$phase"
}

phase_elastic() {
  local secs="$ELASTIC_SECS"
  local phase=elastic
  log "START $phase (${secs}s, workers 2→16)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  # Start small, allow scale-up via fork
  start_server 2 16 || { fail_phase "$phase" "server start"; return 1; }
  local start elapsed burst=0
  start=$(date +%s)
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    # Alternating burst / calm every 5 minutes
    if (( elapsed / 300 % 2 == 0 )); then
      run_vegeta_bg "${phase}-burst-${burst}" /ping 1500 60s
      wait_vegeta "${phase}-burst-${burst}"
      burst=$((burst + 1))
    else
      run_vegeta_bg "${phase}-calm-${burst}" /ping 100 60s
      wait_vegeta "${phase}-calm-${burst}"
      burst=$((burst + 1))
    fi
    sample_row "$phase" "$elapsed" sample
    if ! curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping" >/dev/null; then
      kill_server
      fail_phase "$phase" "lost readiness during elastic cycle t=${elapsed}s"
      return 1
    fi
  done
  {
    echo "## elastic"
    echo "- duration_s: $secs bursts=$burst"
    echo "- final_pss_kb: $(pss_kb_sum)"
  } | tee -a "$SUMMARY"
  kill_server
  sleep 2
  local orphans
  orphans=$(count_orphans)
  (( orphans == 0 )) || { fail_phase "$phase" "orphans after stop: $orphans"; return 1; }
  pass_phase "$phase"
}

SOCK_DIR="${REARM_SOCK_DIR:-/tmp/rearm-p17-socks}"

kill_one_worker_sock() {
  local sock pid
  shopt -s nullglob
  for sock in "$SOCK_DIR"/worker-*.sock; do
    pid=$(fuser "$sock" 2>/dev/null | tr -cs '0-9' ' ' | awk '{print $1}')
    if [[ -n "${pid:-}" ]]; then
      log "fault inject SIGKILL worker sock=$(basename "$sock") pid=$pid"
      kill -9 "$pid" 2>/dev/null || true
      return 0
    fi
  done
  log "fault inject: no worker-*.sock PID found"
  return 1
}

kill_donor_sock() {
  local sock pid
  shopt -s nullglob
  for sock in "$SOCK_DIR"/donor-*.sock; do
    pid=$(fuser "$sock" 2>/dev/null | tr -cs '0-9' ' ' | awk '{print $1}')
    if [[ -n "${pid:-}" ]]; then
      log "fault inject SIGKILL donor sock=$(basename "$sock") pid=$pid"
      kill -9 "$pid" 2>/dev/null || true
      return 0
    fi
  done
  log "fault inject: no donor-*.sock PID found"
  return 1
}

fault_recovered() {
  local need_donor="$1"
  curl -sf --max-time 3 "http://127.0.0.1:${PORT}/ping" >/dev/null || return 1
  [[ "$need_donor" != "1" ]] && return 0
  python3 - "$PORT" <<'PY'
import json, sys, urllib.request
port = sys.argv[1]
try:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/__rearm/metrics?format=json&reset_timing=0", timeout=3) as r:
        d = json.load(r)
except Exception:
    sys.exit(1)
donor = d.get("donor") or {}
started = (d.get("totals") or {}).get("started") or 0
ok = bool(donor.get("alive")) and int(started) >= 1
sys.exit(0 if ok else 1)
PY
}

wait_fault_recovery() {
  local secs="$1" need_donor="$2"
  local t=0
  while (( t < secs )); do
    if fault_recovered "$need_donor"; then
      return 0
    fi
    sleep 1
    t=$((t + 1))
  done
  return 1
}

phase_fault() {
  local secs="$FAULT_SECS"
  local phase=fault
  log "START $phase (${secs}s)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  start_server 4 8 || { fail_phase "$phase" "server start"; return 1; }
  SOCK_DIR="${REARM_SOCK_DIR:-/tmp/rearm-p17-socks}"
  run_vegeta_bg "${phase}-load" /ping 200 "${secs}s"
  local start elapsed
  local worker_injections=0 worker_recover_fail=0
  local donor_injections=0 donor_recover_fail=0
  start=$(date +%s)
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    # Every 3 minutes (skip multiples of 12m): SIGKILL one worker-*.sock only.
    if (( elapsed > 0 && elapsed % 180 < SAMPLE_EVERY && elapsed % 720 >= SAMPLE_EVERY )); then
      if kill_one_worker_sock; then
        worker_injections=$((worker_injections + 1))
        if wait_fault_recovery 15 0; then
          log "worker-kill recovery OK"
        else
          worker_recover_fail=$((worker_recover_fail + 1))
          log "worker-kill recovery FAIL"
        fi
      fi
    fi
    # Explicit donor-death: t=90s, then every 12 minutes.
    if (( elapsed > 60 && elapsed % 720 >= 90 && elapsed % 720 < 90 + SAMPLE_EVERY )); then
      if kill_donor_sock; then
        donor_injections=$((donor_injections + 1))
        if wait_fault_recovery 25 1; then
          log "donor-death recovery OK (new donor + workers)"
        else
          donor_recover_fail=$((donor_recover_fail + 1))
          log "donor-death recovery FAIL"
        fi
      fi
    fi
    sample_row "$phase" "$elapsed" sample
    sleep "$SAMPLE_EVERY"
  done
  wait_vegeta "${phase}-load"
  {
    echo "## fault"
    echo "- duration_s: $secs worker_injections=$worker_injections worker_recover_fail=$worker_recover_fail donor_injections=$donor_injections donor_recover_fail=$donor_recover_fail"
    echo "- vegeta_success: $(vegeta_ok_ratio ${phase}-load)"
  } | tee -a "$SUMMARY"
  kill_server
  (( worker_recover_fail == 0 && donor_recover_fail == 0 )) || {
    fail_phase "$phase" "worker_recover_fail=$worker_recover_fail donor_recover_fail=$donor_recover_fail"
    return 1
  }
  (( worker_injections >= 1 )) || { fail_phase "$phase" "no worker injections performed"; return 1; }
  (( donor_injections >= 1 )) || { fail_phase "$phase" "no donor-death injections performed"; return 1; }
  pass_phase "$phase"
}

phase_long() {
  local secs="$LONG_SECS"
  local phase=long
  log "START $phase (${secs}s, workers=8)"
  echo "elapsed,tag,fields" >"$OUT_ROOT/${phase}-samples.csv"
  start_server 8 8 || { fail_phase "$phase" "server start"; return 1; }
  local baseline_pss
  baseline_pss=$(pss_kb_sum)
  cat >"$OUT_ROOT/long.targets" <<EOF
GET http://127.0.0.1:${PORT}/ping
GET http://127.0.0.1:${PORT}/bench/json
GET http://127.0.0.1:${PORT}/bench/mixed
EOF
  "$VEGETA_BIN" attack -targets="$OUT_ROOT/long.targets" -rate=150/s \
    -duration="${secs}s" -connections=128 -http2=false -timeout=5s \
    >"$OUT_ROOT/${phase}-load.bin" &
  echo $! >"$OUT_ROOT/${phase}-load.vegeta.pid"

  local start elapsed
  start=$(date +%s)
  while true; do
    elapsed=$(( $(date +%s) - start ))
    (( elapsed >= secs )) && break
    sample_row "$phase" "$elapsed" sample
    local pss
    pss=$(pss_kb_sum)
    if (( baseline_pss > 0 && pss > baseline_pss * 5 )); then
      kill "$(cat "$OUT_ROOT/${phase}-load.vegeta.pid")" 2>/dev/null || true
      kill_server
      fail_phase "$phase" "PSS >5x ($baseline_pss → $pss) at t=${elapsed}s"
      return 1
    fi
    if ! curl -sf --max-time 5 "http://127.0.0.1:${PORT}/ping" >/dev/null; then
      kill "$(cat "$OUT_ROOT/${phase}-load.vegeta.pid")" 2>/dev/null || true
      kill_server
      fail_phase "$phase" "unresponsive at t=${elapsed}s"
      return 1
    fi
    sleep "$SAMPLE_EVERY"
  done
  wait_vegeta "${phase}-load"
  {
    echo "## long"
    echo "- duration_s: $secs"
    echo "- vegeta_success: $(vegeta_ok_ratio ${phase}-load) p99_ms=$(vegeta_p99_ms ${phase}-load)"
    echo "- pss_kb baseline=$baseline_pss final=$(pss_kb_sum)"
  } | tee -a "$SUMMARY"
  kill_server
  pass_phase "$phase"
}

# ---------- ensure binary ----------
ensure_bin() {
  if [[ ! -x "${REARM_BIN:-$NATIVE/bin/rearm-server}" ]]; then
    log "building rearm-server"
    (cd "$ROOT" && cargo build -p rearm-server --release)
    mkdir -p "$NATIVE/bin"
    cp "$ROOT/target/release/rearm-server" "$NATIVE/bin/rearm-server"
  fi
  command -v vegeta >/dev/null || { echo "vegeta required" >&2; exit 1; }
  command -v php >/dev/null || { echo "php required" >&2; exit 1; }
}

cleanup() { kill_server || true; }
trap cleanup EXIT

ensure_bin
log "OUT=$OUT_ROOT PHASE=$PHASE"

rc=0
run_one() {
  local p="$1"
  case "$p" in
    isolation) phase_isolation || rc=1 ;;
    mixed) phase_mixed || rc=1 ;;
    saturation) phase_saturation || rc=1 ;;
    elastic) phase_elastic || rc=1 ;;
    fault) phase_fault || rc=1 ;;
    long) phase_long || rc=1 ;;
    *) echo "unknown phase $p"; rc=1 ;;
  esac
}

if [[ "$PHASE" == "all" ]]; then
  for p in isolation mixed saturation elastic fault long; do
    run_one "$p" || true
    # Stop cascading if isolation fails hard
    if [[ "$p" == "isolation" && "$rc" -ne 0 ]]; then
      log "abort remaining phases after isolation failure"
      break
    fi
  done
else
  run_one "$PHASE"
fi

{
  echo ""
  echo "## Overall"
  echo "- finished: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "- exit: $rc"
} | tee -a "$SUMMARY"

# Mirror summary if Windows workspace mounted
if [[ -d "$ROOT/apps/bench/storage/bench-results" ]]; then
  cp "$SUMMARY" "$ROOT/apps/bench/storage/bench-results/p17-soak-latest-summary.md" || true
fi

exit "$rc"
