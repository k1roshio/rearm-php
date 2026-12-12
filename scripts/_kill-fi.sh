#!/usr/bin/env bash
# Scoped cleanup for FI scripts — never global pkill -f rearm-server.
# Identity: PID file + run-id file + exe/cmdline match (rejects PID reuse).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${REARM_FI_STATE_DIR:-/tmp/rearm-fi-state}"
BIN_HINT="${ROOT}/target/debug/rearm-server"
if [[ -d "${STATE_DIR}" ]]; then
  for f in "${STATE_DIR}"/*.pid; do
    [[ -f "${f}" ]] || continue
    base="${f%.pid}"
    pid="$(cat "${f}" 2>/dev/null || true)"
    run_id="$(cat "${base}.runid" 2>/dev/null || true)"
    [[ -n "${pid}" ]] || { rm -f "${f}" "${base}.runid" "${base}.identity"; continue; }
    if [[ ! -e "/proc/${pid}" ]]; then
      rm -f "${f}" "${base}.runid" "${base}.identity"
      continue
    fi
    exe="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
    cmd="$(tr '\0' ' ' <"/proc/${pid}/cmdline" 2>/dev/null || true)"
    env_ok=1
    if [[ -n "${run_id}" ]]; then
      if ! tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null | grep -qx "REARM_FI_RUN_ID=${run_id}"; then
        env_ok=0
      fi
    fi
    if { [[ "${exe}" == "${BIN_HINT}" ]] || [[ "${cmd}" == *"${BIN_HINT}"* ]]; } && [[ "${env_ok}" -eq 1 ]]; then
      kill -TERM "${pid}" 2>/dev/null || true
      for _ in $(seq 1 20); do
        [[ -e "/proc/${pid}" ]] || break
        sleep 0.1
      done
      if [[ -e "/proc/${pid}" ]]; then
        # Re-validate identity before SIGKILL (PID reuse window).
        exe2="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
        env_ok2=1
        if [[ -n "${run_id}" ]]; then
          if ! tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null | grep -qx "REARM_FI_RUN_ID=${run_id}"; then
            env_ok2=0
          fi
        fi
        if { [[ "${exe2}" == "${BIN_HINT}" ]] || [[ "${exe2}" == *rearm-server ]]; } && [[ "${env_ok2}" -eq 1 ]]; then
          kill -KILL "${pid}" 2>/dev/null || true
        fi
      fi
    fi
    rm -f "${f}" "${base}.runid" "${base}.identity"
  done
fi
echo "cleaned scoped FI pids under ${STATE_DIR}"
