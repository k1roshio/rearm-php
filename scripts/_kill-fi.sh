#!/usr/bin/env bash
# Scoped cleanup for FI scripts — never global pkill -f rearm-server.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${REARM_FI_STATE_DIR:-/tmp/rearm-fi-state}"
BIN_HINT="${ROOT}/target/debug/rearm-server"
if [[ -d "${STATE_DIR}" ]]; then
  for f in "${STATE_DIR}"/*.pid; do
    [[ -f "${f}" ]] || continue
    pid="$(cat "${f}" 2>/dev/null || true)"
    [[ -n "${pid}" ]] || { rm -f "${f}"; continue; }
    if [[ ! -e "/proc/${pid}" ]]; then
      rm -f "${f}"
      continue
    fi
    # Identity: exact exe path preferred; reject PID reuse without matching cmdline.
    exe="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
    cmd="$(tr '\0' ' ' <"/proc/${pid}/cmdline" 2>/dev/null || true)"
    if [[ "${exe}" == "${BIN_HINT}" ]] || [[ "${cmd}" == *"${BIN_HINT}"* ]]; then
      kill -TERM "${pid}" 2>/dev/null || true
      for _ in $(seq 1 20); do
        [[ -e "/proc/${pid}" ]] || break
        sleep 0.1
      done
      if [[ -e "/proc/${pid}" ]]; then
        # Re-validate identity before SIGKILL.
        exe2="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
        if [[ "${exe2}" == "${BIN_HINT}" ]] || [[ "${exe2}" == *rearm-server ]]; then
          kill -KILL "${pid}" 2>/dev/null || true
        fi
      fi
    fi
    rm -f "${f}"
  done
fi
echo "cleaned scoped FI pids under ${STATE_DIR}"
