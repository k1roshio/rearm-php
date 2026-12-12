#!/usr/bin/env bash
# Scoped cleanup for FI scripts — never global pkill -f rearm-server.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${REARM_FI_STATE_DIR:-/tmp/rearm-fi-state}"
if [[ -d "${STATE_DIR}" ]]; then
  for f in "${STATE_DIR}"/*.pid; do
    [[ -f "${f}" ]] || continue
    pid="$(cat "${f}" 2>/dev/null || true)"
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      # Confirm still our binary path when possible.
      cmd="$(tr '\0' ' ' <"/proc/${pid}/cmdline" 2>/dev/null || true)"
      if [[ "${cmd}" == *rearm-server* ]] || [[ "${cmd}" == *"${ROOT}"* ]]; then
        kill -TERM "${pid}" 2>/dev/null || true
        sleep 0.5
        kill -KILL "${pid}" 2>/dev/null || true
      fi
    fi
    rm -f "${f}"
  done
fi
echo "cleaned scoped FI pids under ${STATE_DIR}"
