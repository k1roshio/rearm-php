#!/usr/bin/env bash
# Scoped cleanup for FI scripts — never global pkill -f rearm-server.
# Fail-closed: require .pid + .runid (+ optional .identity). Missing run-id → skip kill.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="${REARM_FI_STATE_DIR:-/tmp/rearm-fi-state}"
BIN_HINT="${ROOT}/target/debug/rearm-server"
KEEP_META="${REARM_FI_KEEP_META:-0}"
if [[ -d "${STATE_DIR}" ]]; then
  for f in "${STATE_DIR}"/*.pid; do
    [[ -f "${f}" ]] || continue
    base="${f%.pid}"
    pid="$(cat "${f}" 2>/dev/null || true)"
    run_id="$(cat "${base}.runid" 2>/dev/null || true)"
    identity="$(cat "${base}.identity" 2>/dev/null || true)"
    if [[ -z "${pid}" ]]; then
      echo "skip ${f}: empty pid" >&2
      continue
    fi
    if [[ -z "${run_id}" ]]; then
      echo "FAIL-CLOSED skip kill pid=${pid}: missing ${base}.runid" >&2
      if [[ "${KEEP_META}" != "1" ]]; then
        # Keep evidence of unsafe metadata rather than deleting quietly.
        echo "unsafe_pid_without_runid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
      fi
      continue
    fi
    if [[ -n "${identity}" ]]; then
      id_pid="${identity%% *}"
      id_run="${identity#* }"
      if [[ "${id_pid}" != "${pid}" || "${id_run}" != "${run_id}" ]]; then
        echo "FAIL-CLOSED skip kill: identity mismatch file=${identity} pid=${pid} run=${run_id}" >&2
        echo "identity_mismatch ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
    fi
    if [[ ! -e "/proc/${pid}" ]]; then
      rm -f "${f}" "${base}.runid" "${base}.identity"
      continue
    fi
    exe="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
    cmd="$(tr '\0' ' ' <"/proc/${pid}/cmdline" 2>/dev/null || true)"
    if ! tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null | grep -Fqx "REARM_FI_RUN_ID=${run_id}"; then
      echo "FAIL-CLOSED skip kill pid=${pid}: run-id not in environ" >&2
      echo "runid_environ_miss ${pid} ${run_id}" >>"${STATE_DIR}/kill-fi.errors"
      continue
    fi
    if [[ "${exe}" != "${BIN_HINT}" ]] && [[ "${cmd}" != *"${BIN_HINT}"* ]]; then
      echo "FAIL-CLOSED skip kill pid=${pid}: exe/cmdline mismatch" >&2
      echo "exe_mismatch ${pid}" >>"${STATE_DIR}/kill-fi.errors"
      continue
    fi
    kill -TERM "${pid}" 2>/dev/null || true
    for _ in $(seq 1 20); do
      [[ -e "/proc/${pid}" ]] || break
      sleep 0.1
    done
    if [[ -e "/proc/${pid}" ]]; then
      exe2="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
      if ! tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null | grep -Fqx "REARM_FI_RUN_ID=${run_id}"; then
        echo "FAIL-CLOSED skip SIGKILL pid=${pid}: run-id lost (possible reuse)" >&2
        echo "runid_lost_before_kill ${pid}" >>"${STATE_DIR}/kill-fi.errors"
      elif [[ "${exe2}" == "${BIN_HINT}" ]] || [[ "${exe2}" == *rearm-server ]]; then
        kill -KILL "${pid}" 2>/dev/null || true
      fi
    fi
    # Bounded wait after signal — /proc may linger briefly during exit/reap.
    # Distinguish: /proc gone = dead; successful non-empty env without marker =
    # identity reuse/cleared; empty env / read error / grep error / zombie = unresolved.
    dead=0
    unresolved_identity=0
    for _ in $(seq 1 50); do
      if [[ ! -e "/proc/${pid}" ]]; then
        dead=1
        break
      fi
      # Zombie still listed in /proc is not proof of reap for cleanup purposes.
      if [[ -r "/proc/${pid}/stat" ]]; then
        # comm may contain spaces/parens; state is first field after final ')'.
        stat_tail="$(sed 's/.*) //' "/proc/${pid}/stat" 2>/dev/null || true)"
        state="${stat_tail%% *}"
        if [[ "${state}" == "Z" ]]; then
          unresolved_identity=1
          sleep 0.1
          continue
        fi
      fi
      env_file="/proc/${pid}/environ"
      if [[ ! -r "${env_file}" ]]; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      env_dump=""
      if ! env_dump="$(tr '\0' '\n' <"${env_file}" 2>/dev/null)"; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      if [[ -z "${env_dump}" ]]; then
        # Empty environ while /proc exists ≠ proven death (zombie/empty env).
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      unresolved_identity=0
      grep_rc=0
      printf '%s\n' "${env_dump}" | grep -Fqx "REARM_FI_RUN_ID=${run_id}" || grep_rc=$?
      if [[ "${grep_rc}" -eq 0 ]]; then
        sleep 0.1
        continue
      elif [[ "${grep_rc}" -eq 1 ]]; then
        # Successful non-empty read without our marker — reuse/cleared for this run.
        dead=1
        break
      else
        unresolved_identity=1
        sleep 0.1
        continue
      fi
    done
    if [[ "${dead}" -ne 1 ]]; then
      if [[ "${unresolved_identity}" -eq 1 ]]; then
        echo "unresolved cleanup pid=${pid}: /proc live but identity not proven dead" >&2
        echo "identity_unresolved ${pid} ${run_id}" >>"${STATE_DIR}/kill-fi.errors"
      else
        echo "unresolved cleanup pid=${pid} still live after TERM/KILL wait" >&2
        echo "still_alive ${pid} ${run_id}" >>"${STATE_DIR}/kill-fi.errors"
      fi
      # Keep metadata as failure evidence — never delete on unresolved.
      continue
    fi
    rm -f "${f}" "${base}.runid" "${base}.identity"
  done
fi
if [[ -s "${STATE_DIR}/kill-fi.errors" ]]; then
  echo "kill-fi reported unresolved errors under ${STATE_DIR}/kill-fi.errors" >&2
  exit 1
fi
echo "cleaned scoped FI pids under ${STATE_DIR}"
