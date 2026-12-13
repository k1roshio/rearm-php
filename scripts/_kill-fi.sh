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
    # Identity: "pid run_id" or "pid run_id starttime".
    expect_starttime=""
    if [[ -n "${identity}" ]]; then
      id_pid="${identity%% *}"
      id_rest="${identity#* }"
      id_run="${id_rest%% *}"
      id_st="${id_rest#"${id_run}"}"
      id_st="${id_st## }"
      if [[ "${id_pid}" != "${pid}" || "${id_run}" != "${run_id}" ]]; then
        echo "FAIL-CLOSED skip kill: identity mismatch file=${identity} pid=${pid} run=${run_id}" >&2
        echo "identity_mismatch ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      expect_starttime="${id_st}"
    fi
    if [[ ! -e "/proc/${pid}" ]]; then
      rm -f "${f}" "${base}.runid" "${base}.identity"
      continue
    fi
    # Pre-signal identity: require readable numeric starttime when stored.
    if [[ -n "${expect_starttime}" ]]; then
      if [[ ! "${expect_starttime}" =~ ^[0-9]+$ ]]; then
        echo "FAIL-CLOSED skip kill pid=${pid}: malformed identity starttime=${expect_starttime}" >&2
        echo "starttime_malformed ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      if [[ ! -r "/proc/${pid}/stat" ]]; then
        echo "FAIL-CLOSED skip kill pid=${pid}: /proc/stat unreadable before signal" >&2
        echo "stat_unreadable_pre ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      if ! pre_tail="$(sed 's/.*) //' "/proc/${pid}/stat" 2>/dev/null)"; then
        echo "FAIL-CLOSED skip kill pid=${pid}: failed to parse /proc/stat before signal" >&2
        echo "stat_parse_pre ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      # shellcheck disable=SC2206
      pre_fields=(${pre_tail})
      pre_st="${pre_fields[19]:-}"
      if [[ -z "${pre_st}" || ! "${pre_st}" =~ ^[0-9]+$ ]]; then
        echo "FAIL-CLOSED skip kill pid=${pid}: missing numeric starttime before signal" >&2
        echo "starttime_missing_pre ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      if [[ "${pre_st}" != "${expect_starttime}" ]]; then
        echo "FAIL-CLOSED skip kill pid=${pid}: starttime reuse before signal (have=${pre_st} expect=${expect_starttime})" >&2
        echo "starttime_reuse_pre ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        # PID already reused — treat as cleared for this run; drop metadata.
        rm -f "${f}" "${base}.runid" "${base}.identity"
        continue
      fi
    fi
    exe="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
    cmd="$(tr '\0' ' ' <"/proc/${pid}/cmdline" 2>/dev/null || true)"
    env_pre=""
    if ! env_pre="$(tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null)"; then
      echo "FAIL-CLOSED skip kill pid=${pid}: environ unreadable before signal" >&2
      echo "environ_unreadable_pre ${pid}" >>"${STATE_DIR}/kill-fi.errors"
      continue
    fi
    grep_pre=0
    grep -Fqx "REARM_FI_RUN_ID=${run_id}" <<<"${env_pre}" || grep_pre=$?
    if [[ "${grep_pre}" -ne 0 ]]; then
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
      # Re-check starttime before KILL — same fail-closed rules as pre-TERM.
      if [[ -n "${expect_starttime}" ]]; then
        if [[ ! -r "/proc/${pid}/stat" ]]; then
          echo "FAIL-CLOSED skip SIGKILL pid=${pid}: /proc/stat unreadable after TERM" >&2
          echo "stat_unreadable_mid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
          # Keep metadata — unresolved, do not signal.
          continue
        fi
        if ! mid_tail="$(sed 's/.*) //' "/proc/${pid}/stat" 2>/dev/null)"; then
          echo "FAIL-CLOSED skip SIGKILL pid=${pid}: failed to parse /proc/stat after TERM" >&2
          echo "stat_parse_mid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
          continue
        fi
        # shellcheck disable=SC2206
        mid_fields=(${mid_tail})
        mid_st="${mid_fields[19]:-}"
        if [[ -z "${mid_st}" || ! "${mid_st}" =~ ^[0-9]+$ ]]; then
          echo "FAIL-CLOSED skip SIGKILL pid=${pid}: missing numeric starttime after TERM" >&2
          echo "starttime_missing_mid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
          continue
        fi
        if [[ "${mid_st}" != "${expect_starttime}" ]]; then
          echo "FAIL-CLOSED skip SIGKILL pid=${pid}: starttime changed after TERM (reuse)" >&2
          echo "starttime_reuse_mid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
          rm -f "${f}" "${base}.runid" "${base}.identity"
          continue
        fi
      fi
      exe2="$(readlink -f "/proc/${pid}/exe" 2>/dev/null || true)"
      env2=""
      if ! env2="$(tr '\0' '\n' <"/proc/${pid}/environ" 2>/dev/null)"; then
        echo "FAIL-CLOSED skip SIGKILL pid=${pid}: environ unreadable after TERM" >&2
        echo "environ_unreadable_mid ${pid}" >>"${STATE_DIR}/kill-fi.errors"
        continue
      fi
      grep_rc=0
      grep -Fqx "REARM_FI_RUN_ID=${run_id}" <<<"${env2}" || grep_rc=$?
      if [[ "${grep_rc}" -ne 0 ]]; then
        echo "FAIL-CLOSED skip SIGKILL pid=${pid}: run-id lost (possible reuse)" >&2
        echo "runid_lost_before_kill ${pid}" >>"${STATE_DIR}/kill-fi.errors"
      elif [[ "${exe2}" == "${BIN_HINT}" ]] || [[ "${exe2}" == *rearm-server ]]; then
        kill -KILL "${pid}" 2>/dev/null || true
      fi
    fi
    # Bounded wait after signal. Cleared only when:
    #   - /proc gone, or
    #   - stored starttime present and current starttime differs (PID reuse).
    # Marker absence alone with same starttime = unresolved (exec ≠ reap).
    dead=0
    unresolved_identity=0
    for _ in $(seq 1 50); do
      if [[ ! -e "/proc/${pid}" ]]; then
        dead=1
        break
      fi
      if [[ ! -r "/proc/${pid}/stat" ]]; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      # Parse state + starttime after final ')' (field 1 and 20 of tail).
      if ! stat_tail="$(sed 's/.*) //' "/proc/${pid}/stat" 2>/dev/null)"; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      if [[ -z "${stat_tail}" ]]; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      # shellcheck disable=SC2206
      stat_fields=(${stat_tail})
      state="${stat_fields[0]:-}"
      cur_st="${stat_fields[19]:-}"
      if [[ -z "${state}" || -z "${cur_st}" ]]; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      if [[ "${state}" == "Z" ]]; then
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      if [[ -n "${expect_starttime}" ]]; then
        if [[ "${cur_st}" != "${expect_starttime}" ]]; then
          # Confirmed PID reuse — cleared for this run's identity.
          dead=1
          break
        fi
        # Same starttime: still our process (or unresolved). Marker only informs.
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
        unresolved_identity=1
        sleep 0.1
        continue
      fi
      # here-string avoids pipefail/SIGPIPE with grep -q on large environ.
      grep_rc=0
      grep -Fqx "REARM_FI_RUN_ID=${run_id}" <<<"${env_dump}" || grep_rc=$?
      if [[ "${grep_rc}" -eq 0 ]]; then
        unresolved_identity=0
        sleep 0.1
        continue
      elif [[ "${grep_rc}" -eq 1 ]]; then
        if [[ -n "${expect_starttime}" && "${cur_st}" == "${expect_starttime}" ]]; then
          # Same identity, marker gone (e.g. exec) — not proven dead.
          unresolved_identity=1
          sleep 0.1
          continue
        fi
        # No stored starttime: marker loss alone is weak; treat as unresolved.
        unresolved_identity=1
        sleep 0.1
        continue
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
