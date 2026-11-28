#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC1091
source "$ROOT/repro/env.sh"
mkdir -p "$FLOCK_RESULT"

SSH_OPTS=(-o BatchMode=yes -o ConnectTimeout=10 -o ClearAllForwardings=yes)
ssh_srv() { ssh "${SSH_OPTS[@]}" "$FLOCK_SRV_HOST" "$@"; }
ssh_cli() { ssh "${SSH_OPTS[@]}" "$FLOCK_CLI_HOST" "$@"; }

sync_bins() {
  local bins=(flock_echo_server flock_paper_bench)
  # Stop running binaries first so scp is not "Text file busy"
  kill_flock
  ssh_srv "mkdir -p '$FLOCK_BUILD' '$FLOCK_ROOT/repro/results'"
  ssh_cli "mkdir -p '$FLOCK_BUILD' '$FLOCK_ROOT/repro/results'"
  for b in "${bins[@]}"; do
    # Copy to .new then atomic mv — works even if a stale binary is mapped
    scp -q -o ClearAllForwardings=yes "$FLOCK_BUILD/$b" "$FLOCK_SRV_HOST:$FLOCK_BUILD/${b}.new"
    ssh_srv "mv -f '$FLOCK_BUILD/${b}.new' '$FLOCK_BUILD/$b' && chmod +x '$FLOCK_BUILD/$b'"
    scp -q -o ClearAllForwardings=yes "$FLOCK_BUILD/$b" "$FLOCK_CLI_HOST:$FLOCK_BUILD/${b}.new"
    ssh_cli "mv -f '$FLOCK_BUILD/${b}.new' '$FLOCK_BUILD/$b' && chmod +x '$FLOCK_BUILD/$b'"
  done
}

kill_flock() {
  # Linux TASK_COMM_LEN=16 truncates "flock_paper_bench" → "flock_paper_ben".
  # pkill -x must use the truncated name or forked children survive and poison
  # the next run. Never pkill -f the binary path here: the local ssh command
  # line also contains that path and would kill the session itself.
  ssh_srv "pkill -9 -x flock_echo_server || true; \
           pkill -9 -x flock_paper_ben || true; \
           fuser -k '${FLOCK_PORT}/tcp' >/dev/null 2>&1 || true; sleep 0.3; \
           pkill -9 -x flock_echo_server || true; \
           pkill -9 -x flock_paper_ben || true" || true
  ssh_cli "pkill -9 -x flock_paper_ben || true; sleep 0.2; \
           pkill -9 -x flock_paper_ben || true" || true
  pkill -9 -x flock_echo_server 2>/dev/null || true
  pkill -9 -x flock_paper_ben 2>/dev/null || true
  sleep 0.5
}

# Start server in background on SRV.
# Usage: start_server <clients> [workers] [qps_per_conn]
# Extra env: FLOCK_RESP_CAP — cap echo response bytes (fig11: 64).
start_server() {
  local clients="$1"; shift
  local workers="${1:-2}"; shift || true
  local qps="${1:-$FLOCK_QPS_PER_CONN}"; shift || true
  local resp_extra=""
  if [[ -n "${FLOCK_RESP_CAP:-}" ]]; then
    resp_extra="--resp-cap ${FLOCK_RESP_CAP}"
  fi
  kill_flock
  # Free TCP port if a zombie listener remains
  ssh_srv "fuser -k '${FLOCK_PORT}/tcp' >/dev/null 2>&1 || true" || true
  sleep 0.3
  local ready="${FLOCK_READY_FILE:-$FLOCK_RESULT/server.ready}"
  export FLOCK_READY_FILE="$ready"
  ssh_srv "rm -f '$FLOCK_RESULT/server.log' '$ready'; nohup '$FLOCK_BUILD/flock_echo_server' \
    --dev '$FLOCK_SRV_DEV' --port '$FLOCK_PORT' \
    --clients '$clients' --qps '$qps' --workers '$workers' $resp_extra \
    --ready-file '$ready' \
    >'$FLOCK_RESULT/server.log' 2>&1 & echo \$!" >"$FLOCK_RESULT/server.pid"
  # Wait until listening (or fail fast)
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ssh_srv "grep -q 'listening' '$FLOCK_RESULT/server.log' 2>/dev/null"; then
      return 0
    fi
    if ssh_srv "grep -qE 'bind |abort|CHECK' '$FLOCK_RESULT/server.log' 2>/dev/null"; then
      echo "[start_server] failed to bind/listen:" >&2
      ssh_srv "cat '$FLOCK_RESULT/server.log'" >&2 || true
      return 1
    fi
    sleep 0.3
  done
  echo "[start_server] timeout waiting for listen" >&2
  ssh_srv "cat '$FLOCK_RESULT/server.log'" >&2 || true
  return 1
}

# Run paper_bench on CLI host; prints CSV line (stderr discarded for clean CSV)
run_bench() {
  # args forwarded to paper_bench; timeout prevents wedged runs from blocking the sweep
  local to="${FLOCK_BENCH_TIMEOUT:-180}"
  # Raise fd limit: 23 clients × 16 QPs needs many RDMA/CQ fds per child.
  # GNU timeout puts COMMAND in its own process group and signals the group on
  # expiry. Do NOT wrap with setsid: that was swallowing stdout via ssh so
  # successful runs looked like FAIL (empty capture). Trailing pkill cleans any
  # forked paper_bench children that leave the group.
  local ready="${FLOCK_READY_FILE:-$FLOCK_RESULT/server.ready}"
  # FLOCK_REQ_FLUSH: optional client-side selective-write barrier (see endpoint.cc).
  local flush_export=""
  if [[ "${FLOCK_REQ_FLUSH:-0}" == "1" ]]; then
    flush_export="export FLOCK_REQ_FLUSH=1;"
  else
    flush_export="unset FLOCK_REQ_FLUSH;"
  fi
  ssh_cli "ulimit -n 65536; \
    export FLOCK_READY_FILE='$ready'; \
    $flush_export \
    timeout -k 10 $to '$FLOCK_BUILD/flock_paper_bench' \
      --host '$FLOCK_SRV_IP' --dev '$FLOCK_CLI_DEV' --port '$FLOCK_PORT' \
      --qps '$FLOCK_QPS_PER_CONN' --max-aqp '$FLOCK_MAX_AQP' \
      $* 2>/dev/null; \
    ec=\$?; \
    pkill -9 -x flock_paper_ben >/dev/null 2>&1 || true; \
    pkill -9 -x flock_paper_bench >/dev/null 2>&1 || true; \
    exit \$ec"
}

append_csv() {
  local out="$1"; shift
  if [[ ! -f "$out" ]]; then
    echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$out"
  fi
  echo "$*" >>"$out"
}
