#!/usr/bin/env bash
# Paper-scale microbench reproduction (§8.2–§8.4) on 2 IB nodes.
# Matches Flock SOSP'21 experiment matrices for Figs 6–12.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib.sh"

MODE="${1:-all}"  # all | fig6 | fig9 | fig10 | fig11 | fig12
export FLOCK_BENCH_TIMEOUT="${FLOCK_BENCH_TIMEOUT:-180}"
# Echo microbench: inline handlers (0). A large worker pool adds queue
# latency that tanks 64B RPC thrpt; dispatchers already use multiple cores.
SERVER_WORKERS="${FLOCK_SERVER_WORKERS:-0}"

# Paper §5.1/§8.3.1: when 23×T ≤ MAX_AQP, one QP per thread (no sharing).
# Above that, each client gets ≈ MAX_AQP/clients QPs.
paper_qps() {
  local th="$1" clients="${2:-23}" max_aqp="${FLOCK_MAX_AQP:-256}"
  local total=$((clients * th))
  if [[ "$total" -le "$max_aqp" ]]; then
    echo "$th"
  else
    local q=$((max_aqp / clients))
    [[ "$q" -lt 1 ]] && q=1
    # Paper share ≈ MAX_AQP/clients (11 at 23-way). t48 must work at this
    # QP count — do not bump to 16 as a workaround.
    echo "$q"
  fi
}

echo "[full] build + sync"
cmake -S "$FLOCK_ROOT" -B "$FLOCK_BUILD" -DCMAKE_BUILD_TYPE=Release >/dev/null
cmake --build "$FLOCK_BUILD" -j"$(nproc)" --target flock_echo_server flock_paper_bench
sync_bins

# Extract --qps N from extra args so server/client QP counts match.
extract_qps() {
  local q="$FLOCK_QPS_PER_CONN"
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--qps" && $# -ge 2 ]]; then q="$2"; shift 2; continue; fi
    shift
  done
  echo "$q"
}

run_one() {
  local clients="$1" threads="$2" out="$3" iters="$4" tag="$5"
  shift 5
  local extra=("$@")
  local qps
  qps=$(extract_qps "${extra[@]}")
  # Three chances: attempts 1–2 pure §7 selective; if both time out / FAIL,
  # attempt 3 enables FLOCK_REQ_FLUSH (signaled barrier) as a hang fallback.
  local attempt line=""
  local fail="FAIL,$tag,$clients,$threads,$out,$FLOCK_PAYLOAD,0,0,0"
  for attempt in 1 2 3; do
    if [[ "$attempt" -le 2 ]]; then
      export FLOCK_REQ_FLUSH=0
    else
      export FLOCK_REQ_FLUSH=1
      echo "  [retry $attempt/3] $tag with FLOCK_REQ_FLUSH=1" >&2
    fi
    start_server "$clients" "$SERVER_WORKERS" "$qps" || {
      line="$fail"
      kill_flock
      sleep 1
      continue
    }
    sleep 1
    line=$(run_bench --clients "$clients" --threads "$threads" --outstanding "$out" \
      --iters "$iters" --payload "$FLOCK_PAYLOAD" --tag "$tag" "${extra[@]}" || true)
    line=$(printf '%s\n' "$line" | grep -E "^${tag}," | tail -1 || true)
    kill_flock
    sleep 1
    if [[ -n "$line" ]]; then
      unset FLOCK_REQ_FLUSH
      echo "$line"
      return 0
    fi
    echo "  [retry $attempt/3] $tag timed out / no CSV" >&2
    line="$fail"
  done
  unset FLOCK_REQ_FLUSH
  # Keep full CSV schema so plot_paper never sees None columns.
  echo "$line"
}

# ---- Fig 6/7/8: 23 clients × threads{1..48} × outstanding{1,4,8} ----
fig6() {
  local csv="$FLOCK_RESULT/fig6_thrpt.csv"
  echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$csv"
  local CLIENTS="${FLOCK_FIG6_CLIENTS:-23}"
  local ITERS="${FLOCK_FIG6_ITERS:-20000}"
  local threads=(${FLOCK_FIG6_THREADS:-1 2 4 8 16 32 48})
  local outs=(${FLOCK_FIG6_OUTS:-1 4 8})
  echo "[fig6] clients=$CLIENTS threads=${threads[*]} outs=${outs[*]} timeout=${FLOCK_BENCH_TIMEOUT}s workers=$SERVER_WORKERS"
  for th in "${threads[@]}"; do
    local it="$ITERS"
    local old_to="${FLOCK_BENCH_TIMEOUT}"
    local qps
    qps=$(paper_qps "$th" "$CLIENTS")
    if [[ "$th" -ge 32 ]]; then
      it=8000
      export FLOCK_BENCH_TIMEOUT=300
    elif [[ "$th" -ge 16 ]]; then
      it=12000
      export FLOCK_BENCH_TIMEOUT=240
    fi
    for out in "${outs[@]}"; do
      tag="fig6_c${CLIENTS}_t${th}_o${out}"
      echo ">>> $tag (qps=$qps iters=$it to=${FLOCK_BENCH_TIMEOUT}s)"
      line=$(run_one "$CLIENTS" "$th" "$out" "$it" "$tag" --qps "$qps")
      echo "$line" | tee -a "$csv"
    done
    export FLOCK_BENCH_TIMEOUT="$old_to"
  done
}

# ---- Fig 9: Flock vs no-sharing vs FaRM-like (8 outstanding) ----
# Paper §8.3.1: noshare = 1 thread/QP; FaRM = 2/4 threads/QP + spinlock;
# both baselines also use 2× RDMA Write RPC without coalescing.
fig9() {
  local csv="$FLOCK_RESULT/fig9_share.csv"
  echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$csv"
  local CLIENTS=23 ITERS=12000 OUT=8
  local threads=(${FLOCK_FIG9_THREADS:-1 2 4 8 16 32 48})
  for th in "${threads[@]}"; do
    for mode in flock noshare farm2 farm4; do
      extra=()
      tag="fig9_${mode}_t${th}"
      case "$mode" in
        flock)
          extra+=(--qps "$(paper_qps "$th" "$CLIENTS")")
          ;;
        noshare)
          extra+=(--qps "$th" --no-coalesce --no-sched)
          ;;
        farm2)
          local q=$(( (th + 1) / 2 )); [[ $q -lt 1 ]] && q=1
          extra+=(--qps "$q" --no-coalesce --no-sched --farm-lock)
          ;;
        farm4)
          local q=$(( (th + 3) / 4 )); [[ $q -lt 1 ]] && q=1
          extra+=(--qps "$q" --no-coalesce --no-sched --farm-lock)
          ;;
      esac
      echo ">>> $tag ${extra[*]}"
      line=$(run_one "$CLIENTS" "$th" "$OUT" "$ITERS" "$tag" "${extra[@]}")
      echo "$line" | tee -a "$csv"
    done
  done
}

# ---- Fig 10: coalescing on/off, 23 clients × 32 threads ----
fig10() {
  local csv="$FLOCK_RESULT/fig10_coal.csv"
  echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$csv"
  local CLIENTS=23 TH="${FLOCK_FIG10_THREADS:-32}" ITERS=12000
  local qps; qps=$(paper_qps "$TH" "$CLIENTS")
  for out in 1 4 8; do
    for mode in with without; do
      extra=(--qps "$qps"); tag="fig10_${mode}_o${out}"
      [[ "$mode" == without ]] && extra+=(--no-coalesce)
      echo ">>> $tag"
      line=$(run_one "$CLIENTS" "$TH" "$out" "$ITERS" "$tag" "${extra[@]}")
      echo "$line" | tee -a "$csv"
    done
  done
}

# ---- Fig 11: sender sched, 10% large, 23×32 thr, out=8 ----
# Paper §8.3.2: 10% threads send large reqs; responses are 64B (not full echo).
fig11() {
  local csv="$FLOCK_RESULT/fig11_sched.csv"
  echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$csv"
  local CLIENTS=23 TH="${FLOCK_FIG11_THREADS:-32}" OUT=8
  local ITERS="${FLOCK_FIG11_ITERS:-4000}"
  local old_to="${FLOCK_BENCH_TIMEOUT}"
  local old_resp="${FLOCK_RESP_CAP:-}"
  export FLOCK_BENCH_TIMEOUT="${FLOCK_FIG11_TIMEOUT:-240}"
  export FLOCK_RESP_CAP=64
  local qps; qps=$(paper_qps "$TH" "$CLIENTS")
  echo "[fig11] clients=$CLIENTS thr=$TH qps=$qps iters=$ITERS timeout=${FLOCK_BENCH_TIMEOUT}s resp_cap=64"
  for large in 512 768 1024; do
    for mode in with without; do
      extra=(--qps "$qps" --large-pct 10 --large-size "$large")
      tag="fig11_${mode}_L${large}"
      [[ "$mode" == without ]] && extra+=(--no-sched)
      echo ">>> $tag"
      line=$(run_one "$CLIENTS" "$TH" "$OUT" "$ITERS" "$tag" "${extra[@]}")
      echo "$line" | tee -a "$csv"
    done
  done
  export FLOCK_BENCH_TIMEOUT="$old_to"
  if [[ -n "$old_resp" ]]; then export FLOCK_RESP_CAP="$old_resp"
  else unset FLOCK_RESP_CAP; fi
}

# ---- Fig 12: scale clients {23..368}; 1t1q / 2t1q / 2t2q ----
# Paper uses many physical clients; we fan-in N processes on one CLI host.
# Large N needs longer timeouts and fewer iters (connect + RPC still valid).
fig12() {
  local csv="$FLOCK_RESULT/fig12_scale.csv"
  echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$csv"
  local OUT=8
  local old_to="${FLOCK_BENCH_TIMEOUT}"
  for c in 23 46 92 184 368; do
    local it=10000
    local to="${FLOCK_FIG12_TIMEOUT:-240}"
    if [[ "$c" -ge 368 ]]; then
      it=3000; to="${FLOCK_FIG12_TIMEOUT:-600}"
    elif [[ "$c" -ge 184 ]]; then
      it=4000; to="${FLOCK_FIG12_TIMEOUT:-480}"
    elif [[ "$c" -ge 92 ]]; then
      it=6000; to="${FLOCK_FIG12_TIMEOUT:-360}"
    elif [[ "$c" -ge 46 ]]; then
      it=8000; to="${FLOCK_FIG12_TIMEOUT:-300}"
    fi
    export FLOCK_BENCH_TIMEOUT="$to"
    echo "[fig12] clients=$c iters=$it timeout=${to}s"
    # --rpc-barrier: align RPC start after all connects (fig12 only).
    tag="fig12_1t1q_c${c}"
    echo ">>> $tag"
    line=$(run_one "$c" 1 "$OUT" "$it" "$tag" --qps 1 --rpc-barrier)
    echo "$line" | tee -a "$csv"
    tag="fig12_2t1q_c${c}"
    echo ">>> $tag"
    line=$(run_one "$c" 2 "$OUT" "$it" "$tag" --qps 1 --rpc-barrier)
    echo "$line" | tee -a "$csv"
    tag="fig12_2t2q_c${c}"
    echo ">>> $tag"
    line=$(run_one "$c" 2 "$OUT" "$it" "$tag" --qps 2 --no-coalesce --rpc-barrier)
    echo "$line" | tee -a "$csv"
  done
  export FLOCK_BENCH_TIMEOUT="$old_to"
}

case "$MODE" in
  fig6) fig6 ;;
  fig9) fig9 ;;
  fig10) fig10 ;;
  fig11) fig11 ;;
  fig12) fig12 ;;
  all) fig6; fig9; fig10; fig11; fig12 ;;
  *) echo "usage: $0 [all|fig6|fig9|fig10|fig11|fig12]"; exit 1 ;;
esac

echo "[full] results in $FLOCK_RESULT"
ls -la "$FLOCK_RESULT"/*.csv 2>/dev/null || true
