#!/usr/bin/env bash
# Small-scale sanity: 2 clients × {1,2,4} threads × outstanding {1,4}
# Validates data path before paper-scale runs (§8.2 style).
set -uo pipefail
# Keep sweeping even if one point's SSH/bench dies (do not use set -e)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib.sh"

OUT="$FLOCK_RESULT/fig6_small.csv"
rm -f "$OUT"
echo "tag,clients,threads,outstanding,payload,mops,med_us,p99_us" >"$OUT"

echo "[small] building…"
cmake -S "$FLOCK_ROOT" -B "$FLOCK_BUILD" -DCMAKE_BUILD_TYPE=Release >/dev/null
cmake --build "$FLOCK_BUILD" -j"$(nproc)" --target flock_echo_server flock_paper_bench

echo "[small] sync bins to $FLOCK_SRV_HOST / $FLOCK_CLI_HOST"
sync_bins

CLIENTS=2
ITERS=10000

for th in 1 2 4; do
  for out in 1 4; do
    tag="small_c${CLIENTS}_t${th}_o${out}"
    echo "[small] $tag"
    start_server "$CLIENTS" 2
    # Give server a moment to listen
    sleep 1
    line=$(run_bench --clients "$CLIENTS" --threads "$th" --outstanding "$out" \
      --iters "$ITERS" --payload "$FLOCK_PAYLOAD" --tag "$tag" || true)
    # Keep only the CSV summary line (bench may still leak logs)
    line=$(printf '%s\n' "$line" | grep -E "^${tag}," | tail -1 || true)
    if [[ -z "$line" ]]; then
      line="$tag,$CLIENTS,$th,$out,$FLOCK_PAYLOAD,0,0,0"
    fi
    echo "$line" | tee -a "$OUT"
    kill_flock
    sleep 1
  done
done

echo "[small] done → $OUT"
column -t -s, "$OUT" 2>/dev/null || cat "$OUT"
