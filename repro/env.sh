#!/usr/bin/env bash
# Two-node IB cluster. Override hosts/devices as needed.
export FLOCK_ROOT="${FLOCK_ROOT:-/home/dongshuqi/Flock}"
export FLOCK_BUILD="${FLOCK_BUILD:-$FLOCK_ROOT/build}"
export FLOCK_RESULT="${FLOCK_RESULT:-$FLOCK_ROOT/repro/results}"

export FLOCK_SRV_HOST="${FLOCK_SRV_HOST:-bfhost_16}"
export FLOCK_CLI_HOST="${FLOCK_CLI_HOST:-bfhost_72}"
export FLOCK_SRV_IP="${FLOCK_SRV_IP:-10.208.130.16}"
export FLOCK_SRV_DEV="${FLOCK_SRV_DEV:-mlx5_2}"
export FLOCK_CLI_DEV="${FLOCK_CLI_DEV:-mlx5_0}"
export FLOCK_PORT="${FLOCK_PORT:-23333}"

export FLOCK_MAX_AQP="${FLOCK_MAX_AQP:-256}"
export FLOCK_PAYLOAD="${FLOCK_PAYLOAD:-64}"
if [[ -n "${FLOCK_QPS_PER_CONN_FORCE:-}" ]]; then
  export FLOCK_QPS_PER_CONN="$FLOCK_QPS_PER_CONN_FORCE"
else
  export FLOCK_QPS_PER_CONN=16
fi
