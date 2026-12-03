#!/usr/bin/env bash
# Balance and key movement of the ring, computed offline with ring-stats.
#   results/balance.csv   keys per node vs average, for 1/10/100/1000 vnodes
#   results/movement.csv  fraction of keys moved by an add or a remove,
#                         vs the ideal 1/N and vs hash mod N
set -euo pipefail
source "$(dirname "$0")/../scripts/env.sh"
need_bin ring-stats
mkdir -p "$ROOT/experiments/results"
"$BIN/ring-stats" balance >"$ROOT/experiments/results/balance.csv"
"$BIN/ring-stats" movement --vnodes 10,100,1000 >"$ROOT/experiments/results/movement.csv"
log "wrote experiments/results/balance.csv and movement.csv"
