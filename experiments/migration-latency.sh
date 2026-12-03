#!/usr/bin/env bash
# Latency of moving and non-moving keys while a node is added, for several
# data sizes. For each size: a fresh 3-node cluster, a fourth node started,
# migration-load through the router on the first router port.
#   results/migration-<keys>.csv          summary per window and key class
#   run/experiments/migration-<keys>.csv  every request (for the plots)
#
#   KEYS="10000 100000" ./experiments/migration-latency.sh
set -euo pipefail
source "$(dirname "$0")/common.sh"
need_bin migration-load

for keys in ${KEYS:-10000 100000 1000000}; do
  log "$keys keys"
  fresh_cluster
  addr=$("$ROOT/scripts/start-node.sh" 2>/dev/null)
  "$BIN/migration-load" --router "$HOST:${ROUTER_PORTS%% *}" --coordinator "$COORD" \
    --new-node "$addr" --keys "$keys" --out "$RAW/migration-$keys.csv" \
    >"$RESULTS/migration-$keys.csv"
  cat "$RESULTS/migration-$keys.csv" >&2
done
