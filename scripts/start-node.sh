#!/usr/bin/env bash
# Start a fresh, empty storage node in the background and print its HOST:PORT
# as the last line of stdout. This is the contract of mrc-check --start-node.
#
# mrc-check sets MRC_NODE_SEQ=1, 2, ...; the node gets the first free port at
# or above EXTRA_NODE_PORT_BASE + MRC_NODE_SEQ (7101, 7102, ... by default).
#
# By hand, to add a node yourself:
#   addr=$(./scripts/start-node.sh)
#   ./target/release/cluster-ctl --coordinator 127.0.0.1:7000 add-node "$addr"
set -euo pipefail
source "$(dirname "$0")/env.sh"
need_bin mrc-node

port=$((EXTRA_NODE_PORT_BASE + ${MRC_NODE_SEQ:-1}))
while listening "$HOST" "$port"; do port=$((port + 1)); done

start_bg "node-$port" "$BIN/mrc-node" --bind "$HOST" --port "$port"
expect_up "node-$port" "$port"
log "started node $HOST:$port (log: ${RUN#"$ROOT"/}/node-$port.log)"
echo "$HOST:$port"
