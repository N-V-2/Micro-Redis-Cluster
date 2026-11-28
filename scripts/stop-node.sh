#!/usr/bin/env bash
# Shut down one storage node that start-cluster.sh or start-node.sh started.
# Only do this after `cluster-ctl remove-node` has returned for it.
#
# mrc-check --stop-node runs it with MRC_NODE_ADDR=HOST:PORT after a
# successful remove-node. By hand: ./scripts/stop-node.sh 127.0.0.1:7002
set -euo pipefail
source "$(dirname "$0")/env.sh"

addr=${1:-${MRC_NODE_ADDR:-}}
[ -n "$addr" ] || die "usage: $0 HOST:PORT (or set MRC_NODE_ADDR)"
port=${addr##*:}
file="$RUN/node-$port.pid"
[ -f "$file" ] || die "no pid file for node $addr ($file)"
stop_pidfile "$file"
log "stopped node $addr"
