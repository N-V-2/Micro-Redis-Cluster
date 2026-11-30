#!/usr/bin/env bash
# Start a small cluster on this machine, in the background:
#   a coordinator (7000), three storage nodes (7001-7003), two routers (6379, 6380).
# Ports, host and vnodes come from env.sh and can be overridden there or from
# the environment. Logs and pid files go in run/.
# Stop it with ./scripts/stop-cluster.sh.
set -euo pipefail
source "$(dirname "$0")/env.sh"

for b in mrc-coordinator mrc-node mrc-router cluster-ctl; do need_bin "$b"; done
for port in $COORD_PORT $NODE_PORTS $ROUTER_PORTS; do
  if listening "$HOST" "$port"; then
    die "port $port is already in use. Is a cluster still running? Try ./scripts/stop-cluster.sh.$(port_hint "$port")"
  fi
done
mkdir -p "$RUN"

# If anything fails from here on, stop what did start. (Not earlier: a busy
# port may belong to a cluster that's already running, which we leave alone.)
started=0
trap '[ "$started" = 1 ] || "$ROOT/scripts/stop-cluster.sh" >/dev/null 2>&1' EXIT

node_args=()
for port in $NODE_PORTS; do
  start_bg "node-$port" "$BIN/mrc-node" --bind "$HOST" --port "$port"
  node_args+=(--node "$HOST:$port")
done
for port in $NODE_PORTS; do expect_up "node-$port" "$port"; done

start_bg coordinator "$BIN/mrc-coordinator" --bind "$HOST" --port "$COORD_PORT" \
  --vnodes "$VNODES" ${node_args[@]+"${node_args[@]}"}
expect_up coordinator "$COORD_PORT"
# The coordinator binds its port before bringing the nodes in, and only
# answers once they are in. If it can't (say a node already belongs to another
# cluster), it exits, and this connection is reset instead of answered.
if ! "$BIN/cluster-ctl" --coordinator "$COORD" status >/dev/null 2>&1; then
  log "the coordinator didn't come up. Last lines of $RUN/coordinator.log:"
  tail -n 20 "$RUN/coordinator.log" >&2 || true
  die "coordinator failed to start"
fi

for port in $ROUTER_PORTS; do
  start_bg "router-$port" "$BIN/mrc-router" --bind "$HOST" --port "$port" --coordinator "$COORD"
done
for port in $ROUTER_PORTS; do expect_up "router-$port" "$port"; done

started=1
log "cluster is up: coordinator $COORD, nodes $NODE_PORTS, routers $ROUTER_PORTS (logs in ${RUN#"$ROOT"/}/)"
"$BIN/cluster-ctl" --coordinator "$COORD" status || true
