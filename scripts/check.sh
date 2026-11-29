#!/usr/bin/env bash
# Run mrc-check (built from the tools submodule) against the cluster.
#
#   ./scripts/check.sh [MODE] [extra mrc-check run flags...]
#
#   MODE        what runs                                          what it exercises
#   smoke       the reference micro-redis alone, traffic only      the checker itself
#   static      our cluster, both routers, traffic only            routing on a fixed ring
#   one-router  one router; add a node, then remove one            live add/remove
#   full        both routers; pause one while a node is added      stale routers catching up
#   demo        both routers, traffic only for 10 minutes, while   membership changes made
#               you run cluster-ctl by hand in another terminal    by hand
#
# static, one-router and full restart the cluster first, so every run starts
# from the same membership (MRC_REUSE_CLUSTER=1 skips that). demo uses the
# cluster that's running. Histories are saved in run/history/.
#
# Examples:
#   ./scripts/check.sh full --strict
#   ./scripts/check.sh full --duration 3m --repeat
#   ./target/release/mrc-check check run/history/full-<time>.jsonl
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$ROOT"

mode=full
if [ $# -gt 0 ] && [[ $1 != -* ]]; then
  mode=$1
  shift
fi
extra=("$@")
need_bin mrc-check

# Does the user's command line already set FLAG?
user_sets() {
  local a
  for a in ${extra[@]+"${extra[@]}"}; do
    [[ $a == "$1" || $a == "$1="* ]] && return 0
  done
  return 1
}

restart_cluster() {
  if [ "${MRC_REUSE_CLUSTER:-0}" = 1 ]; then
    log "reusing the running cluster (MRC_REUSE_CLUSTER=1)"
    return
  fi
  log "restarting the cluster so the run starts from the initial membership"
  "$ROOT/scripts/stop-cluster.sh"
  "$ROOT/scripts/start-cluster.sh"
}

# Paths inside the repo, relative to it (we run from the repo root), so the
# command we print can be copied as it is.
rel() {
  case $1 in
    "$ROOT"/*) echo "./${1#"$ROOT"/}" ;;
    *) echo "$1" ;;
  esac
}

routers=()
for p in $ROUTER_PORTS; do routers+=(--router "$HOST:$p"); done
nodes=()
for p in $NODE_PORTS; do nodes+=(--node "$HOST:$p"); done
first_router=${ROUTER_PORTS%% *}
last_router=${ROUTER_PORTS##* }
# mrc-check runs these with `sh -c`, from the repo root.
membership=(
  --start-node ./scripts/start-node.sh
  --stop-node ./scripts/stop-node.sh
  --ctl "$(printf '%q' "$(rel "$BIN/cluster-ctl")") --coordinator $COORD"
)

args=()
case $mode in
  smoke)
    need_bin micro-redis
    port=${MRC_SMOKE_PORT:-6399}
    listening "$HOST" "$port" && die "port $port is in use (set MRC_SMOKE_PORT)"
    start_bg smoke-micro-redis "$BIN/micro-redis" --bind "$HOST" --port "$port"
    trap 'stop_pidfile "$RUN/smoke-micro-redis.pid"' EXIT
    expect_up smoke-micro-redis "$port"
    args=(--router "$HOST:$port")
    user_sets --schedule || args+=(--schedule "")
    user_sets --duration || args+=(--duration 10s)
    ;;
  static)
    restart_cluster
    args=("${routers[@]}")
    user_sets --schedule || args+=(--schedule "")
    user_sets --duration || args+=(--duration 20s)
    ;;
  one-router)
    restart_cluster
    args=(--router "$HOST:$first_router" "${nodes[@]}" "${membership[@]}")
    ;;
  full)
    restart_cluster
    args=("${routers[@]}" "${nodes[@]}" "${membership[@]}"
      --router-pid "@$(rel "$RUN/router-$last_router.pid")")
    ;;
  demo)
    args=("${routers[@]}")
    user_sets --schedule || args+=(--schedule "")
    user_sets --duration || args+=(--duration 10m)
    log "demo mode: traffic only. In another terminal, add and remove nodes on cue:"
    log "  addr=\$(./scripts/start-node.sh); ./target/release/cluster-ctl --coordinator $COORD add-node \"\$addr\""
    log "  ./target/release/cluster-ctl --coordinator $COORD remove-node $HOST:${NODE_PORTS%% *}"
    ;;
  *)
    die "unknown mode '$mode'. Modes: smoke, static, one-router, full, demo"
    ;;
esac

mkdir -p "$RUN/history"
history=$(rel "$RUN/history/$mode-$(date +%Y%m%d-%H%M%S).jsonl")
user_sets --history || args+=(--history "$history")

log "$(rel "$BIN/mrc-check") run $(printf '%q ' "${args[@]}" ${extra[@]+"${extra[@]}"})"
set +e
"$BIN/mrc-check" run "${args[@]}" ${extra[@]+"${extra[@]}"}
status=$?
set -e
case $status in
  0) log "PASS ($mode)" ;;
  1) log "FAIL ($mode). History: $history" ;;
  *) log "setup error (exit $status): is the cluster up? (./scripts/start-cluster.sh)" ;;
esac
exit "$status"
