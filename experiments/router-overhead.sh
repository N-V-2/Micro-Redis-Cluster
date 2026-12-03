#!/usr/bin/env bash
# Throughput and latency of GET and SET with redis-benchmark, against:
#   micro-redis      the reference Micro-Redis, alone
#   node             one mrc-node, talked to directly (ownership check, no router)
#   router-1-node    a router in front of a one-node cluster
#   router-3-nodes   a router in front of the usual three-node cluster
# at 1 client (latency of one request) and 50 clients (throughput).
# Each case runs REPEAT times; results/router-overhead.csv keeps every run.
set -euo pipefail
source "$(dirname "$0")/common.sh"
command -v redis-benchmark >/dev/null || die "redis-benchmark not found (it comes with Redis)"
need_bin micro-redis

REQUESTS=${REQUESTS:-200000}
REPEAT=${REPEAT:-3}
port=${MRC_BENCH_PORT:-6399}
out="$RESULTS/router-overhead.csv"
echo "target,clients,run,test,rps,avg_ms,min_ms,p50_ms,p95_ms,p99_ms,max_ms" >"$out"

bench() { # TARGET PORT
  local c r
  for c in 1 50; do
    for r in $(seq 1 "$REPEAT"); do
      redis-benchmark -h "$HOST" -p "$2" -t set,get -n "$REQUESTS" -c "$c" \
        -r 100000 -d 64 --csv 2>/dev/null |
        tail -n +2 | tr -d '"' | sed "s/^/$1,$c,$r,/" >>"$out"
    done
  done
  log "$1 done"
}

listening "$HOST" "$port" && die "port $port is in use (set MRC_BENCH_PORT)"
start_bg bench-micro-redis "$BIN/micro-redis" --bind "$HOST" --port "$port"
expect_up bench-micro-redis "$port"
bench micro-redis "$port"
# Reap it here, so the shell doesn't report the kill.
{
  stop_pidfile "$RUN/bench-micro-redis.pid"
  wait 2>/dev/null
} 2>/dev/null || true

first_node=${NODE_PORTS%% *}
first_router=${ROUTER_PORTS%% *}
MRC_NODE_PORTS=$first_node MRC_ROUTER_PORTS=$first_router fresh_cluster
bench node "$first_node"
bench router-1-node "$first_router"

fresh_cluster
bench router-3-nodes "$first_router"
log "wrote ${out#"$ROOT"/}"
