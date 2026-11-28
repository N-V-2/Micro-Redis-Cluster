#!/usr/bin/env bash
# Stop everything the scripts started: every process with a pid file in run/
# (routers first, then the coordinator, then storage nodes).
set -euo pipefail
source "$(dirname "$0")/env.sh"
shopt -s nullglob

stopped=0
for f in "$RUN"/router-*.pid "$RUN"/coordinator.pid "$RUN"/node-*.pid "$RUN"/*.pid; do
  [ -f "$f" ] || continue # already handled by an earlier pattern
  log "stopping $(basename "$f" .pid) (pid $(cat "$f" 2>/dev/null || echo '?'))"
  stop_pidfile "$f"
  stopped=$((stopped + 1))
done
[ "$stopped" -gt 0 ] || log "nothing was running"
