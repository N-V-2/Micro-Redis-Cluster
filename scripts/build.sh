#!/usr/bin/env bash
# Build everything in release mode, into target/release/:
#   - our binaries: mrc-coordinator, mrc-node, mrc-router, cluster-ctl
#   - from the course tools submodule: mrc-check and the reference micro-redis
# Extra arguments go to the first cargo build (e.g. ./scripts/build.sh --verbose).
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$ROOT"

if [ ! -f "$TOOLS/Cargo.toml" ]; then
  log "fetching the course tools (git submodule)"
  git submodule update --init --recursive
fi

log "building the cluster"
cargo build --release --workspace "$@"

log "building mrc-check and the reference micro-redis from tools/goms-2026-t1-tools"
cargo build --release --manifest-path "$TOOLS/Cargo.toml" --target-dir "$ROOT/target" \
  -p mrc-check -p micro-redis

log "done: binaries are in ${BIN#"$ROOT"/}/"
