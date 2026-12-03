# Shared settings for the experiment scripts. Source it, don't run it.
# Builds on scripts/env.sh, so the same overrides apply (MRC_COORD_PORT, ...).

source "$(dirname "${BASH_SOURCE[0]}")/../scripts/env.sh"
EXP="$ROOT/experiments"
RESULTS="$EXP/results"
# Per-request data is large, so it stays out of the repository.
RAW="$RUN/experiments"
mkdir -p "$RESULTS" "$RAW"

# Every experiment that starts a cluster stops it again, even on failure.
trap '"$ROOT/scripts/stop-cluster.sh" >/dev/null 2>&1 || true' EXIT

fresh_cluster() {
  "$ROOT/scripts/stop-cluster.sh" >/dev/null 2>&1 || true
  "$ROOT/scripts/start-cluster.sh" >/dev/null
}
