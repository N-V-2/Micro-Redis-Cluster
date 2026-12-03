#!/usr/bin/env bash
# Run every experiment, then draw the plots. Takes a few minutes.
set -euo pipefail
dir="$(cd "$(dirname "$0")" && pwd)"
"$dir/ring.sh"
"$dir/migration-latency.sh"
"$dir/router-overhead.sh"
"$dir/plot.sh"
