#!/usr/bin/env bash
# Draw the plots in experiments/plots/ from experiments/results/ (and, for the
# latency timeline, run/experiments/). Installs matplotlib into
# experiments/.venv on first use.
set -euo pipefail
dir="$(cd "$(dirname "$0")" && pwd)"
venv="$dir/.venv"
if ! "$venv/bin/python" -c "import matplotlib" 2>/dev/null; then
  # Use the first Python that can make a venv with pip (a freshly released
  # one sometimes can't yet). PYTHON picks one explicitly.
  for py in ${PYTHON:-python3 python3.14 python3.13 python3.12}; do
    command -v "$py" >/dev/null || continue
    rm -rf "$venv"
    "$py" -m venv "$venv" >/dev/null 2>&1 && break
  done
  [ -x "$venv/bin/pip" ] || { echo "plot.sh: no Python here can create a venv" >&2; exit 1; }
  "$venv/bin/pip" install --quiet -r "$dir/requirements.txt"
fi
"$venv/bin/python" "$dir/plot.py" "$@"
