# Shared settings and helpers for the scripts in this folder.
# Source it, don't run it. Override any setting from the environment, e.g.
#   MRC_VNODES=10 ./scripts/start-cluster.sh
#   MRC_COORD_PORT=7070 ./scripts/check.sh full
#
# Written for bash 3.2 too (the one macOS ships), so: no associative arrays,
# no mapfile, and empty arrays are expanded as ${a[@]+"${a[@]}"}.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS="$ROOT/tools/goms-2026-t1-tools"
BIN="${MRC_BIN:-$ROOT/target/release}"
RUN="${MRC_RUN:-$ROOT/run}"

HOST="${MRC_HOST:-127.0.0.1}"
COORD_PORT="${MRC_COORD_PORT:-7000}"
NODE_PORTS="${MRC_NODE_PORTS:-7001 7002 7003}"
ROUTER_PORTS="${MRC_ROUTER_PORTS:-6379 6380}"
# Nodes added later (by start-node.sh) get ports from here up: 7101, 7102, ...
EXTRA_NODE_PORT_BASE="${MRC_EXTRA_NODE_PORT_BASE:-7100}"
VNODES="${MRC_VNODES:-100}"
COORD="$HOST:$COORD_PORT"

log() { echo "[$(basename "$0")] $*" >&2; }
die() {
  log "error: $*"
  exit 1
}

# Succeeds if something accepts connections on HOST PORT.
listening() { (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; }

need_bin() {
  [ -x "$BIN/$1" ] || die "$BIN/$1 not found. Run ./scripts/build.sh first."
}

# Extra advice when a port is taken.
port_hint() {
  case "$(uname -s)-$1" in
    Darwin-7000 | Darwin-5000)
      echo " On macOS, port $1 is often AirPlay Receiver: turn it off in System Settings > General > AirDrop & Handoff, or pick another port (MRC_COORD_PORT=7070)."
      ;;
  esac
}

# start_bg NAME CMD [ARGS...]: run CMD in the background, with its output in
# $RUN/NAME.log and its pid in $RUN/NAME.pid.
start_bg() {
  local name=$1
  shift
  mkdir -p "$RUN"
  "$@" >"$RUN/$name.log" 2>&1 &
  echo $! >"$RUN/$name.pid"
}

# expect_up NAME PORT: wait (up to 10s) for the process started as NAME to
# listen on PORT. Gives up at once if it exits.
expect_up() {
  local name=$1 port=$2 pid i
  pid=$(cat "$RUN/$name.pid")
  for i in $(seq 1 100); do
    kill -0 "$pid" 2>/dev/null || break
    listening "$HOST" "$port" && return 0
    sleep 0.1
  done
  log "$name didn't come up on port $port. Last lines of $RUN/$name.log:"
  tail -n 20 "$RUN/$name.log" >&2 || true
  die "$name failed to start"
}

# Is PID one of our processes? (Guards against a stale pid file whose pid has
# since been reused by something else.)
ours() {
  case "$(ps -p "$1" -o comm= 2>/dev/null)" in
    *mrc-* | *cluster-ctl* | *micro-redis*) return 0 ;;
    *) return 1 ;;
  esac
}

# stop_pidfile FILE: stop the process in FILE (if it's still ours) and remove FILE.
stop_pidfile() {
  local file=$1 pid i
  pid=$(cat "$file" 2>/dev/null) || true
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && ours "$pid"; then
    # A router paused by mrc-check (SIGSTOP) can't exit until it's resumed.
    kill -CONT "$pid" 2>/dev/null || true
    kill "$pid" 2>/dev/null || true
    for i in $(seq 1 50); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$file"
}
