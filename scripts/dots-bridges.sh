#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VENV_DIR="$ROOT/.venv-dots-bridge"
STATE_ROOT="${STRATOSPHERE_STATE_DIR:-$HOME/.stratosphere}"
BRIDGES_ROOT="$STATE_ROOT/dots-bridges"
INSTANCES=("dot-personal" "dot-business-1" "dot-business-2")

cmd="${1:-status}"
target="${2:-all}"

validate_instance() {
  local name="$1"
  for allowed in "${INSTANCES[@]}"; do
    if [ "$name" = "$allowed" ]; then
      return 0
    fi
  done
  echo "ERROR: unsupported bridge instance '$name'. Expected one of: all ${INSTANCES[*]}" >&2
  exit 2
}

selected_instances() {
  if [ "$target" = "all" ]; then
    printf "%s\n" "${INSTANCES[@]}"
  else
    validate_instance "$target"
    printf "%s\n" "$target"
  fi
}

# Verify that PID exists AND its /proc/<pid>/cmdline matches dots-bridge with the exact expected config path
is_expected_bridge_pid() {
  local pid="$1"
  local expected_cfg="$2"
  if ! [[ "$pid" =~ ^[0-9]+$ ]]; then
    return 1
  fi
  if [ ! -r "/proc/$pid/cmdline" ]; then
    return 1
  fi
  local cmdline
  cmdline="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
  [[ "$cmdline" == *"dots-bridge"* && "$cmdline" == *"serve"* && "$cmdline" == *"$expected_cfg"* ]]
}

instance_port() {
  local cfg="$1"
  "$VENV_DIR/bin/python" - "$cfg" <<'PY'
import pathlib, sys, tomllib
with pathlib.Path(sys.argv[1]).open("rb") as fh:
    print(int(tomllib.load(fh)["port"]))
PY
}

health_ready() {
  local port="$1"
  "$VENV_DIR/bin/python" - "$port" <<'PY'
import sys, urllib.request
port = int(sys.argv[1])
try:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1.0) as resp:
        sys.exit(0 if resp.status == 200 else 1)
except Exception:
    sys.exit(1)
PY
}

start_one() {
  local name="$1"
  local dir="$BRIDGES_ROOT/$name"
  local cfg="$dir/bridge.toml"
  local pidfile="$dir/bridge.pid"
  local logfile="$dir/bridge.log"
  if [ ! -f "$cfg" ]; then
    echo "ERROR: $cfg missing. Run scripts/setup-transports.sh first." >&2
    exit 1
  fi
  local port
  port="$(instance_port "$cfg")"
  if [ -f "$pidfile" ]; then
    local existing_pid
    existing_pid="$(cat "$pidfile" 2>/dev/null || true)"
    if is_expected_bridge_pid "$existing_pid" "$cfg"; then
      echo "$name: already running (pid $existing_pid, port $port)"
      return 0
    else
      echo "$name: removing stale PID file (pid '$existing_pid' is not this bridge)"
      rm -f "$pidfile"
    fi
  fi

  nohup "$VENV_DIR/bin/dots-bridge" serve --config "$cfg" >"$logfile" 2>&1 &
  local new_pid=$!
  echo "$new_pid" >"$pidfile"
  chmod 600 "$pidfile" "$logfile"

  local attempts=0
  while [ "$attempts" -lt 40 ]; do
    if ! is_expected_bridge_pid "$new_pid" "$cfg"; then
      rm -f "$pidfile"
      echo "ERROR: $name exited prematurely during startup. Check $logfile" >&2
      exit 1
    fi
    if health_ready "$port"; then
      echo "$name: started and healthy (pid $new_pid, http://127.0.0.1:$port)"
      return 0
    fi
    sleep 0.25
    attempts=$((attempts + 1))
  done

  echo "ERROR: $name did not become reachable on http://127.0.0.1:$port/health within 10s" >&2
  exit 1
}

stop_one() {
  local name="$1"
  local dir="$BRIDGES_ROOT/$name"
  local cfg="$dir/bridge.toml"
  local pidfile="$dir/bridge.pid"
  if [ ! -f "$pidfile" ]; then
    echo "$name: stopped"
    return 0
  fi
  local pid
  pid="$(cat "$pidfile" 2>/dev/null || true)"
  if ! is_expected_bridge_pid "$pid" "$cfg"; then
    echo "$name: stale PID file ('$pid' does not match bridge process); cleaning up without signaling"
    rm -f "$pidfile"
    return 0
  fi

  kill "$pid"
  local attempts=0
  while [ "$attempts" -lt 40 ]; do
    if ! is_expected_bridge_pid "$pid" "$cfg"; then
      rm -f "$pidfile"
      echo "$name: stopped (pid $pid)"
      return 0
    fi
    sleep 0.25
    attempts=$((attempts + 1))
  done
  echo "ERROR: $name (pid $pid) did not exit within 10s" >&2
  exit 1
}

status_one() {
  local name="$1"
  local dir="$BRIDGES_ROOT/$name"
  local pidfile="$dir/bridge.pid"
  local cfg="$dir/bridge.toml"
  if [ -f "$pidfile" ]; then
    local pid
    pid="$(cat "$pidfile" 2>/dev/null || true)"
    if is_expected_bridge_pid "$pid" "$cfg"; then
      local port
      port="$(instance_port "$cfg")"
      local reachable="unreachable"
      if health_ready "$port"; then
        reachable="healthy"
      fi
      echo "$name: running ($reachable, pid $pid, http://127.0.0.1:$port) config=$cfg"
      return 0
    fi
    echo "$name: stopped (stale pid file '$pid') config=$cfg"
    return 0
  fi
  echo "$name: stopped config=$cfg"
}

subscriptions_one() {
  local name="$1"
  local cfg="$BRIDGES_ROOT/$name/bridge.toml"
  echo "=== $name ==="
  "$VENV_DIR/bin/dots-bridge" subscriptions --config "$cfg"
}

case "$cmd" in
  start)
    for inst in $(selected_instances); do start_one "$inst"; done
    ;;
  stop)
    for inst in $(selected_instances); do stop_one "$inst"; done
    ;;
  restart)
    for inst in $(selected_instances); do stop_one "$inst"; start_one "$inst"; done
    ;;
  status)
    for inst in $(selected_instances); do status_one "$inst"; done
    ;;
  subscriptions)
    for inst in $(selected_instances); do subscriptions_one "$inst"; done
    ;;
  *)
    echo "Usage: $0 {start|stop|restart|status|subscriptions} [all|dot-personal|dot-business-1|dot-business-2]" >&2
    exit 2
    ;;
esac
