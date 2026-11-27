#!/usr/bin/env bash
# Start / stop a local 3-node Memcached cluster (ports 11211-11213).
#   ./cluster.sh start | stop | status
#   ./cluster.sh stop-node 11212   |   ./cluster.sh start-node 11212
set -euo pipefail

PORTS=(11211 11212 11213)
MEMORY_MB=${MEMORY_MB:-64}
RUN_DIR="$(cd "$(dirname "$0")" && pwd)/run"
mkdir -p "$RUN_DIR"

# memcached refuses to run as root unless told which user to switch to
USER_FLAG=()
if [ "$(id -u)" -eq 0 ]; then USER_FLAG=(-u root); fi

start_node() {
  local port=$1
  if nc -z 127.0.0.1 "$port" 2>/dev/null; then echo "node $port already running"; return; fi
  # -l: listen on localhost only   -U 0: UDP off   -c: max connections
  memcached -d -p "$port" -U 0 -l 127.0.0.1 -m "$MEMORY_MB" -c 1024 \
            -P "$RUN_DIR/memcached-$port.pid" "${USER_FLAG[@]}"
  sleep 0.3
  echo "node $port started (${MEMORY_MB} MB)"
}

stop_node() {
  local port=$1
  local pidfile="$RUN_DIR/memcached-$port.pid"
  if [ -f "$pidfile" ] && kill "$(cat "$pidfile")" 2>/dev/null; then
    rm -f "$pidfile"
    for _ in $(seq 50); do nc -z 127.0.0.1 "$port" 2>/dev/null || break; sleep 0.1; done
    echo "node $port stopped"
  else
    echo "node $port was not running"
  fi
}

status() {
  for port in "${PORTS[@]}"; do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then
      version=$(printf 'version\r\nquit\r\n' | nc -q1 127.0.0.1 "$port" | tr -d '\r')
      echo "node $port  UP    $version"
    else
      echo "node $port  DOWN"
    fi
  done
}

case "${1:-}" in
  start)      for p in "${PORTS[@]}"; do start_node "$p"; done ;;
  stop)       for p in "${PORTS[@]}"; do stop_node "$p"; done ;;
  status)     status ;;
  start-node) start_node "${2:?port}" ;;
  stop-node)  stop_node "${2:?port}" ;;
  *) echo "usage: $0 start|stop|status|start-node PORT|stop-node PORT"; exit 1 ;;
esac
