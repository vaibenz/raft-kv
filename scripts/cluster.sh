#!/usr/bin/env bash
# Runs a local five node cluster, one JVM per node.
#   scripts/cluster.sh start          build the jar and start n1..n5
#   scripts/cluster.sh status         show each node's role, term and commit index
#   scripts/cluster.sh kill n3        kill -9 one node (simulates a crash)
#   scripts/cluster.sh restart n3     start a killed node again from its data directory
#   scripts/cluster.sh stop           stop everything and wait for it to exit (data is kept in ./data)
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER="n1=127.0.0.1:7001:8001,n2=127.0.0.1:7002:8002,n3=127.0.0.1:7003:8003,n4=127.0.0.1:7004:8004,n5=127.0.0.1:7005:8005"
NODES="n1 n2 n3 n4 n5"
mkdir -p data

# Exits unless $1 is one of the nodes, so "kill" or "restart" without a node gives a usage error.
check_node() {
  case " $NODES " in
    *" ${1:-} "*) ;;
    *) echo "unknown node '${1:-}', use one of: $NODES" >&2; exit 2 ;;
  esac
}

# Prints the node's pid if it is running, nothing otherwise. The pid file alone is not proof: once the node has
# exited, the system may give its pid to an unrelated process, which "kill" would then kill -9. So the process
# must also be this node's JVM.
node_pid() {
  local pid
  [ -f "data/$1.pid" ] || return 0
  pid=$(cat "data/$1.pid")
  if ps -p "$pid" -o args= 2>/dev/null | grep -q -- "raftkv.jar --id $1 "; then echo "$pid"; fi
}

# Waits up to 10 s for a signalled node to exit. Its JVM holds the data directory lock until it is gone, so a
# "stop" that returned at once made a "start" right after it fail with "data directory is in use". Returns 1 if the
# node is still running.
await_exit() {
  local i
  for i in $(seq 100); do
    [ -z "$(node_pid "$1")" ] && return 0
    sleep 0.1
  done
  return 1
}

# Starting a node that is still up would replace its pid file with the second process's pid, after which neither
# "kill" nor "stop" could reach the running node.
start_node() {
  local id=$1 pid
  pid=$(node_pid "$id")
  if [ -n "$pid" ]; then
    echo "$id is already running (pid $pid)" >&2
    return 1
  fi
  java -jar raftkv.jar --id "$id" --cluster "$CLUSTER" --data "data/$id" > "data/$id.log" 2>&1 &
  echo $! > "data/$id.pid"
  echo "started $id (pid $!)"
}

case "${1:-}" in
  start)
    make -s jar
    for id in $NODES; do start_node "$id" || true; done
    ;;
  status)
    for i in 1 2 3 4 5; do
      printf "n%s  " "$i"
      curl -s --max-time 1 "http://127.0.0.1:800$i/status" || echo "down"
    done
    ;;
  kill)
    check_node "${2:-}"
    pid=$(node_pid "$2")
    if [ -z "$pid" ]; then rm -f "data/$2.pid"; echo "$2 is not running" >&2; exit 1; fi
    kill -9 "$pid"
    await_exit "$2" || { echo "$2 (pid $pid) did not exit" >&2; exit 1; }
    rm -f "data/$2.pid"
    echo "killed $2"
    ;;
  restart)
    check_node "${2:-}"
    start_node "$2"
    ;;
  stop)
    for id in $NODES; do
      pid=$(node_pid "$id")
      if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
    done
    status=0
    for id in $NODES; do # the pid file stays for a node still up, so "stop" can be run again
      if await_exit "$id"; then rm -f "data/$id.pid"; else echo "$id did not exit" >&2; status=1; fi
    done
    [ "$status" = 0 ] && echo "stopped"
    exit "$status"
    ;;
  *)
    sed -n '2,8p' "$0"
    exit 2
    ;;
esac
