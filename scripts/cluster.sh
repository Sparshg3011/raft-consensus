#!/usr/bin/env bash
#
# Runs a local Raft cluster for demos and manual poking.
#
#   ./scripts/cluster.sh start        bring up 3 nodes
#   ./scripts/cluster.sh status       show each node's role and term
#   ./scripts/cluster.sh kill-leader  stop whoever is currently leading
#   ./scripts/cluster.sh start n2     bring one node back
#   ./scripts/cluster.sh stop         shut everything down
#
# Node i listens on :900i for Raft and :800i for clients.

set -euo pipefail

cd "$(dirname "$0")/.."

SIZE=${CLUSTER_SIZE:-3}
DATA_DIR=data
BIN=bin/raftnode

PEERS=""
HTTP_PEERS=""
for i in $(seq 1 "$SIZE"); do
  PEERS="${PEERS}${PEERS:+,}n${i}=127.0.0.1:900${i}"
  HTTP_PEERS="${HTTP_PEERS}${HTTP_PEERS:+,}n${i}=http://127.0.0.1:800${i}"
done

require_binary() {
  if [ ! -x "$BIN" ]; then
    echo "building $BIN..."
    make build
  fi
}

start_node() {
  local id=$1 i=${1#n}
  mkdir -p "$DATA_DIR"

  if pgrep -f "raftnode -id $id " > /dev/null; then
    echo "$id is already running"
    return
  fi

  nohup "$BIN" \
    -id "$id" \
    -peers "$PEERS" \
    -http-peers "$HTTP_PEERS" \
    -http "127.0.0.1:800${i}" \
    -data "$DATA_DIR/$id" \
    > "$DATA_DIR/$id.log" 2>&1 &

  echo "started $id (raft :900${i}, http :800${i})"
}

cmd_start() {
  require_binary
  if [ $# -gt 0 ]; then
    start_node "$1"
  else
    for i in $(seq 1 "$SIZE"); do start_node "n$i"; done
    sleep 2
    cmd_status
  fi
}

cmd_stop() {
  if [ $# -gt 0 ]; then
    pkill -f "raftnode -id $1 " && echo "stopped $1" || echo "$1 was not running"
  else
    pkill -f "$BIN" 2>/dev/null && echo "cluster stopped" || echo "nothing was running"
  fi
}

cmd_status() {
  for i in $(seq 1 "$SIZE"); do
    local body
    body=$(curl -s --max-time 2 "127.0.0.1:800${i}/status" || true)
    if [ -z "$body" ]; then
      printf '  n%-3s down\n' "$i"
    else
      echo "$body" | python3 -c '
import json, sys
d = json.load(sys.stdin)
print("  {:<4} {:<10} term {:<4} commit {:<5} log {:<5} keys {}".format(
    d["id"], d["role"], d["term"], d["commit_index"], d["last_index"], d["keys"]))'
    fi
  done
}

# Finds the leader by asking every node who it thinks is in charge.
current_leader() {
  for i in $(seq 1 "$SIZE"); do
    local role
    role=$(curl -s --max-time 2 "127.0.0.1:800${i}/status" 2>/dev/null |
      python3 -c 'import json,sys; print(json.load(sys.stdin)["role"])' 2>/dev/null || true)
    if [ "$role" = "leader" ]; then
      echo "n$i"
      return
    fi
  done
}

cmd_kill_leader() {
  local leader
  leader=$(current_leader)
  if [ -z "$leader" ]; then
    echo "no leader right now"
    return 1
  fi
  echo "killing leader $leader"
  cmd_stop "$leader"
  sleep 3
  cmd_status
}

case "${1:-}" in
  start)       shift; cmd_start "$@" ;;
  stop)        shift; cmd_stop "$@" ;;
  status)      cmd_status ;;
  kill-leader) cmd_kill_leader ;;
  leader)      current_leader ;;
  *)
    sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
