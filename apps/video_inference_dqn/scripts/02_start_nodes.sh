#!/usr/bin/env bash
# Start or stop the DQN compute pair through the C2 engine.
# Usage: bash scripts/02_start_nodes.sh [start|stop|native]
#
# start brings up the edge actor on this board (main profile) and on each peer
# (subordinate), then asks the engine to place `compute` on every node.
# The scheduler is not started here; scripts/03_run.sh starts it per experiment.
#
# native is the previous bare-metal path (compute_bin + host Python).
cd "$(dirname "$0")/.."
source scripts/cluster.env
A=${1:-start}

peer_addr() { echo "${1#*@}"; }

edge_up() { # edge_up local|user@host role addr
  local target=$1 role=$2 addr=$3 profile=""
  [ "$role" = main ] && profile="--profile main"
  local cmd="cd \"\$HOME/$REPO_DIR\" && CENTRAL_NATS_URL='$CENTRAL_NATS_URL' EDGE_NATS_URL='$EDGE_NATS_URL' NODE_ROLE='$role' ADVERTISE_ADDR='$addr' HOST_PROJECT_DIR=\"\$HOME/$REPO_DIR\" docker compose -f compose.edge.yaml $profile up -d --build"
  if [ "$target" = local ]; then
    bash -lc "$cmd"
  else
    ssh "$target" "bash -lc $(printf '%q' "$cmd")"
  fi
}

wait_nodes() {
  local want=$1
  for _ in $(seq 1 30); do
    local n
    n=$(curl -sf -m 2 "$ENGINE_URL/api/v1/nodes" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))' 2>/dev/null || echo 0)
    [ "${n:-0}" -ge "$want" ] && return 0
    sleep 2
  done
  echo "timed out waiting for $want edge actors at $ENGINE_URL/api/v1/nodes" >&2
  curl -sv -m 2 "$ENGINE_URL/api/v1/nodes" || true
  return 1
}

wait_metrics() {
  local addr=$1
  for _ in $(seq 1 60); do
    curl -sf -m 2 "http://$addr:9996/metrics" >/dev/null && { echo "[$addr] compute metrics up"; return 0; }
    sleep 5
  done
  echo "[$addr] compute metrics did not come up on :9996" >&2
  return 1
}

if [ "$A" = native ]; then
  shift || true
  A=${1:-start}
  BROKER=${MQTT_BROKER:-tcp://10.42.1.101:1884}
  bash scripts/node_ctl.sh "$A" node1 "$BROKER"
  i=2; for p in "${PEERS[@]}"; do ssh "$p" "cd \$HOME/$REPO_DIR/$APP_REL && bash scripts/node_ctl.sh $A node$i $BROKER"; i=$((i+1)); done
  exit $?
fi

if [ "$A" = stop ]; then
  curl -sf -m 5 -X POST "$ENGINE_URL/api/v1/stop" \
    -H 'Content-Type: application/json' \
    -d '{"app_id":"video_inference_dqn","components":[{"name":"compute","placement":"each"}]}'
  echo
  exit 0
fi

if ! curl -sf -m 2 "$ENGINE_URL/api/v1/nodes" >/dev/null; then
  echo "engine is not answering at $ENGINE_URL. Start it with: docker compose -f compose.engine.yaml up -d" >&2
  exit 1
fi

echo "=== edge actor on this board (main, $MAIN_ADDR)"
edge_up local main "$MAIN_ADDR"
for p in "${PEERS[@]}"; do
  echo "=== edge actor on $p"
  edge_up "$p" subordinate "$(peer_addr "$p")"
done

want=$((1 + ${#PEERS[@]}))
wait_nodes "$want"

echo "=== place compute on every node"
curl -sf -m 10 -X POST "$ENGINE_URL/api/v1/deploy" \
  -H 'Content-Type: application/json' \
  -d '{"app_id":"video_inference_dqn","components":[{"name":"compute","placement":"each"}]}'
echo

wait_metrics "$MAIN_ADDR"
for p in "${PEERS[@]}"; do wait_metrics "$(peer_addr "$p")"; done
echo "Compute is up. Next: bash scripts/03_run.sh <label> <policy> <streams>"
