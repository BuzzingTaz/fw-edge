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
  local cmd="cd \"\$HOME/$REPO_DIR\" && NODE_ID=\"\$(hostname)\" CENTRAL_NATS_URL='$CENTRAL_NATS_URL' EDGE_NATS_URL='$EDGE_NATS_URL' NODE_ROLE='$role' ADVERTISE_ADDR='$addr' HOST_PROJECT_DIR=\"\$HOME/$REPO_DIR\" docker compose -f compose.edge.yaml $profile up -d --build"
  if [ "$target" = local ]; then
    bash -lc "$cmd"
  else
    ssh "$target" "bash -lc $(printf '%q' "$cmd")"
  fi
}

wait_nodes() {
  local expected=("$@")
  for _ in $(seq 1 30); do
    local ok
    ok=$(curl -sf -m 2 "$ENGINE_URL/api/v1/nodes" | python3 -c '
import json, sys
want = set(sys.argv[1:])
have = {n.get("advertise_addr", "") for n in json.load(sys.stdin)}
print("1" if want.issubset(have) else "0")
' "${expected[@]}" 2>/dev/null || echo 0)
    [ "$ok" = "1" ] && return 0
    sleep 2
  done
  echo "timed out waiting for edge actors (${expected[*]}) at $ENGINE_URL/api/v1/nodes" >&2
  curl -sv -m 2 "$ENGINE_URL/api/v1/nodes" || true
  return 1
}

wait_ready() {
  local want=$1
  for _ in $(seq 1 60); do
    local status
    status=$(curl -sf -m 2 "$ENGINE_URL/api/v1/ready?app_id=video_inference_dqn" | python3 -c '
import json, sys
r = json.load(sys.stdin)
eps = sorted(set(r.get("endpoints") or []))
if r.get("ready") and len(eps) >= int(sys.argv[1]):
    print("OK " + " ".join(eps))
else:
    print("WAIT online=%s/%s pending=%s" % (r.get("online"), r.get("expected"), r.get("pending")))
' "$want" 2>/dev/null || echo "WAIT engine unreachable")
    case "$status" in
      OK*)
        echo "compute registered: ${status#OK }"
        return 0 ;;
    esac
    sleep 5
  done
  echo "timed out waiting for $want compute containers to register ($status)" >&2
  echo "Check docker logs video_inference_dqn-compute-1 on pending nodes (or stale bare-metal compute_bin holding :9996/:9997)." >&2
  curl -sf -m 2 "$ENGINE_URL/api/v1/ready?app_id=video_inference_dqn" || true; echo >&2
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

# curl -f treats 404 as failure. The engine on 10.42.1.100 answers, but a build
# from before /api/v1/nodes returns 404 for that path.
engine_code=$(curl -s -o /dev/null -w '%{http_code}' -m 2 "$ENGINE_URL/api/v1/nodes" || true)
case "$engine_code" in
  200) ;;
  000|"")
    echo "cannot reach the engine at $ENGINE_URL" >&2
    exit 1 ;;
  404)
    echo "engine at $ENGINE_URL is up, but this build has no /api/v1/nodes (HTTP 404)." >&2
    echo "Redeploy the engine from this tree so placement=each and the node list work." >&2
    exit 1 ;;
  *)
    echo "engine at $ENGINE_URL/api/v1/nodes returned HTTP $engine_code" >&2
    exit 1 ;;
esac

echo "=== edge actor on this board (main, $MAIN_ADDR)"
edge_up local main "$MAIN_ADDR" || exit 1
EXPECTED_ADDRS=("$MAIN_ADDR")
for p in "${PEERS[@]}"; do
  echo "=== edge actor on $p"
  edge_up "$p" subordinate "$(peer_addr "$p")" || exit 1
  EXPECTED_ADDRS+=("$(peer_addr "$p")")
done

want=${#EXPECTED_ADDRS[@]}
wait_nodes "${EXPECTED_ADDRS[@]}" || exit 1

echo "=== place compute on every node"
curl -sf -m 10 -X POST "$ENGINE_URL/api/v1/deploy" \
  -H 'Content-Type: application/json' \
  -d '{"app_id":"video_inference_dqn","components":[{"name":"compute","placement":"each"}]}' || exit 1
echo

wait_ready "$want" || exit 1
wait_metrics "$MAIN_ADDR" || exit 1
for p in "${PEERS[@]}"; do wait_metrics "$(peer_addr "$p")" || exit 1; done
echo "Compute is up. Next: bash scripts/03_run.sh <label> <policy> <streams>"
