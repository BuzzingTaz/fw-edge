#!/usr/bin/env bash
# One experiment run. Run on nvidia1 (node1) with compute nodes already started.
# Usage: bash scripts/03_run.sh <label> <policy> <streams> [duration=90] [fps=30] [extra scheduler flags...]
#   policy: -1=old DQN sidecar  -2=old DDQN sidecar  0/1/4 pin node1/2/3  2=greedy  3=round-robin
#           5=least-in-flight  6=SED  7=SED+shed  8=per-frame DDQN  9=per-frame DQN
#           10=two-level DDQN  11=two-level DQN (RL picks policy 0-3 every 500 ms)
#           12=power-balanced (fixed)  13=power-aware two-level DDQN  14=power-aware two-level DQN
#              (13/14 pick policy 0-4 every 500 ms and minimise the highest board power)
#           (RL_MODEL=path overrides the model, RL_EPSILON=exploration, REBUILD=1 forces image rebuild)
set -uo pipefail
cd "$(dirname "$0")/.."
source scripts/cluster.env

LABEL=${1:?Usage: bash scripts/03_run.sh <label> <policy> <streams> [duration=90] [fps=30] [extra scheduler flags...]}
POLICY=${2:?Missing policy}
STREAMS=${3:?Missing streams}
DUR=${4:-90}
FPS=${5:-30}
shift 5 2>/dev/null || shift $#

# Prefer the endpoints compute registered with the engine. Main node becomes NODE1.
COMPUTE_NODES=""
if [ -n "${ENGINE_URL:-}" ]; then
  NODES_JSON=$(curl -sf -m 2 "$ENGINE_URL/api/v1/nodes" 2>/dev/null || true)
  if [ -n "$NODES_JSON" ]; then
    mapfile -t _ROWS < <(python3 -c '
import json, sys
nodes = json.loads(sys.argv[1])
rows, seen = [], set()
for n in nodes:
    for c in n.get("components") or []:
        ep = c.get("endpoint") or ""
        if c.get("component_id") == "compute" and ep and ep not in seen:
            seen.add(ep)
            rows.append((0 if n.get("role") == "main" else 1, ep, n.get("node_id") or ""))
for _, ep, nid in sorted(rows):
    print(f"{ep}\t{nid}")
' "$NODES_JSON")
    _EPS=(); _NIDS=()
    for _r in "${_ROWS[@]}"; do
      _EPS+=("${_r%%$'\t'*}")
      _NIDS+=("${_r#*$'\t'}")
    done
    WANT=$((1 + ${#PEERS[@]}))
    if [ "${#_EPS[@]}" -lt "$WANT" ]; then
      echo "ERROR: engine at $ENGINE_URL reports only ${#_EPS[@]}/$WANT unique compute endpoints: ${_EPS[*]:-(none)}" >&2
      echo "Check /api/v1/ready and docker logs video_inference_dqn-compute-1 on each board (and make sure no stale bare-metal compute_bin is holding :9997)." >&2
      curl -sf -m 2 "$ENGINE_URL/api/v1/ready?app_id=video_inference_dqn" >&2 || true; echo >&2
      exit 1
    fi
    NODE1="${_EPS[0]:-}"
    NODE2="${_EPS[1]:-}"
    NODE3="${_EPS[2]:-}"
    COMPUTE_NODES=$(IFS=,; echo "${_NIDS[*]}")
    echo "compute endpoints: ${NODE1} ${NODE2} ${NODE3} (nodes: ${COMPUTE_NODES})"
  else
    echo "WARNING: engine at $ENGINE_URL unreachable; falling back to cluster.env endpoints: $NODE1 $NODE2 $NODE3" >&2
  fi
fi

OUT="results/$LABEL"; mkdir -p "$OUT"

SCHED_CTR="dqn-scheduler"
SIDECAR_CTR="dqn-sidecar"
BENCH_CTR="dqn-benchmark"
TEGRA_PIDS=()

ensure_image() {
  local svc=$1
  if [ "${REBUILD:-0}" = "1" ] || ! docker image inspect "video_inference_dqn-$svc" >/dev/null 2>&1; then
    echo "=== building $svc image"
    docker compose build "$svc" || exit 1
  fi
}

cleanup() {
  docker rm -f "$BENCH_CTR" "$SCHED_CTR" "$SIDECAR_CTR" >/dev/null 2>&1 || true
  for pid in "${TEGRA_PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  if [ "${SKIP_TEGRA:-0}" != "1" ]; then
    pkill -f "tegrastats --interval 500" 2>/dev/null || true
    for p in "${PEERS[@]}"; do
      ssh -o ConnectTimeout=3 "$p" 'pkill -f "tegrastats --interval 500"' 2>/dev/null || true
    done
  fi
}
trap cleanup EXIT
cleanup
sleep 1

ensure_image scheduler
ensure_image benchmark

SCHED_POLICY=$POLICY
USE_SIDECAR=0
if [ "$POLICY" = "-1" ] || [ "$POLICY" = "-2" ]; then
  USE_SIDECAR=1
  ensure_image dqn
  SIDE=$DQN_SIDECAR; [ "$POLICY" = "-2" ] && SIDE=$DDQN_SIDECAR
  docker compose run -d --no-deps --name "$SIDECAR_CTR" \
    dqn python3 "apps/video_inference_dqn/$SIDE" --port "$SIDECAR_PORT" --eval >/dev/null
  sleep 4; SCHED_POLICY=-1
  curl -s -m 2 -X POST -H 'Content-Type: application/json' -d "{\"state\":[$(printf '0,%.0s' {1..17})0]}" \
     "http://localhost:$SIDECAR_PORT/predict" > "$OUT/sidecar_check.json"
  if ! grep -q '"action"' "$OUT/sidecar_check.json"; then
    echo "SIDECAR NOT ANSWERING - abort" >&2
    docker logs "$SIDECAR_CTR" > "$OUT/sidecar.log" 2>&1 || true
    cat "$OUT/sidecar_check.json" "$OUT/sidecar.log" >&2
    exit 1
  fi
fi

# Power/thermal telemetry on all boards (timestamped tegrastats, 500 ms) for analyze.py.
# Set SKIP_TEGRA=1 to rely solely on fw-resource-monitor.
if [ "${SKIP_TEGRA:-0}" != "1" ]; then
  TS='tegrastats --interval 500 | while read -r l; do echo "$(date +%s.%N) $l"; done'
  bash -c "$TS" > "$OUT/tegra_node1.log" 2>&1 &
  TEGRA_PIDS+=($!)
  i=2
  for p in "${PEERS[@]}"; do
    ssh "$p" "$TS" > "$OUT/tegra_node$i.log" 2>&1 &
    TEGRA_PIDS+=($!)
    i=$((i+1))
  done
fi

RLFLAGS=()
MODEL=""
if [ "$POLICY" = "8" ]; then MODEL=${RL_MODEL:-rl/ddqn_policy.json}; fi
if [ "$POLICY" = "9" ]; then MODEL=${RL_MODEL:-rl/dqn_policy.json}; SCHED_POLICY=8; fi
if [ -n "$MODEL" ]; then
  RLFLAGS=(-rl-model "$MODEL" -rl-epsilon "${RL_EPSILON:-0}")
fi
# Two-level RL (picks one of policies 0-3 every 500 ms): 10 = DDQN, 11 = DQN
if [ "$POLICY" = "10" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_policy.json}; RLFLAGS=(-meta-model "$MODEL"); SCHED_POLICY=10; fi
if [ "$POLICY" = "11" ]; then MODEL=${META_MODEL:-rl/meta_dqn_policy.json};  RLFLAGS=(-meta-model "$MODEL"); SCHED_POLICY=10; fi
# Power-aware (minimise the highest board power): 12 = power-balanced policy alone (the model file
# only supplies the measured per-board power model), 13 = two-level DDQN, 14 = two-level DQN
if [ "$POLICY" = "12" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_power.json}; RLFLAGS=(-meta-model "$MODEL"); SCHED_POLICY=12; fi
if [ "$POLICY" = "13" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_power.json}; RLFLAGS=(-meta-model "$MODEL"); SCHED_POLICY=10; fi
if [ "$POLICY" = "14" ]; then MODEL=${META_MODEL:-rl/meta_dqn_power.json};  RLFLAGS=(-meta-model "$MODEL"); SCHED_POLICY=10; fi

docker compose run -d --no-deps --name "$SCHED_CTR" \
  -u "$(id -u):$(id -g)" \
  -e EDGE_NATS_URL="${EDGE_NATS_URL:-}" \
  -e FW_NODES_COMPUTE="$COMPUTE_NODES" \
  scheduler service \
  -policy "$SCHED_POLICY" "${RLFLAGS[@]}" -epsilon 0 -epsilon-min 0 \
  -max-inflight "${MAX_INFLIGHT:-32}" \
  -node1-addr "$NODE1" -node2-addr "$NODE2" -node3-addr "$NODE3" "$@" >/dev/null
sleep 5

if [ "$(docker inspect -f '{{.State.Running}}' "$SCHED_CTR" 2>/dev/null || echo false)" != "true" ]; then
  echo "ERROR: $SCHED_CTR failed to start:" >&2
  docker logs "$SCHED_CTR" > "$OUT/scheduler.log" 2>&1 || true
  cat "$OUT/scheduler.log" >&2
  exit 1
fi

{ echo "label=$LABEL policy=$POLICY streams=$STREAMS duration=$DUR fps=$FPS extra=$*"; date -Is
  for p in localhost "${PEERS[@]}"; do echo "$p: $( [ "$p" = localhost ] && nvpmodel -q 2>/dev/null | tr '\n' ' ' || ssh "$p" 'nvpmodel -q 2>/dev/null | tr "\n" " "')"; done
} > "$OUT/meta.txt"

BENCH_VOLS=()
BENCH_JPEG=()
if [ -n "${JPEG_DIR:-}" ]; then
  BENCH_VOLS=(-v "$JPEG_DIR:$JPEG_DIR:ro")
  BENCH_JPEG=(-jpeg-dir "$JPEG_DIR")
fi

docker compose run --rm --no-deps --name "$BENCH_CTR" \
  -u "$(id -u):$(id -g)" "${BENCH_VOLS[@]}" \
  -e RUN_ID="$LABEL" \
  -e EDGE_INGEST_URL="${EDGE_INGEST_URL:-http://127.0.0.1:8888}" \
  benchmark service \
  -streams "$STREAMS" -duration "$DUR" -fps "$FPS" -warmup 10 \
  "${BENCH_JPEG[@]}" \
  -out "$OUT/frames.csv" -summary "$OUT/summary.json" > "$OUT/benchmark.log" 2>&1
BENCH_RC=$?

# Stop scheduler gracefully (SIGTERM) so scheduler_metrics.csv flushes cleanly before copy.
docker stop -t 5 "$SCHED_CTR" >/dev/null 2>&1 || true
docker logs "$SCHED_CTR" > "$OUT/scheduler.log" 2>&1 || true
if [ "$USE_SIDECAR" = "1" ]; then
  docker logs "$SIDECAR_CTR" > "$OUT/sidecar.log" 2>&1 || true
fi

[ -f scheduler_metrics.csv ] && cp scheduler_metrics.csv "$OUT/scheduler_metrics.csv"
[ -f frame_stages.csv ] && cp frame_stages.csv "$OUT/frame_stages.csv"
[ -f decisions.csv ] && cp decisions.csv "$OUT/decisions.csv"
[ -n "$MODEL" ] && cp "$MODEL" "$OUT/model.json"
grep -A12 SUMMARY "$OUT/benchmark.log" | tr -d '\n'; echo
exit "$BENCH_RC"
