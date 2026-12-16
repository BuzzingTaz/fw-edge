#!/usr/bin/env bash
# One experiment run. Run on nvidia1 (node1) with nodes already started.
# Usage: bash scripts/03_run.sh <label> <policy> <streams> [duration=90] [fps=30] [extra scheduler flags...]
#   policy: -1=old DQN sidecar  -2=old DDQN sidecar  0/1/4 pin node1/2/3  2=greedy  3=round-robin
#           5=least-in-flight  6=SED  7=SED+shed  8=per-frame DDQN  9=per-frame DQN
#           10=two-level DDQN  11=two-level DQN (RL picks policy 0-3 every 500 ms)
#           12=power-balanced (fixed)  13=power-aware two-level DDQN  14=power-aware two-level DQN
#              (13/14 pick policy 0-4 every 500 ms and minimise the highest board power)
#           (RL_MODEL=path overrides the model, RL_EPSILON=exploration for data collection)
set -uo pipefail
cd "$(dirname "$0")/.."
source scripts/cluster.env

# Prefer the endpoints compute registered with the engine. The main node is node1.
if [ -n "${ENGINE_URL:-}" ]; then
  mapfile -t _EPS < <(curl -sf -m 2 "$ENGINE_URL/api/v1/nodes" | python3 -c '
import json, sys
nodes = json.load(sys.stdin)
rows = []
for n in nodes:
    for c in n.get("components") or []:
        if c.get("component_id") == "compute" and c.get("endpoint"):
            rows.append((0 if n.get("role") == "main" else 1, c["endpoint"]))
for _, ep in sorted(rows):
    print(ep)
' 2>/dev/null || true)
  [ -n "${_EPS[0]:-}" ] && NODE1="${_EPS[0]}"
  [ -n "${_EPS[1]:-}" ] && NODE2="${_EPS[1]}"
  [ -n "${_EPS[2]:-}" ] && NODE3="${_EPS[2]}"
  [ -n "${_EPS[0]:-}" ] && echo "compute endpoints: ${NODE1:-} ${NODE2:-} ${NODE3:-}"
fi

LABEL=$1; POLICY=$2; STREAMS=$3; DUR=${4:-90}; FPS=${5:-30}; shift 5 2>/dev/null || shift $#
OUT="results/$LABEL"; mkdir -p "$OUT"

cleanup() {
  pkill -f scheduler_bin; pkill -f "$DQN_SIDECAR"; pkill -f "$(basename "$DDQN_SIDECAR")"
  pkill -f "tegrastats --interval" ; for p in "${PEERS[@]}"; do ssh "$p" 'pkill -f "tegrastats --interval"'; done
}
trap cleanup EXIT
cleanup; sleep 1

SCHED_POLICY=$POLICY
if [ "$POLICY" = "-1" ] || [ "$POLICY" = "-2" ]; then
  SIDE=$DQN_SIDECAR; [ "$POLICY" = "-2" ] && SIDE=$DDQN_SIDECAR
  nohup $PYTHON "$SIDE" --port $SIDECAR_PORT --eval > "$OUT/sidecar.log" 2>&1 &
  sleep 4; SCHED_POLICY=-1
  curl -s -m 2 -X POST -H 'Content-Type: application/json' -d "{\"state\":[$(printf '0,%.0s' {1..17})0]}" \
     http://localhost:$SIDECAR_PORT/predict > "$OUT/sidecar_check.json"
  grep -q '"action"' "$OUT/sidecar_check.json" || { echo "SIDECAR NOT ANSWERING - abort"; cat "$OUT/sidecar_check.json"; exit 1; }
fi

# Power/thermal telemetry on all boards (timestamped tegrastats, 500 ms)
TS='tegrastats --interval 500 | while read -r l; do echo "$(date +%s.%N) $l"; done'
bash -c "$TS" > "$OUT/tegra_node1.log" 2>&1 &
i=2; for p in "${PEERS[@]}"; do ssh "$p" "$TS" > "$OUT/tegra_node$i.log" 2>&1 & i=$((i+1)); done

RLFLAGS=""
MODEL=""
if [ "$POLICY" = "8" ]; then MODEL=${RL_MODEL:-rl/ddqn_policy.json}; fi
if [ "$POLICY" = "9" ]; then MODEL=${RL_MODEL:-rl/dqn_policy.json}; SCHED_POLICY=8; fi
if [ -n "$MODEL" ]; then
  RLFLAGS="-rl-model $MODEL -rl-epsilon ${RL_EPSILON:-0}"
fi
# Two-level RL (picks one of policies 0-3 every 500 ms): 10 = DDQN, 11 = DQN
if [ "$POLICY" = "10" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_policy.json}; RLFLAGS="-meta-model $MODEL"; SCHED_POLICY=10; fi
if [ "$POLICY" = "11" ]; then MODEL=${META_MODEL:-rl/meta_dqn_policy.json};  RLFLAGS="-meta-model $MODEL"; SCHED_POLICY=10; fi
# Power-aware (minimise the highest board power): 12 = power-balanced policy alone (the model file
# only supplies the measured per-board power model), 13 = two-level DDQN, 14 = two-level DQN
if [ "$POLICY" = "12" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_power.json}; RLFLAGS="-meta-model $MODEL"; SCHED_POLICY=12; fi
if [ "$POLICY" = "13" ]; then MODEL=${META_MODEL:-rl/meta_ddqn_power.json}; RLFLAGS="-meta-model $MODEL"; SCHED_POLICY=10; fi
if [ "$POLICY" = "14" ]; then MODEL=${META_MODEL:-rl/meta_dqn_power.json};  RLFLAGS="-meta-model $MODEL"; SCHED_POLICY=10; fi
./scheduler_bin -policy "$SCHED_POLICY" $RLFLAGS -epsilon 0 -epsilon-min 0 \
  -max-inflight "${MAX_INFLIGHT:-32}" -node1-addr "$NODE1" -node2-addr "$NODE2" -node3-addr "$NODE3" "$@" > "$OUT/scheduler.log" 2>&1 &
sleep 5

{ echo "label=$LABEL policy=$POLICY streams=$STREAMS duration=$DUR fps=$FPS extra=$*"; date -Is
  for p in localhost "${PEERS[@]}"; do echo "$p: $( [ $p = localhost ] && nvpmodel -q 2>/dev/null | tr '\n' ' ' || ssh "$p" 'nvpmodel -q 2>/dev/null | tr "\n" " "')"; done
} > "$OUT/meta.txt"

./benchmark_bin -streams "$STREAMS" -duration "$DUR" -fps "$FPS" -warmup 10 \
  ${JPEG_DIR:+-jpeg-dir "$JPEG_DIR"} -out "$OUT/frames.csv" -summary "$OUT/summary.json" > "$OUT/benchmark.log" 2>&1

sleep 2
cp scheduler_metrics.csv "$OUT/scheduler_metrics.csv"
[ -f frame_stages.csv ] && cp frame_stages.csv "$OUT/frame_stages.csv"
[ -f decisions.csv ] && cp decisions.csv "$OUT/decisions.csv"
[ -n "$MODEL" ] && cp "$MODEL" "$OUT/model.json"
grep -A12 SUMMARY "$OUT/benchmark.log" | tr -d '\n'; echo
