#!/usr/bin/env bash
# gRPC vs MQTT x schedulers x number of clients x total load. Run on nvidia1 (node1) with the
# broker (scripts/10_broker.sh start) and the compute nodes (scripts/02_start_nodes.sh start) up.
# Usage: bash scripts/11_transport_matrix.sh [reps=1]
# Labels: tx_<transport>_c<clients>_p<policy>_n<total FPS>_r<rep>; runs with a summary.json are skipped.
cd "$(dirname "$0")/.."
REPS=${1:-1}
POLICIES=${POLICIES:-"3 11 10"}        # 3 = round-robin baseline, 11 = DQN, 10 = DDQN (two-level)
TRANSPORTS=${TRANSPORTS:-"grpc mqtt"}
CLIENTS=${CLIENTS:-"1 5 10 25 50"}
LOADS=${LOADS:-"60 100 150"}           # total FPS across all clients
DUR=${DUR:-70}                          # first 10 s are warm-up
LOCAL_BROKER=${LOCAL_BROKER:-tcp://127.0.0.1:1884}
for r in $(seq 1 "$REPS"); do for c in $CLIENTS; do for n in $LOADS; do for t in $TRANSPORTS; do for p in $POLICIES; do
  L="tx_${t}_c${c}_p${p}_n${n}_r${r}"
  [ -f "results/$L/summary.json" ] && { echo "skip $L"; continue; }
  fps=$(python3 -c "print(round($n/$c, 3))")
  X="-no-failover"
  [ "$t" = mqtt ] && X="$X -transport mqtt -mqtt-broker $LOCAL_BROKER"
  echo "== $L  ($c clients x $fps FPS)"
  bash scripts/03_run.sh "$L" "$p" "$c" "$DUR" "$fps" $X
done; done; done; done; done
echo "== TRANSPORT MATRIX DONE"
