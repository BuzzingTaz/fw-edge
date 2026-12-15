#!/usr/bin/env bash
# Full evaluation: every policy, steady loads + dynamic scenarios, REPS repetitions.
# Policies: 3 round-robin, 5 least-loaded, 2 greedy (old), 6 SED, 7 SED+shed, -1 old DQN, 9 DQN (ours), 8 DDQN (ours)
# Usage: bash scripts/06_eval.sh steady|dynamic [reps=3]
cd "$(dirname "$0")/.."
WHAT=$1; REPS=${2:-3}
POLICIES=${POLICIES:-"3 5 2 6 7 -1 9 8"}
case $WHAT in
  steady)   # total load = 20 streams x fps: 40, 80, 120, 150 FPS
    for r in $(seq 1 $REPS); do for fps in 2 4 6 7.5; do for p in $POLICIES; do
      n=$(python3 -c "print(int(20*$fps))")
      bash scripts/03_run.sh "pol_steady_p${p}_n${n}_r${r}" "$p" 20 70 "$fps" -no-failover
    done; done; done ;;
  dynamic)  # 100 FPS base load (20 x 5)
    for r in $(seq 1 $REPS); do for sc in capdrop netem burst; do for p in $POLICIES; do
      bash scripts/05_dynamic.sh "$sc" "$p" 20 5 "r$r"
    done; done; done ;;
esac
