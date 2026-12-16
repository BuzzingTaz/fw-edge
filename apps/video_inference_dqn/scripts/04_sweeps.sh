#!/usr/bin/env bash
# Core sweeps. Run on nvidia1 (node1). Each run ~100 s + restart overhead.
# Usage: bash scripts/04_sweeps.sh <char|policy|thermal> [tag]
cd "$(dirname "$0")/.."
WHAT=$1; TAG=${2:-$(date +%m%d_%H%M)}
case $WHAT in
  char)   # single-node capacity curve on node2 (a clean peer: no scheduler/client on it).
          # Set node2's power mode first, and put the mode in TAG, e.g. 15W or 7W.
    for n in 1 2 4 8 12 16 20; do bash scripts/03_run.sh "char_${TAG}_n${n}" 1 $n 70 30 -no-failover; done ;;
  policy) # policy comparison at several loads, 3 repetitions
    for rep in 1 2 3; do
      for n in 4 8 12 16 20 24; do
        for pol in 3 5 2 -1 -2; do
          bash scripts/03_run.sh "pol_${TAG}_p${pol}_n${n}_r${rep}" $pol $n 70 30 -no-failover
        done
      done
    done ;;
  thermal) # 25-minute sustained run pinned to node2
    bash scripts/03_run.sh "thermal_${TAG}" 1 8 1500 30 -no-failover ;;
esac
