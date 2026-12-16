#!/usr/bin/env bash
# Quick interference test: a second YOLO job on nvidia1 (fast board) from ~30 s to ~70 s.
# 120 FPS (20 streams x 6 FPS), 90 s per run, 6 policies.
cd "$(dirname "$0")/.."
source scripts/cluster.env
P=${PEERS[0]}
ssh "$P" 'DF=$(ls -d /sys/class/devfreq/*gpu* 2>/dev/null | head -1)
  HI=$(tr " " "\n" < $DF/available_frequencies | sort -n | tail -1)
  LO=$(tr " " "\n" < $DF/available_frequencies | sort -n | head -1)
  echo $HI | sudo -n tee $DF/max_freq >/dev/null; echo $LO | sudo -n tee $DF/min_freq >/dev/null
  echo "nvidia1 GPU clock reset: max $(cat $DF/max_freq)"; ls ~/drl/*.engine'
for p in 10 9 7 6 5 -1; do
  L="dyn_interf_q_p${p}_n20"
  [ -f "results/$L/summary.json" ] && { echo "skip $L"; continue; }
  echo "== $L"
  ( sleep 38; ssh "$P" 'ENG=$(ls ~/drl/*.engine | head -1); timeout 50 /usr/src/tensorrt/bin/trtexec --loadEngine=$ENG --duration=40 --noDataTransfers > /tmp/aset_interf.log 2>&1'
    echo "interference finished" ) &
  bash scripts/03_run.sh "$L" "$p" 20 90 6 -no-failover
  wait
  ssh "$P" "pkill -f 'trtexec --loadEngine'" >/dev/null 2>&1
done
echo "== QUICK INTERF DONE"
