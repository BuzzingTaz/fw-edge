#!/usr/bin/env bash
# Power characterisation, about 20 minutes. Run on nvidia1 (node1) when no other experiment is running.
#   A) all services stopped               -> static power of each board
#   B) YOLO services running, no frames   -> idle power with the model loaded
#   C) one board at a time at 10/20/30/40 FPS (other boards idle) -> dynamic power vs load
# Results: results/power_char/ (A and B), results/pc_<board>_f<fps>/ (C).
# Then: python3 scripts/power_char.py results
cd "$(dirname "$0")/.."
source scripts/cluster.env
OUT=results/power_char; mkdir -p "$OUT"
TS='tegrastats --interval 500 | while read -r l; do echo "$(date +%s.%N) $l"; done'
record() {   # record <name> <seconds>: tegrastats on all boards
  bash -c "$TS" > "$OUT/$1_node1.log" 2>&1 &
  i=2; for p in "${PEERS[@]}"; do ssh "$p" "$TS" > "$OUT/$1_node$i.log" 2>&1 & i=$((i+1)); done
  sleep "$2"
  pkill -f "tegrastats --interval"; for p in "${PEERS[@]}"; do ssh "$p" 'pkill -f "tegrastats --interval"'; done
  sleep 2
}
echo "== A. everything stopped (static power)"
pkill -f scheduler_bin
bash scripts/02_start_nodes.sh stop
sleep 30; record off 60
echo "== B. services running, no frames"
bash scripts/02_start_nodes.sh start
sleep 45; record services_idle 60
echo "== C. one board at a time"
# pin policies: 0 = node1 (nvidia1), 1 = node2 (nvidia2), 4 = node3 (nvidia3)
for pair in "0:node1" "1:node2" "4:node3"; do
  pol=${pair%%:*}; nd=${pair##*:}
  for f in 10 20 30 40; do
    L="pc_${nd}_f${f}"
    [ -f "results/$L/summary.json" ] && { echo "skip $L"; continue; }
    echo "== $L"
    JPEG_DIR=${JPEG_DIR:-$HOME/frames} bash scripts/03_run.sh "$L" "$pol" 10 70 "$(python3 -c "print($f/10)")" -no-failover
  done
done
echo "== POWER CHARACTERISATION DONE"
