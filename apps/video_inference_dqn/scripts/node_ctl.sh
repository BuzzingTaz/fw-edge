#!/usr/bin/env bash
# Runs ON a compute board. Usage: bash scripts/node_ctl.sh start|stop
cd "$(dirname "$0")/.."
source scripts/cluster.env
pkill -x compute_bin; pkill -f "edge-compute-yolo/main.py"; sleep 1
[ "${1:-start}" = stop ] && { echo "[$(hostname)] stopped"; exit 0; }
nohup $PYTHON compute/edge-compute-yolo/main.py --model "$PWD/$MODEL_ENGINE" --tcp-port 5000 --tracker-port 5005 > yolo.log 2>&1 &
sleep 8   # engine load
nohup ./compute_bin -port 9997 -udp-port 5000 -tracker-port 5005 > compute.log 2>&1 &
sleep 2
echo "[$(hostname)] metrics: $(curl -s -m 2 http://localhost:9996/metrics | head -c 250)"
grep -E "Power sensor|WARNING" compute.log
