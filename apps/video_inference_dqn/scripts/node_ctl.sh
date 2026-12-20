#!/usr/bin/env bash
# Runs ON a compute board. Usage: bash scripts/node_ctl.sh start|stop [node-id] [mqtt-broker]
#   node-id (node1|node2|node3) and mqtt-broker (e.g. tcp://10.42.1.101:1884) enable the MQTT
#   transport in addition to gRPC; the scheduler's -transport flag decides which one is used.
cd "$(dirname "$0")/.."
source scripts/cluster.env
pkill -x compute_bin; pkill -f "edge-compute-yolo/main.py"; sleep 1
[ "${1:-start}" = stop ] && { echo "[$(hostname)] stopped"; exit 0; }
nohup $PYTHON compute/edge-compute-yolo/main.py --model "$PWD/$MODEL_ENGINE" --tcp-port 5000 --tracker-port 5005 > yolo.log 2>&1 &
sleep 8   # engine load
MQTTFLAGS=""
[ -n "${2:-}" ] && [ -n "${3:-}" ] && MQTTFLAGS="-node-id $2 -mqtt-broker $3"
nohup ./compute_bin -port 9997 -udp-port 5000 -tracker-port 5005 $MQTTFLAGS > compute.log 2>&1 &
sleep 2
echo "[$(hostname)] compute listening: $(ss -tlnH 'sport = :9997' 2>/dev/null || echo unknown)"
grep -E "listening|WARNING|MQTT" compute.log
