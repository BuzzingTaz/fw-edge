#!/usr/bin/env bash
# Run on nvidia2. (Re)starts YOLO python + compute_bin on all 3 boards.
# Usage: bash scripts/02_start_nodes.sh [start|stop]
# Each compute_bin serves gRPC and also subscribes to its MQTT topic on the broker
# (scripts/10_broker.sh), so gRPC and MQTT runs need no restart in between.
cd "$(dirname "$0")/.."
source scripts/cluster.env
A=${1:-start}
BROKER=${MQTT_BROKER:-tcp://10.42.1.102:1884}
bash scripts/node_ctl.sh "$A" node1 "$BROKER"
i=2; for p in "${PEERS[@]}"; do ssh "$p" "cd $REPO_DIR/$APP_REL && bash scripts/node_ctl.sh $A node$i $BROKER"; i=$((i+1)); done
