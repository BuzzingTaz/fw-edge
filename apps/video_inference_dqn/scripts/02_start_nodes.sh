#!/usr/bin/env bash
# Run on nvidia2. (Re)starts YOLO python + compute_bin on all 3 boards.
# Usage: bash scripts/02_start_nodes.sh [start|stop]
cd "$(dirname "$0")/.."
source scripts/cluster.env
A=${1:-start}
bash scripts/node_ctl.sh "$A"
for p in "${PEERS[@]}"; do ssh "$p" "cd $REPO_DIR/$APP_REL && bash scripts/node_ctl.sh $A"; done
