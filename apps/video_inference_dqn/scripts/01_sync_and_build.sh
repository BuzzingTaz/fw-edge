#!/usr/bin/env bash
# Run on the main board from apps/video_inference_dqn: bash scripts/01_sync_and_build.sh
# 1) builds the Go binaries once on nvidia2 (static, arm64 -> runs on every Orin),
# 2) rsyncs source + compute_bin to the peers (no .engine, no .git, no results),
# 3) builds a per-device FP16 TensorRT engine on every board.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/cluster.env
export PATH=$PATH:/usr/local/go/bin

echo "=== go build on nvidia2"
( cd "$MODULE_DIR" &&
  CGO_ENABLED=0 go build -o "$APP_DIR/compute_bin"   ./apps/video_inference_dqn/compute &&
  CGO_ENABLED=0 go build -o "$APP_DIR/scheduler_bin" ./apps/video_inference_dqn/scheduler &&
  CGO_ENABLED=0 go build -o "$APP_DIR/benchmark_bin" ./apps/video_inference_dqn/benchmark )
bash scripts/build_engine.sh

for p in "${PEERS[@]}"; do
  echo "=== sync -> $p"
  ssh "$p" "mkdir -p $REPO_DIR"
  rsync -az \
    --exclude='.git' --exclude='*.engine' --exclude='scheduler_bin' --exclude='benchmark_bin' \
    --exclude='*.exe' \
    --exclude='*.png' --exclude='*.csv' --exclude='*.log' --exclude='nats-data' --exclude='results' \
    --exclude='__pycache__' --exclude='.env' \
    "$MODULE_DIR/" "$p:$REPO_DIR/"
  ssh "$p" "cd $REPO_DIR/$APP_REL && bash scripts/build_engine.sh"
done
echo "All boards ready. Next: bash scripts/02_start_nodes.sh"
