#!/usr/bin/env bash
# Runs ON a board: builds the FP16 engine for THIS device if missing (engines are not portable).
cd "$(dirname "$0")/.."
source scripts/cluster.env
if [ -f "$MODEL_ENGINE" ]; then echo "[$(hostname)] $MODEL_ENGINE exists, skipping (delete it to rebuild)"; exit 0; fi
if [ ! -f "$MODEL_ONNX" ]; then
  echo "[$(hostname)] missing $APP_DIR/$MODEL_ONNX. Put the ONNX file there and run this again." >&2
  exit 1
fi
echo "[$(hostname)] building $MODEL_ENGINE (FP16) from $MODEL_ONNX ... takes a few minutes"
"$TRTEXEC" --onnx="$MODEL_ONNX" --saveEngine="$MODEL_ENGINE" --fp16 > trtexec_build.log 2>&1 || { tail -20 trtexec_build.log; exit 1; }
echo "[$(hostname)] $(grep -E 'GPU Compute Time' trtexec_build.log | tail -1)"
