#!/usr/bin/env bash
cd "$(dirname "$0")/.."
source scripts/cluster.env
OUT=results/gpu_max; mkdir -p "$OUT"
TS='tegrastats --interval 500 | while read -r l; do echo "$(date +%s.%N) $l"; done'
TRT=/usr/src/tensorrt/bin/trtexec
run() {
  if [ "$2" = local ]; then
    bash -c "$TS" > "$OUT/$1.log" 2>&1 &
    sleep 5; $TRT --loadEngine="$3" --duration=60 > "$OUT/$1_trtexec.txt" 2>&1
    sleep 3; pkill -f "tegrastats --interval"
  else
    ssh "$2" "$TS" > "$OUT/$1.log" 2>&1 &
    sleep 5; ssh "$2" "$TRT --loadEngine=$3 --duration=60" > "$OUT/$1_trtexec.txt" 2>&1
    sleep 3; ssh "$2" 'pkill -f "tegrastats --interval"'
  fi
  sleep 15
}
run nvidia2 local "$PWD/$MODEL_ENGINE"
run nvidia1 "${PEERS[0]}" "\$HOME/$REPO_DIR/$APP_REL/$MODEL_ENGINE"
run nvidia3 "${PEERS[1]}" "\$HOME/$REPO_DIR/$APP_REL/$MODEL_ENGINE"
python3 - "$OUT" <<'PY'
import re, sys, os
from statistics import mean
d = sys.argv[1]
for b in ("nvidia2", "nvidia1", "nvidia3"):
    p = os.path.join(d, b + ".log")
    if not os.path.exists(p):
        continue
    W, G, T = [], [], []
    for l in open(p, errors="ignore"):
        m = re.search(r"VDD_IN (\d+)mW", l); g = re.search(r"GR3D_FREQ (\d+)%", l); t = re.search(r"gpu@([\d.]+)C", l)
        if m and g:
            W.append(int(m.group(1)) / 1000); G.append(int(g.group(1)))
            if t: T.append(float(t.group(1)))
    busy = [(w, g) for w, g in zip(W, G) if g >= 50]
    if busy:
        tput = re.findall(r"Throughput: ([\d.]+) qps", open(os.path.join(d, b + "_trtexec.txt"), errors="ignore").read())
        print("%-8s  max-GPU power %.2f W   GPU util %.0f%%   peak GPU temp %.1f C   TensorRT throughput %s inferences/s"
              % (b, mean(w for w, _ in busy), mean(g for _, g in busy), max(T) if T else float("nan"), tput[-1] if tput else "?"))
PY
