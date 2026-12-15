#!/usr/bin/env bash
# Dynamic scenarios on node2 (= nvidia1, the fast MAXN_SUPER board):
#   capdrop : nvidia1's GPU clock is capped at ~40% of its maximum at t=45 s, restored at t=105 s
#             (live via devfreq; nvpmodel needs a reboot on these boards, so it can't be used mid-run)
#   netem   : +35 ms on every result returning from nvidia1 (node2), t=45..105 s
#             (emulated in the scheduler; the Jetson kernel has no netem module)
#   burst   : extra streams (double the base load) during t=45..75 s and t=105..135 s
# Needs passwordless sudo for tee (GPU clock cap) and tc on nvidia1:
#   echo "$USER ALL=(root) NOPASSWD: /usr/sbin/nvpmodel, /usr/sbin/tc, /usr/bin/tee" | sudo tee /etc/sudoers.d/bench
#
# Usage: bash scripts/05_dynamic.sh <capdrop|netem|burst> <policy> <streams> <fps_per_stream> <tag>
#   e.g. bash scripts/05_dynamic.sh capdrop 8 20 5 r1      (RL, 20 streams x 5 FPS = 100 FPS)
cd "$(dirname "$0")/.."
source scripts/cluster.env
SC=$1; POL=$2; N=$3; FPS=$4; TAG=$5
P=${PEERS[0]}                      # nvidia1@10.42.1.101
PIP=${P#*@}
CAP_FRAC=${CAP_FRAC:-0.4}          # GPU max clock during the slowdown, as a fraction of its normal max

# Remote helper: cap or restore the GPU max clock through devfreq
GPU_CAP='DF=$(ls -d /sys/class/devfreq/*gpu* /sys/class/devfreq/*ga10b* 2>/dev/null | head -1)
[ -z "$DF" ] && { echo "no GPU devfreq node"; exit 1; }
if [ "$1" = cap ]; then
  cat $DF/max_freq > /tmp/gpu_max_orig; cat $DF/min_freq > /tmp/gpu_min_orig
  TOP=$(tr " " "\n" < $DF/available_frequencies | sort -n | tail -1)
  TGT=$(tr " " "\n" < $DF/available_frequencies | sort -n | awk -v t=$(awk -v a=$TOP -v f=$2 "BEGIN{print a*f}") "\$1<=t{x=\$1} END{print x}")
  echo $TGT | sudo -n tee $DF/min_freq > /dev/null 2>&1
  echo $TGT | sudo -n tee $DF/max_freq > /dev/null
  echo "GPU capped at $TGT (max $TOP)"
else
  echo $(cat /tmp/gpu_max_orig) | sudo -n tee $DF/max_freq > /dev/null
  echo $(cat /tmp/gpu_min_orig) | sudo -n tee $DF/min_freq > /dev/null
  echo "GPU restored to $(cat $DF/max_freq)"
fi'
LABEL="dyn_${SC}_${TAG}_p${POL}_n${N}"
EXTRA="-no-failover"

case $SC in
  capdrop)
    ( sleep 45;  ssh "$P" "bash -s cap $CAP_FRAC" <<< "$GPU_CAP"
      sleep 60;  ssh "$P" "bash -s restore" <<< "$GPU_CAP" ) &
    bash scripts/03_run.sh "$LABEL" "$POL" "$N" 150 "$FPS" $EXTRA
    ssh "$P" "bash -s restore" <<< "$GPU_CAP" > /dev/null 2>&1 ;;
  netem)
    # nvidia1's kernel has no netem module, so the delay is emulated in the scheduler:
    # results from node2 (nvidia1) are held for DELAY_MS before being processed.
    DELAY_MS=${DELAY_MS:-35}
    rm -f /tmp/aset_delay_node2_ms
    ( sleep 45;  echo "$DELAY_MS" > /tmp/aset_delay_node2_ms; echo "delay node2 +${DELAY_MS} ms"
      sleep 60;  rm -f /tmp/aset_delay_node2_ms; echo "delay node2 removed" ) &
    bash scripts/03_run.sh "$LABEL" "$POL" "$N" 150 "$FPS" $EXTRA
    rm -f /tmp/aset_delay_node2_ms ;;
  burst)
    sed 's/stream-/burst-/g' benchmark_config.json > /tmp/burst_config.json
    ( sleep 45;  ./benchmark_bin -config /tmp/burst_config.json -streams "$N" -fps "$FPS" -duration 30 -warmup 0 > /dev/null 2>&1
      sleep 30;  ./benchmark_bin -config /tmp/burst_config.json -streams "$N" -fps "$FPS" -duration 30 -warmup 0 > /dev/null 2>&1 ) &
    bash scripts/03_run.sh "$LABEL" "$POL" "$N" 150 "$FPS" $EXTRA ;;
  *) echo "unknown scenario $SC"; exit 1 ;;
esac
wait
echo "$LABEL done"
