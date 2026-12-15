#!/usr/bin/env bash
# Everything still to run on Dec 15, most important first, so a complete set exists early.
# Skips any run whose results folder already has a summary.json (safe to restart).
cd "$(dirname "$0")/.."
ALL="3 5 2 6 7 -1 9 8"
done_already() { [ -f "results/$1/summary.json" ]; }

dyn() {  # scenario tag policies...
  local sc=$1 tag=$2; shift 2
  for p in "$@"; do
    done_already "dyn_${sc}_${tag}_p${p}_n20" && { echo "skip dyn_${sc}_${tag}_p${p}"; continue; }
    bash scripts/05_dynamic.sh "$sc" "$p" 20 5 "$tag"
  done
}
steady() {  # rep policies...
  local r=$1; shift
  for fps in 2 4 6 7.5; do for p in "$@"; do
    n=$(python3 -c "print(int(20*$fps))")
    done_already "pol_steady_p${p}_n${n}_r${r}" && continue
    bash scripts/03_run.sh "pol_steady_p${p}_n${n}_r${r}" "$p" 20 70 "$fps" -no-failover
  done; done
}

echo "== A. network delay, rep 1 (all policies)";      dyn netem r1 $ALL 11 10
echo "== B. burst, rep 1";                              dyn burst r1 $ALL 11 10
echo "== C. two-level RL, capdrop rep 1";               dyn capdrop r1 11 10
echo "== D. two-level RL, steady loads x3";             for r in 1 2 3; do steady $r 11 10; done
if [ -d "$HOME/frames" ]; then
  echo "== E. real video, 100 FPS"
  for p in 9 11 7 6 2 -1; do
    done_already "realvideo_p${p}_n100" && continue
    JPEG_DIR=$HOME/frames bash scripts/03_run.sh "realvideo_p${p}_n100" "$p" 20 70 5 -no-failover
  done
fi
echo "== F. second repetition of every dynamic scenario"
for sc in capdrop netem burst; do dyn "$sc" r2 $ALL 11 10; done
echo "== ALL DONE"
