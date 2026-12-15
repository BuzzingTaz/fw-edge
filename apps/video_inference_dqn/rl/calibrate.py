#!/usr/bin/env python3
"""Build the simulator profile (rl/profile.json) from single-node calibration runs.

Each results/calib_p<policy>_<load>fps/ folder holds frame_stages.csv for one
board running alone. Policy -> board: 0 -> node1, 1 -> node2, 4 -> node3.

    python3 rl/calibrate.py results --slo-ms 100 --out rl/profile.json

Per node:
  service time  = YOLO time (S6). JPEG decode runs in Python's separate reader
                  thread (pipelined), so it shows up in S4, not in service time.
  pre_ms        = 10th percentile of (S2 + S3 + S4): scheduler -> Python for a
                  frame that does not wait behind others in the reader thread
  post_ms       = median(S7 + S8)        Python -> scheduler
  energy_mj     = (busy power - idle power) / frames per second, from tegrastats
"""
import argparse
import csv
import glob
import json
import os
import re
import statistics as st

VDD = re.compile(r"VDD_IN (\d+)mW")
NODE_IDX = {"node1": 1, "node2": 2, "node3": 3}


def mean_power(path):
    v = []
    for line in open(path, errors="ignore"):
        m = VDD.search(line)
        if m:
            v.append(int(m.group(1)) / 1000.0)
    v = v[len(v) // 5:]  # skip warm-up
    return st.mean(v) if v else None

POLICY_NODE = {"0": "node1", "1": "node2", "4": "node3"}


def load_frames(path, warmup_s=10):
    rows = [r for r in csv.DictReader(open(path)) if float(r.get("e2e_ms") or 0) > 0]
    if not rows:
        return []
    t0 = min(int(r["result_ms"]) for r in rows)
    return [r for r in rows if int(r["result_ms"]) >= t0 + warmup_s * 1000]


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p / 100.0 * (len(v) - 1)))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results", nargs="?", default="results")
    ap.add_argument("--slo-ms", type=float, default=100.0)
    ap.add_argument("--max-inflight", type=int, default=32)
    ap.add_argument("--out", default="rl/profile.json")
    args = ap.parse_args()

    per_node, energy, idle_w = {}, {}, []

    def dur_s(rows):
        return (max(int(r["result_ms"]) for r in rows) - min(int(r["result_ms"]) for r in rows)) / 1000.0

    for d in sorted(glob.glob(os.path.join(args.results, "calib_p*_*fps"))):
        m = re.search(r"calib_p(\d+)_(\d+)fps", d)
        f = os.path.join(d, "frame_stages.csv")
        if not m or not os.path.exists(f):
            continue
        node = POLICY_NODE.get(m.group(1))
        load = int(m.group(2))
        rows = [r for r in load_frames(f) if r["node"] == node]
        if not rows:
            print(f"skip {d}: no frames on {node}")
            continue
        per_node.setdefault(node, {})[load] = rows
        served = len(rows) / max(dur_s(rows), 1)
        pw = {i: mean_power(os.path.join(d, f"tegra_node{i}.log")) for i in (1, 2, 3)
              if os.path.exists(os.path.join(d, f"tegra_node{i}.log"))}
        act = NODE_IDX[node]
        if act in pw and pw[act] is not None:
            idle = st.mean(w for i, w in pw.items() if i != act and w is not None)
            energy.setdefault(node, []).append(1000.0 * (pw[act] - idle) / served)
            idle_w.append(idle)
        dur = (max(int(r["result_ms"]) for r in rows) - min(int(r["result_ms"]) for r in rows)) / 1000.0
        s6 = [float(r["s6"]) for r in rows]
        s5 = [float(r["s5"]) for r in rows]
        e2e = [float(r["e2e_ms"]) for r in rows]
        print(f"{node} @ {load:3d} FPS offered: {len(rows)/max(dur,1):5.1f} FPS served, "
              f"S6 mean {st.mean(s6):5.1f} ms, S5 p10/p50 {pct(s5,10):5.1f}/{pct(s5,50):6.1f} ms, "
              f"e2e p50/p95 {pct(e2e,50):6.1f}/{pct(e2e,95):6.1f} ms")

    nodes = []
    for node in ("node1", "node2", "node3"):
        if node not in per_node:
            raise SystemExit(f"no calibration data for {node}")
        light = per_node[node][min(per_node[node])]
        allrows = [r for rows in per_node[node].values() for r in rows]
        s6 = [float(r["s6"]) for r in allrows]
        pre = pct([float(r["s2"]) + float(r["s3"]) + float(r["s4"]) for r in light], 10)
        post = st.median(float(r["s7"]) + float(r["s8"]) for r in light)
        svc = st.mean(s6)
        cv = st.pstdev(s6) / max(svc, 1e-6)
        e_mj = st.mean(energy[node]) if node in energy else 40.0
        nodes.append({"name": node, "svc_ms": round(svc, 2), "svc_cv": round(max(cv, 0.08), 3),
                      "decode_ms": 0.0, "pre_ms": round(max(pre, 0.5), 2), "post_ms": round(post, 2),
                      "energy_mj": round(e_mj, 1)})

    profile = {"slo_ms": args.slo_ms, "max_inflight": args.max_inflight, "nodes": nodes,
               "idle_w_per_node": round(st.mean(idle_w), 2) if idle_w else None,
               "source": sorted(glob.glob(os.path.join(args.results, "calib_p*_*fps")))}
    with open(args.out, "w") as f:
        json.dump(profile, f, indent=2)
    print("\n" + json.dumps({k: v for k, v in profile.items() if k != "source"}, indent=2))
    cap = sum(1000.0 / n["svc_ms"] for n in nodes)
    print(f"\nestimated cluster capacity: {cap:.0f} FPS  -> wrote {args.out}")


if __name__ == "__main__":
    main()
