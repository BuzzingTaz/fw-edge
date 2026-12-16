#!/usr/bin/env python3
"""What the scheduler decided, second by second (works for every policy that logs decisions.csv).

    cd results/<run> && python3 ../../scripts/plot_decisions.py

Top: share of frames sent to each node (and skipped) per second.
Bottom: what the agent saw - each node's frames in flight and recent YOLO time.
Shaded band: the dynamic event window (t = 45..105 s in scripts/05_dynamic.sh) for dyn_* runs.
"""
import csv
import os
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

COLORS = ["#257de0", "#f47230", "#00b894", "#8c8c8c"]


def main():
    if not os.path.exists("decisions.csv"):
        raise SystemExit("no decisions.csv here (run made with an older scheduler?)")
    rows = list(csv.DictReader(open("decisions.csv")))
    if not rows:
        raise SystemExit("decisions.csv is empty")
    n_feat = len([c for c in rows[0] if c.startswith("f") and c[1:].isdigit()])
    n_nodes = (n_feat - 1) // 5
    t0 = int(rows[0]["decision_ms"])

    per_sec = defaultdict(lambda: [0] * (n_nodes + 1))
    inflight = defaultdict(lambda: [[] for _ in range(n_nodes)])
    svc = defaultdict(lambda: [[] for _ in range(n_nodes)])
    for r in rows:
        sec = (int(r["decision_ms"]) - t0) // 1000
        a = int(r["action"])
        out = int(r["outcome"])
        per_sec[sec][n_nodes if out != 0 else min(a, n_nodes)] += 1
        for i in range(n_nodes):
            inflight[sec][i].append(float(r[f"f{5*i}"]) * 32.0)     # in-flight (feature * 32)
            svc[sec][i].append(float(r[f"f{5*i+1}"]) * 50.0)         # YOLO EWMA ms (feature * 50)

    secs = sorted(per_sec)
    tot = [max(1, sum(per_sec[s])) for s in secs]
    BOARD = {0: "node1 (nvidia2, 15W)", 1: "node2 (nvidia1, MAXN)", 2: "node3 (nvidia3, 15W)"}
    labels = [BOARD.get(i, f"node{i+1}") for i in range(n_nodes)] + ["skipped/dropped"]

    # Two-level runs: which policy the agent had selected, per second (from scheduler_metrics.csv)
    meta = None
    if os.path.exists("model.json") and os.path.exists("scheduler_metrics.csv"):
        import json
        m = json.load(open("model.json"))
        if m.get("type") == "meta":
            sm = [r for r in csv.DictReader(open("scheduler_metrics.csv")) if float(r.get("fps") or 0) > 0]
            meta = (m["sub_policies"], [int(float(r["selected_policy"])) for r in sm])

    nrow = 4 if meta else 3
    fig, axs = plt.subplots(nrow, 1, figsize=(8, 7 if nrow == 3 else 8.6), sharex=True)
    a1, a2, a3 = axs[0], axs[1], axs[2]
    bottom = [0.0] * len(secs)
    for k in range(n_nodes + 1):
        vals = [100.0 * per_sec[s][k] / t for s, t in zip(secs, tot)]
        a1.bar(secs, vals, bottom=bottom, width=1.0, color=COLORS[k % 4], label=labels[k], linewidth=0)
        bottom = [b + v for b, v in zip(bottom, vals)]
    a1.set_ylabel("Frames sent (%)")
    a1.set_ylim(0, 100)
    a1.legend(ncol=4, fontsize=7, loc="lower center", bbox_to_anchor=(0.5, 1.0), frameon=False)

    for i in range(n_nodes):
        a2.plot(secs, [sum(inflight[s][i]) / max(1, len(inflight[s][i])) for s in secs],
                color=COLORS[i], label=f"node{i+1}")
        a3.plot(secs, [sum(svc[s][i]) / max(1, len(svc[s][i])) for s in secs], color=COLORS[i])
    a2.set_ylabel("Frames in flight")
    a3.set_ylabel("Observed YOLO time (ms)")
    a3.set_xlabel("Time since start (s)")

    if meta:
        names, sel = meta
        a4 = axs[3]
        pretty = {"least_loaded": "Least-loaded", "sed": "SED", "sed_shed": "SED+skip", "energy_first": "Energy-first",
                  "power_balanced": "Power-balanced"}
        a4.step(range(len(sel)), sel, where="post", color="#6a4ce2", lw=1.5)
        a4.set_yticks(range(len(names)))
        a4.set_yticklabels([f"P{i} {pretty.get(n, n)}" for i, n in enumerate(names)], fontsize=8)
        a4.set_ylim(-0.5, len(names) - 0.5)
        a4.set_ylabel("Policy chosen")
        a3.set_xlabel("")
        a4.set_xlabel("Time since start (s)")

    run = os.path.basename(os.getcwd())
    if run.startswith("dyn_"):
        # events fire 45 s after 05_dynamic.sh starts; the first frame goes out ~8 s later
        wins = [(37, 67), (97, 127)] if "_burst_" in run else [(37, 97)]
        for ax in axs:
            for a, b in wins:
                ax.axvspan(a, b, color="#000000", alpha=0.07, lw=0)
        fig.suptitle(f"{run}   (shaded: event active)", fontsize=10)
    else:
        fig.suptitle(run, fontsize=10)
    for ax in axs:
        ax.grid(True, color="#e6e6e6", lw=0.5)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig.savefig("decisions_over_time.png", dpi=150)
    print("saved decisions_over_time.png")


if __name__ == "__main__":
    main()
