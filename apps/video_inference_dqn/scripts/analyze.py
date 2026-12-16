#!/usr/bin/env python3
"""Aggregate every results/<label>/ run into results/summary.csv and draw IEEE figures.

Usage (on nvidia1 or your laptop after copying results/):
    python3 scripts/analyze.py [results_dir]

Per run it reads:
  summary.json        - benchmark p50/p95/p99, goodput, loss (frames sent after warmup)
  frames.csv          - per-frame e2e latency (for SLO attainment at several thresholds)
  tegra_node*.log     - timestamped tegrastats: VDD_IN power and GPU temperature
  scheduler_metrics.csv - per-second 9-stage breakdown, decision overhead, node frame counts
Energy/frame = sum over boards of mean VDD_IN (W) x measurement window (s) / frames received.
"""
import csv, glob, json, os, re, sys
from collections import defaultdict
from statistics import mean, pstdev

RES = sys.argv[1] if len(sys.argv) > 1 else "results"
SLOS = [50, 100, 200]  # ms; change to your SLO choices
STAGES = ["s1_client_to_sched_ms", "s2_sched_decision_ms", "s3_sched_to_compute_ms",
          "s4_compute_to_python_ms", "s5_python_decode_ms", "s6_yolo_inference_ms",
          "s7_python_to_compute_ms", "s8_compute_to_sched_ms", "s9_sched_to_frontend_ms"]
POLICY_NAMES = {"0": "Pin N1", "1": "Pin N2", "4": "Pin N3", "2": "Previous greedy", "3": "Round-robin",
                "5": "Least-loaded", "-1": "Previous DQN", "-2": "Previous DDQN",
                "6": "SED", "7": "SED+skip", "8": "New RL (DDQN)", "9": "New RL (DQN)",
                "10": "New two-level RL (DDQN)", "11": "New two-level RL (DQN)",
                "12": "Power-balanced", "13": "Power-aware RL (DDQN)", "14": "Power-aware RL (DQN)"}

VDD = re.compile(r"VDD_IN (\d+)mW")
GPUT = re.compile(r"gpu@([\d.]+)C", re.I)


def parse_label(label):
    d = {"label": label}
    m = re.search(r"_p(-?\d+)_", label)
    d["policy"] = m.group(1) if m else ""
    m = re.search(r"_n(\d+)", label)
    d["streams"] = int(m.group(1)) if m else ""
    m = re.search(r"_r(\d+)$", label)
    d["rep"] = int(m.group(1)) if m else 1
    d["kind"] = label.split("_")[0]
    return d


def tegra(path, t0, t1):
    p, t = [], []
    if not os.path.exists(path):
        return None, None
    for line in open(path, errors="ignore"):
        parts = line.split(" ", 1)
        try:
            ts = float(parts[0])
        except ValueError:
            continue
        if not (t0 <= ts <= t1):
            continue
        m = VDD.search(line)
        if m:
            p.append(int(m.group(1)) / 1000.0)
        m = GPUT.search(line)
        if m:
            t.append(float(m.group(1)))
    return (mean(p) if p else None), (max(t) if t else None)


def one_run(d):
    row = parse_label(os.path.basename(d))
    sj = os.path.join(d, "summary.json")
    if not os.path.exists(sj):
        return None
    s = json.load(open(sj))
    row.update({k: s.get(k) for k in ["p50_ms", "p95_ms", "p99_ms", "goodput_fps", "loss_pct",
                                      "sent_in_window", "recv_in_window"]})
    # SLO attainment counts lost frames as misses
    lat, t0, t1 = [], None, None
    fp = os.path.join(d, "frames.csv")
    if os.path.exists(fp):
        for r in csv.DictReader(open(fp)):
            if r["in_window"] == "true":
                lat.append(int(r["e2e_ms"]))
                ts = int(r["send_ms"]) / 1000.0
                t0 = ts if t0 is None else min(t0, ts)
                t1 = ts if t1 is None else max(t1, ts)
    sent = max(s.get("sent_in_window") or 0, 1)
    for slo in SLOS:
        row[f"slo{slo}_pct"] = 100.0 * sum(1 for x in lat if x <= slo) / sent
    # Energy
    total_w, ok = 0.0, True
    for i in (1, 2, 3):
        w, tmax = tegra(os.path.join(d, f"tegra_node{i}.log"), t0 or 0, t1 or 1e12)
        row[f"node{i}_W"] = w
        row[f"node{i}_gpu_tmax_C"] = tmax
        if w is None:
            ok = False
        else:
            total_w += w
    win = (t1 - t0) if (t0 and t1) else None
    row["cluster_W"] = total_w if ok else None
    _bw = [row.get(f"node{i}_W") for i in (1, 2, 3)]
    row["max_board_W"] = max(_bw) if all(v is not None for v in _bw) else None
    row["J_per_frame"] = (total_w * win / len(lat)) if (ok and win and lat) else None
    # Scheduler CSV: stages (rows with traffic), decision overhead, frame split
    sm = os.path.join(d, "scheduler_metrics.csv")
    if os.path.exists(sm):
        rows = [r for r in csv.DictReader(open(sm)) if float(r.get("fps") or 0) > 0]
        for st in STAGES:
            v = [float(r[st]) for r in rows if r.get(st)]
            row[st] = mean(v) if v else None
        for k in ["scheduler_decision_ms", "dqn_inference_ms"]:
            v = [float(r[k]) for r in rows if r.get(k)]
            row[k] = mean(v) if v else None
        if rows:
            last = rows[-1]
            tot = sum(float(last[f"node{i}_frames"]) for i in (1, 2, 3)) or 1
            for i in (1, 2, 3):
                row[f"node{i}_share_pct"] = 100.0 * float(last[f"node{i}_frames"]) / tot
            row["sched_dropped"] = last.get("dropped_frames")
    return row


def main():
    runs = [r for r in (one_run(d) for d in sorted(glob.glob(os.path.join(RES, "*")))
                        if os.path.isdir(d)) if r]
    if not runs:
        print("no runs found in", RES)
        return
    keys = []
    for r in runs:
        for k in r:
            if k not in keys:
                keys.append(k)
    out = os.path.join(RES, "summary.csv")
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(runs)
    print(f"wrote {out} ({len(runs)} runs)")
    figures(runs)


# ---------------------------------------------------------------- figures
def figures(runs):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib missing: pip install matplotlib  (summary.csv is written)")
        return
    plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.titlesize": 8,
                         "axes.labelsize": 8, "legend.fontsize": 7, "xtick.labelsize": 7,
                         "ytick.labelsize": 7, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.grid": True, "grid.color": "#e6e6e6",
                         "grid.linewidth": 0.5, "lines.linewidth": 1.5, "savefig.bbox": "tight"})
    COL = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]
    MK = ["o", "s", "^", "D", "v", "P", "X"]
    HATCH = ["", "///", "...", "xxx", "\\\\\\", "++", "oo"]
    W1 = 3.5  # IEEE single column (in)
    figdir = os.path.join(RES, "figures")
    os.makedirs(figdir, exist_ok=True)

    def agg(rs, key):
        v = [r[key] for r in rs if r.get(key) is not None]
        return (mean(v), pstdev(v) if len(v) > 1 else 0.0) if v else (None, None)

    # Fig A: policy comparison - SLO attainment, p95 and energy vs load (mean +/- sd over reps)
    # Fixed style per policy: ours bold, strong baselines in colour, previous system in grey.
    STYLE = {
        "8": dict(color="#6a4ce2", marker="D", ls="-", lw=2.4, z=10),   # DDQN (ours)
        "9": dict(color="#f47230", marker="o", ls="-", lw=2.4, z=11),   # DQN (ours)
        "10": dict(color="#6a4ce2", marker="d", ls="--", lw=2.4, z=12),  # two-level DDQN (ours)
        "11": dict(color="#f47230", marker="h", ls="--", lw=2.4, z=13),  # two-level DQN (ours)
        "7": dict(color="#00b894", marker="v", ls="-", lw=1.3, z=5),    # SED+skip
        "6": dict(color="#257de0", marker="s", ls="-", lw=1.3, z=5),    # SED
        "5": dict(color="#f2a600", marker="^", ls="-", lw=1.3, z=5),    # least-loaded
        "3": dict(color="#ee7fac", marker="P", ls="-", lw=1.3, z=4),    # round-robin
        "2": dict(color="#8c8c8c", marker="x", ls="--", lw=1.3, z=3),   # greedy (old)
        "-1": dict(color="#4d4d4d", marker="X", ls=":", lw=1.5, z=3),   # old DQN
        "-2": dict(color="#4d4d4d", marker="*", ls=":", lw=1.5, z=3),
        "12": dict(color="#2f9e44", marker="<", ls="-", lw=1.3, z=5),    # power-balanced
        "13": dict(color="#3d2a99", marker="d", ls="-.", lw=2.4, z=14),  # power-aware DDQN
        "14": dict(color="#c4501b", marker="h", ls="-.", lw=2.4, z=14),  # power-aware DQN
    }
    pol = [r for r in runs if r["kind"] == "pol" and r["streams"] != ""]
    if pol:
        order = [p for p in ["-1", "2", "3", "5", "6", "7", "9", "8", "11", "10", "12", "14", "13"] if any(r["policy"] == p for r in pol)]
        for metric, ylabel, fname, logy in [(f"slo{SLOS[1]}_pct", f"Frames within {SLOS[1]} ms (%)", "policy_slo", False),
                                            ("p95_ms", "p95 end-to-end latency (ms)", "policy_p95", True),
                                            ("J_per_frame", "Energy per delivered frame (J)", "policy_energy", False)]:
            fig, ax = plt.subplots(figsize=(W1, 2.4))
            for p in order:
                st_ = STYLE.get(p, dict(color="#999999", marker="o", ls="-", lw=1, z=1))
                xs = sorted({r["streams"] for r in pol if r["policy"] == p})
                pts = []
                for x in xs:
                    m, sd = agg([r for r in pol if r["policy"] == p and r["streams"] == x], metric)
                    if m is not None:
                        pts.append((x, m, sd))
                if not pts:
                    continue
                x, m, sd = zip(*pts)
                if metric.startswith("slo"):
                    lo = [min(sd_i, m_i) for m_i, sd_i in zip(m, sd)]
                    hi = [min(sd_i, 100 - m_i) for m_i, sd_i in zip(m, sd)]
                    yerr = [lo, hi]
                else:
                    yerr = sd
                ax.errorbar(x, m, yerr=yerr, color=st_["color"], marker=st_["marker"], ls=st_["ls"],
                            lw=st_["lw"], markersize=4, capsize=2, zorder=st_["z"], label=POLICY_NAMES.get(p, p))
            ax.set_xlabel("Offered load (FPS, 20 streams)")
            ax.set_ylabel(ylabel)
            if logy:
                from matplotlib.ticker import FixedLocator, NullLocator, ScalarFormatter
                ax.set_yscale("log")
                ax.yaxis.set_major_locator(FixedLocator([20, 30, 50, 100, 200, 300, 500, 1000]))
                ax.yaxis.set_minor_locator(NullLocator())
                ax.yaxis.set_major_formatter(ScalarFormatter())
            if metric.startswith("slo"):
                ax.set_ylim(0, 103)
            ax.legend(frameon=False, ncol=4, loc="lower center", bbox_to_anchor=(0.5, 1.0), fontsize=6)
            fig.savefig(os.path.join(figdir, fname + ".pdf"))
            fig.savefig(os.path.join(figdir, fname + ".png"), dpi=200)
            plt.close(fig)

    # Fig B: characterization - latency percentiles vs streams, one line set per tag (power mode)
    ch = [r for r in runs if r["kind"] == "char" and r["streams"] != ""]
    if ch:
        tags = sorted({"_".join(r["label"].split("_")[1:-1]) for r in ch})
        fig, ax = plt.subplots(figsize=(W1, 2.2))
        for i, t in enumerate(tags):
            rs = sorted([r for r in ch if r["label"].startswith(f"char_{t}_n")], key=lambda r: r["streams"])
            ax.plot([r["streams"] for r in rs], [r["p95_ms"] for r in rs], color=COL[i % 7],
                    marker=MK[i % 7], markersize=4, label=f"{t} p95")
            ax.plot([r["streams"] for r in rs], [r["p50_ms"] for r in rs], color=COL[i % 7],
                    linestyle="--", linewidth=1, label=f"{t} p50")
        ax.set_xlabel("Concurrent streams on one Orin Nano")
        ax.set_ylabel("End-to-end latency (ms)")
        ax.set_yscale("log")
        ax.legend(frameon=False, ncol=4, loc="lower center", bbox_to_anchor=(0.5, 1.0))
        fig.savefig(os.path.join(figdir, "char_latency.pdf"))
        fig.savefig(os.path.join(figdir, "char_latency.png"), dpi=200)
        plt.close(fig)

    # Fig C: stacked stage breakdown, lightest and heaviest characterization run per tag
    groups = [("Network", ["s1_client_to_sched_ms", "s3_sched_to_compute_ms",
                           "s8_compute_to_sched_ms", "s9_sched_to_frontend_ms"]),
              ("Decision", ["s2_sched_decision_ms"]),
              ("Go-Python IPC", ["s4_compute_to_python_ms", "s7_python_to_compute_ms"]),
              ("Decode + queue wait", ["s5_python_decode_ms"]),
              ("YOLO inference", ["s6_yolo_inference_ms"])]
    sel = []
    for t in sorted({"_".join(r["label"].split("_")[1:-1]) for r in ch}):
        rs = sorted([r for r in ch if r["label"].startswith(f"char_{t}_n")], key=lambda r: r["streams"])
        if rs:
            sel += [(f"{t}\n{rs[0]['streams']} str", rs[0]), (f"{t}\n{rs[-1]['streams']} str", rs[-1])]
    if sel:
        fig, ax = plt.subplots(figsize=(W1, 2.3))
        bottom = [0.0] * len(sel)
        for gi, (g, cols) in enumerate(groups):
            vals = [sum((r.get(c) or 0) for c in cols) for _, r in sel]
            ax.bar(range(len(sel)), vals, bottom=bottom, color=COL[gi], hatch=HATCH[gi],
                   edgecolor="white", linewidth=1, width=0.6, label=g)
            bottom = [b + v for b, v in zip(bottom, vals)]
        ax.set_xticks(range(len(sel)))
        ax.set_xticklabels([s for s, _ in sel])
        ax.set_ylabel("Mean latency (ms)")
        ax.legend(frameon=False, ncol=3, loc="lower center", bbox_to_anchor=(0.5, 1.0))
        fig.savefig(os.path.join(figdir, "stage_breakdown.pdf"))
        fig.savefig(os.path.join(figdir, "stage_breakdown.png"), dpi=200)
        plt.close(fig)

    # Fig D: thermal drift - rolling p95 and GPU temperature (two panels, shared x; no dual axis)
    for r in [r for r in runs if r["kind"] == "thermal"]:
        d = os.path.join(RES, r["label"])
        fr = [x for x in csv.DictReader(open(os.path.join(d, "frames.csv")))]
        if not fr:
            continue
        t0 = int(fr[0]["send_ms"])
        buckets = defaultdict(list)
        for x in fr:
            buckets[(int(x["send_ms"]) - t0) // 30000].append(int(x["e2e_ms"]))
        xs = sorted(buckets)
        p95 = [sorted(buckets[b])[int(0.95 * (len(buckets[b]) - 1))] for b in xs]
        tt, tc = [], []
        for line in open(os.path.join(d, "tegra_node2.log"), errors="ignore"):
            m = GPUT.search(line)
            try:
                ts = float(line.split(" ", 1)[0])
            except ValueError:
                continue
            if m:
                tt.append((ts - t0 / 1000.0) / 60.0)
                tc.append(float(m.group(1)))
        fig, (a1, a2) = plt.subplots(2, 1, figsize=(W1, 2.8), sharex=True)
        a1.plot([b * 0.5 for b in xs], p95, color=COL[0], marker="o", markersize=3)
        a1.set_ylabel("p95 latency (ms)")
        a2.plot(tt, tc, color=COL[1])
        a2.set_ylabel("GPU temp (°C)")
        a2.set_xlabel("Time (min)")
        fig.savefig(os.path.join(figdir, f"{r['label']}.pdf"))
        fig.savefig(os.path.join(figdir, f"{r['label']}.png"), dpi=200)
        plt.close(fig)
    print(f"figures in {figdir}")


if __name__ == "__main__":
    main()
