#!/usr/bin/env python3
"""Figures for the transport matrix (scripts/11_transport_matrix.sh).

Usage: python3 scripts/analyze.py results          # builds results/summary.csv first
       python3 scripts/plot_transport.py results

One figure per metric, three panels: Baseline (round-robin) | DQN | DDQN.
Figures written to results/figures/:
  tx_<metric>.png                    x = clients, colour = load, solid = gRPC, dashed = MQTT
  tx_<metric>_<grpc|mqtt>.png        one protocol: x = clients, colour = load
  tx_<metric>_vs_fps_<grpc|mqtt>.png one protocol: x = total load (FPS), colour = number of clients
and results/tx_table.csv.
"""
import csv
import os
import re
import sys
from collections import defaultdict
from statistics import mean, stdev

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, NullLocator, ScalarFormatter

RES = sys.argv[1] if len(sys.argv) > 1 else "results"
FIG = os.path.join(RES, "figures")
os.makedirs(FIG, exist_ok=True)

plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.titlesize": 9,
                     "axes.labelsize": 8, "legend.fontsize": 7, "xtick.labelsize": 7,
                     "ytick.labelsize": 7, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.color": "#e6e6e6", "grid.linewidth": 0.5,
                     "savefig.bbox": "tight"})

PANELS = [("3", "Baseline (round-robin)"), ("11", "DQN (two-level)"), ("10", "DDQN (two-level)"),
          ("9", "DQN (per-frame)"), ("8", "DDQN (per-frame)"), ("12", "Power-balanced"),
          ("14", "Power-aware DQN"), ("13", "Power-aware DDQN")]
SEQ = ["#c6dbef", "#9ecae1", "#6baed6", "#3182bd", "#08519c", "#08306b"]  # one hue, light to dark


def seq_colors(values):
    vals = sorted(values)
    if len(vals) == 1:
        return {vals[0]: SEQ[-2]}
    idx = [round(i * (len(SEQ) - 1) / (len(vals) - 1)) for i in range(len(vals))]
    return {v: SEQ[i] for v, i in zip(vals, idx)}
TSTYLE = {"grpc": ("-", "o", "gRPC"), "mqtt": ("--", "s", "MQTT")}
LABEL = re.compile(r"^tx_(grpc|mqtt)_c(\d+)_p(-?\d+)_n(\d+)_r(\d+)$")


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


rows = []
for r in csv.DictReader(open(os.path.join(RES, "summary.csv"))):
    m = LABEL.match(r["label"])
    if not m:
        continue
    t, c, p, n, rep = m.groups()
    temps = [num(r.get(f"node{i}_gpu_tmax_C")) for i in (1, 2, 3)]
    temps = [x for x in temps if x is not None]
    rows.append({"transport": t, "clients": int(c), "policy": p, "load": int(n), "rep": int(rep),
                 "p50": num(r["p50_ms"]), "p95": num(r["p95_ms"]), "p99": num(r["p99_ms"]),
                 "goodput": num(r["goodput_fps"]), "ontime": num(r["slo100_pct"]),
                 "loss": num(r["loss_pct"]), "power": num(r.get("cluster_W")),
                 "jframe": num(r.get("J_per_frame")), "gputemp": max(temps) if temps else None,
                 "s3": num(r.get("s3_sched_to_compute_ms")), "s8": num(r.get("s8_compute_to_sched_ms")),
                 "maxW": num(r.get("max_board_W"))})
if not rows:
    sys.exit("no tx_* runs in summary.csv - run scripts/analyze.py first")

g = defaultdict(list)
for r in rows:
    g[(r["policy"], r["transport"], r["load"], r["clients"])].append(r)
panels = [(p, t) for p, t in PANELS if any(k[0] == p for k in g)]
clients = sorted({r["clients"] for r in rows})
loads = sorted({r["load"] for r in rows})
transports = [t for t in ("grpc", "mqtt") if any(r["transport"] == t for r in rows)]
xpos = {c: i for i, c in enumerate(clients)}
LOAD_COLOR = seq_colors(loads)
CLIENT_COLOR = seq_colors(clients)

# table: mean (and sd over reps) of every metric per setting
METRICS = [("p50", "p50 latency (ms)"), ("p95", "p95 latency (ms)"), ("goodput", "Throughput (frames/s delivered)"),
           ("ontime", "Frames within 100 ms (%)"), ("power", "Cluster power, 3 boards (W)"),
           ("gputemp", "Max GPU temperature (°C)"), ("jframe", "Energy per frame (J)"),
           ("s3", "Scheduler → compute (ms)"), ("s8", "Compute → scheduler (ms)"),
           ("maxW", "Highest board power (W)")]
with open(os.path.join(RES, "tx_table.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["policy", "transport", "load_fps", "clients", "reps"] + [k for k, _ in METRICS])
    for key in sorted(g, key=lambda k: (k[0], k[1], k[2], k[3])):
        rs = g[key]
        vals = []
        for k, _ in METRICS:
            v = [r[k] for r in rs if r[k] is not None]
            vals.append(round(mean(v), 3) if v else "")
        w.writerow(list(key) + [len(rs)] + vals)


def figure(metric, ylabel, fname, logy=False, slo=False, only=None, xaxis="clients"):
    """xaxis="clients": x = number of clients, one line per load.
       xaxis="fps":     x = total load, one line per number of clients."""
    trs = [t for t in transports if only in (None, t)]
    xs_all = clients if xaxis == "clients" else loads
    series = loads if xaxis == "clients" else clients
    colors = LOAD_COLOR if xaxis == "clients" else CLIENT_COLOR
    pos = {v: i for i, v in enumerate(xs_all)}
    fig, axs = plt.subplots(1, len(panels), figsize=(2.4 * len(panels) + 0.4, 2.3), sharey=True)
    if len(panels) == 1:
        axs = [axs]
    for ax, (p, title) in zip(axs, panels):
        for sv in series:
            for t in trs:
                xs, ys, es = [], [], []
                for xv in xs_all:
                    n, c = (sv, xv) if xaxis == "clients" else (xv, sv)
                    v = [r[metric] for r in g.get((p, t, n, c), []) if r[metric] is not None]
                    if v:
                        xs.append(pos[xv]); ys.append(mean(v)); es.append(stdev(v) if len(v) > 1 else 0)
                if not xs:
                    continue
                ls, mk, _ = TSTYLE[t]
                ax.errorbar(xs, ys, yerr=es if any(es) else None, color=colors.get(sv, "#555"),
                            ls=ls, marker=mk, ms=3.5, lw=1.3, capsize=2, elinewidth=0.8)
        if slo:
            ax.axhline(100, color="#c0392b", lw=0.8, ls=":", zorder=1)
        ax.set_title(f"{title}, {TSTYLE[only][2]}" if only else title)
        if metric == "gputemp":
            ax.set_ylim(40, 70)   # full scale, so a 1 degree difference does not look large
        ax.set_xticks(range(len(xs_all)))
        ax.set_xticklabels([str(v) for v in xs_all])
        ax.set_xlabel("Number of clients" if xaxis == "clients" else "Total load (FPS)")
        ax.grid(axis="x", visible=False)
        if logy:
            ax.set_yscale("log")
            ax.yaxis.set_major_locator(FixedLocator([10, 20, 50, 100, 200, 500, 1000, 2000]))
            ax.yaxis.set_minor_locator(NullLocator())
            ax.yaxis.set_major_formatter(ScalarFormatter())
    axs[0].set_ylabel(ylabel)
    if xaxis == "clients":
        handles = [Line2D([], [], color=colors.get(n, "#555"), lw=2, label=f"{n} FPS") for n in series]
    else:
        handles = [Line2D([], [], color=colors.get(c, "#555"), lw=2, label=f"{c} client" + ("" if c == 1 else "s")) for c in series]
    if len(trs) > 1:
        handles += [Line2D([], [], color="#333", ls=TSTYLE[t][0], marker=TSTYLE[t][1], ms=3.5, label=TSTYLE[t][2])
                    for t in trs]
    if slo:
        handles.append(Line2D([], [], color="#c0392b", ls=":", label="100 ms deadline"))
    fig.legend(handles=handles, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=len(handles), frameon=False)
    fig.tight_layout()
    fig.savefig(os.path.join(FIG, fname + ".png"), dpi=200)
    fig.savefig(os.path.join(FIG, fname + ".pdf"))
    plt.close(fig)


FIGS = [("p95", "p95 latency (ms, log)", "tx_latency_p95", True, True),
        ("p50", "p50 latency (ms, log)", "tx_latency_p50", True, True),
        ("goodput", "Throughput (frames/s delivered)", "tx_throughput", False, False),
        ("ontime", "Frames within 100 ms (%)", "tx_ontime", False, False),
        ("power", "Cluster power, 3 boards (W)", "tx_power", False, False),
        ("gputemp", "Max GPU temperature (\u00b0C)", "tx_thermal", False, False),
        ("jframe", "Energy per frame (J)", "tx_energy_per_frame", False, False),
        ("maxW", "Highest board power (W)", "tx_max_board_power", False, False)]
for metric, ylabel, fname, logy, slo in FIGS:
    figure(metric, ylabel, fname, logy, slo)
    for t in transports:
        figure(metric, ylabel, f"{fname}_{t}", logy, slo, only=t)
        figure(metric, ylabel, f"{fname}_vs_fps_{t}", logy, slo, only=t, xaxis="fps")
print("transport figures in", FIG, "and table in", os.path.join(RES, "tx_table.csv"))
