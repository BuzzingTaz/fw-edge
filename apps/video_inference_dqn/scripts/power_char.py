#!/usr/bin/env python3
"""Static, idle and dynamic power per board from scripts/12_power_char.sh.
Usage: python3 scripts/power_char.py results
Prints a table and writes results/figures/power_vs_load.png and results/power_char.csv."""
import csv, json, os, re, sys
from statistics import mean
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RES = sys.argv[1] if len(sys.argv) > 1 else "results"
VDD = re.compile(r"VDD_IN (\d+)mW")
GPU_T = re.compile(r"gpu@([\d.]+)C", re.I)
BOARD = {"node1": "nvidia2 (15 W)", "node2": "nvidia1 (MAXN SUPER)", "node3": "nvidia3 (15 W)"}


def read(path, skip_s=0, tail_s=0):
    pts = []
    for line in open(path, errors="ignore"):
        m = VDD.search(line)
        if not m:
            continue
        try:
            t = float(line.split()[0])
        except ValueError:
            continue
        g = GPU_T.search(line)
        pts.append((t, int(m.group(1)) / 1000.0, float(g.group(1)) if g else None))
    if not pts:
        return None, None
    t0, t1 = pts[0][0] + skip_s, pts[-1][0] - tail_s
    sel = [p for p in pts if t0 <= p[0] <= t1] or pts
    temps = [p[2] for p in sel if p[2] is not None]
    return mean(p[1] for p in sel), (mean(temps) if temps else None)


rows = []
for st in ("off", "services_idle"):
    for n in ("node1", "node2", "node3"):
        p = os.path.join(RES, "power_char", f"{st}_{n}.log")
        if os.path.exists(p):
            w, t = read(p, 5, 2)
            rows.append({"board": n, "state": st, "fps": 0, "W": w, "gpu_C": t})
for n in ("node1", "node2", "node3"):
    for f in (10, 20, 30, 40):
        d = os.path.join(RES, f"pc_{n}_f{f}")
        if not os.path.exists(os.path.join(d, "summary.json")):
            continue
        s = json.load(open(os.path.join(d, "summary.json")))
        w, t = read(os.path.join(d, f"tegra_{n}.log"), 15, 5)
        rows.append({"board": n, "state": "load", "fps": s.get("goodput_fps", f), "W": w, "gpu_C": t,
                     "p95_ms": s.get("p95_ms")})

with open(os.path.join(RES, "power_char.csv"), "w", newline="") as fh:
    wr = csv.DictWriter(fh, fieldnames=["board", "state", "fps", "W", "gpu_C", "p95_ms"])
    wr.writeheader(); wr.writerows(rows)

print("%-22s %-14s %6s %8s %10s %6s" % ("board", "state", "FPS", "power W", "dynamic W", "GPU C"))
for n in ("node1", "node2", "node3"):
    base = next((r["W"] for r in rows if r["board"] == n and r["state"] == "services_idle"), None)
    for r in [r for r in rows if r["board"] == n]:
        dyn = (r["W"] - base) if (base is not None and r["state"] == "load") else None
        dyn_s = "%.2f" % dyn if dyn is not None else "-"
        tmp_s = "%.1f" % r["gpu_C"] if r["gpu_C"] else "-"
        print("%-22s %-14s %6.1f %8.2f %10s %6s" % (BOARD[n], r["state"], r["fps"], r["W"], dyn_s, tmp_s))
    pts = [(r["fps"], r["W"]) for r in rows if r["board"] == n and r["state"] == "load"]
    if base is not None and len(pts) >= 2:
        xs, ys = zip(*pts)
        mx, my = mean(xs), mean(ys)
        slope = sum((x - mx) * (y - my) for x, y in pts) / sum((x - mx) ** 2 for x in xs)
        print(f"{'':22s} dynamic energy per frame (slope) = {1000 * slope:.0f} mJ\n")

os.makedirs(os.path.join(RES, "figures"), exist_ok=True)
fig, ax = plt.subplots(figsize=(4.2, 2.8))
col = {"node1": "#3182bd", "node2": "#e6550d", "node3": "#31a354"}
for n in ("node1", "node2", "node3"):
    off = next((r["W"] for r in rows if r["board"] == n and r["state"] == "off"), None)
    idle = next((r["W"] for r in rows if r["board"] == n and r["state"] == "services_idle"), None)
    pts = sorted((r["fps"], r["W"]) for r in rows if r["board"] == n and r["state"] == "load")
    if idle is not None:
        pts = [(0, idle)] + pts
    if pts:
        ax.plot([p[0] for p in pts], [p[1] for p in pts], "-o", ms=3.5, color=col[n], label=BOARD[n])
    if off is not None:
        ax.plot([0], [off], "x", ms=6, color=col[n])
ax.set_xlabel("Frames per second processed by the board")
ax.set_ylabel("Board input power (W)")
ax.set_title("Power vs load per board (x = services stopped)", fontsize=9)
ax.spines[["top", "right"]].set_visible(False); ax.grid(color="#e6e6e6", lw=0.5)
ax.legend(frameon=False, fontsize=7)
fig.savefig(os.path.join(RES, "figures", "power_vs_load.png"), dpi=200, bbox_inches="tight")
print("wrote", os.path.join(RES, "power_char.csv"), "and figures/power_vs_load.png")
