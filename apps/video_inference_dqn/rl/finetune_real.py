#!/usr/bin/env python3
"""Fine-tune a simulator-trained policy on transitions logged on the real cluster.

The scheduler logs, per decision, the exact feature vector and action
(decisions.csv) and, per completed frame, its stage latencies (frame_stages.csv).
Joining them by frame_id gives (s, a, r, s') with the same reward as in training.

    python3 rl/finetune_real.py --init rl/ddqn_policy.json \
        --runs results/explore_* --out rl/ddqn_policy_ft.json

Runs used here should be collected with -policy 8 -rl-epsilon 0.1 (some exploration).
"""
import argparse
import csv
import glob
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from edge_sim import reward_for  # noqa: E402
from train_dqn import MLP, Replay  # noqa: E402


def load_model(path):
    m = json.load(open(path))
    sizes = [len(m["layers"][0]["W"])] + [len(L["b"]) for L in m["layers"]]
    net = MLP(sizes, np.random.default_rng(0))
    net.W = [np.asarray(L["W"], np.float32) for L in m["layers"]]
    net.b = [np.asarray(L["b"], np.float32) for L in m["layers"]]
    net.m = [np.zeros_like(p) for p in net.params()]
    net.v = [np.zeros_like(p) for p in net.params()]
    return m, net


def transitions_from_run(run_dir, slo, node_energy, w_energy):
    dec = os.path.join(run_dir, "decisions.csv")
    fs = os.path.join(run_dir, "frame_stages.csv")
    if not (os.path.exists(dec) and os.path.exists(fs)):
        return []
    lat = {}
    for r in csv.DictReader(open(fs)):
        lat[r["frame_id"]] = sum(float(r[k]) for k in ("s2", "s3", "s4", "s5", "s6", "s7", "s8"))
    rows = list(csv.DictReader(open(dec)))
    feat_cols = [c for c in rows[0].keys() if c.startswith("f") and c[1:].isdigit()] if rows else []
    out = []
    for i in range(len(rows) - 1):
        r = rows[i]
        outcome = int(r["outcome"])
        if outcome == 0:
            if r["frame_id"] not in lat:
                continue  # result never came back (run ended); skip
            a = int(r["action"])
            rew = reward_for(lat[r["frame_id"]], slo, False,
                             node_energy[a] if a < len(node_energy) else 0.0, w_energy)
        else:
            rew = reward_for(0.0, slo, True)
        s = np.asarray([float(r[c]) for c in feat_cols], np.float32)
        s2 = np.asarray([float(rows[i + 1][c]) for c in feat_cols], np.float32)
        out.append((s, int(r["action"]), rew, s2, 0.0))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--init", required=True)
    ap.add_argument("--runs", nargs="+", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--updates", type=int, default=20000)
    ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--gamma", type=float, default=0.95)
    ap.add_argument("--batch", type=int, default=128)
    args = ap.parse_args()

    model, net = load_model(args.init)
    tgt = MLP([1], np.random.default_rng(0))
    tgt.W = [w.copy() for w in net.W]
    tgt.b = [b.copy() for b in net.b]
    slo = model["slo_ms"]
    node_energy = [n.get("energy_mj", 40.0) for n in model.get("nodes", [])]
    w_energy = model.get("train_info", {}).get("w_energy", 0.0)
    dim = net.W[0].shape[0]

    buf = Replay(2_000_000, dim)
    for d in args.runs:
        trs = transitions_from_run(d, slo, node_energy, w_energy)
        for t in trs:
            buf.add(*t)
        print(f"{d}: {len(trs)} transitions")
    if buf.n < 1000:
        raise SystemExit("not enough logged transitions")

    rng = np.random.default_rng(1)
    for u in range(args.updates):
        s, a, r, s2, d = buf.sample(args.batch, rng)
        a2 = np.argmax(net.forward(s2), axis=1)
        q_next = tgt.forward(s2)[np.arange(len(a2)), a2]  # double-DQN target
        net.step(s, a, (r + args.gamma * (1 - d) * q_next).astype(np.float32), args.lr)
        if (u + 1) % 500 == 0:
            tgt.W = [w.copy() for w in net.W]
            tgt.b = [b.copy() for b in net.b]
        if (u + 1) % 5000 == 0:
            print(f"update {u+1}/{args.updates}")

    model["layers"] = [{"W": W.tolist(), "b": b.tolist()} for W, b in zip(net.W, net.b)]
    model.setdefault("train_info", {})["finetuned_on"] = args.runs
    json.dump(model, open(args.out, "w"))
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
