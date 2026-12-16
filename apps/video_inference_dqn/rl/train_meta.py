#!/usr/bin/env python3
"""Two-level (hierarchical) RL scheduler: every INTERVAL ms a DQN/DDQN picks one of
four scheduling policies; the chosen policy then routes each frame until the next
decision. Same simulator, features and reward as the per-frame agent (train_dqn.py).

Sub-policies (index = "Policy k" on the scheduler dashboard):
  0 least_loaded   fewest frames in flight
  1 sed            shortest expected delay: (in_flight + 1) * observed service time
  2 sed_shed       SED, but skip the frame if even the best node would miss the SLO
  3 energy_first   lowest energy-per-frame node whose expected delay < SLO/2, else SED
  4 power_balanced (with --power only) node with the lowest predicted board power among
                   those expected to meet the SLO, else SED

    python3 rl/train_meta.py --algo ddqn --profile rl/profile.json --out rl/meta_ddqn_policy.json

Power-aware variant (--power): adds each board's predicted power to the state (19 features),
adds the power_balanced sub-policy, and subtracts w_pmax * (max board power - 4.7 W) / 3 W from
each interval's reward, so the agent learns to keep the highest board power low:

    python3 rl/train_meta.py --power --algo ddqn --profile rl/profile.json --out rl/meta_ddqn_power.json
"""
import argparse
import json
import os
import random
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from edge_sim import (EdgeSim, SED, SEDShed, LeastInflight, PowerBalanced, eval_scenarios,  # noqa: E402
                      feature_dim, load_profile, random_scenario, reward_for, FEATS_PER_NODE, EWMA_ALPHA,
                      RATE_ALPHA, INFLIGHT_NORM, SVC_NORM_MS, STALE_NORM_MS, RATE_NORM_FPS,
                      INIT_SVC_MS, INIT_E2E_MS, PWR_TAU_MS, PWR_NORM_W, IDLE_REF_W,
                      node_idle_w, node_dyn_mj)
from train_dqn import MLP, Replay  # noqa: E402

SUB_NAMES = ["least_loaded", "sed", "sed_shed", "energy_first"]
SUB_NAMES_POWER = SUB_NAMES + ["power_balanced"]


class EnergyFirst:
    name = "energy_first"

    def act(self, f, sim):
        est = [(sim.inflight[i] + 1) * sim.svc_ewma[i]
               + sim.p["nodes"][i]["pre_ms"] + sim.p["nodes"][i]["post_ms"] for i in range(sim.n)]
        ok = [i for i in range(sim.n) if est[i] < 0.5 * sim.slo]
        if ok:
            return min(ok, key=lambda i: sim.p["nodes"][i].get("energy_mj", 40.0))
        return int(np.argmin(est))


SUBS = [LeastInflight(), SED(), SEDShed(), EnergyFirst()]
SUBS_POWER = SUBS + [PowerBalanced()]


class MetaController:
    """Holds the current sub-policy; re-decides every interval_ms of simulated time."""

    def __init__(self, chooser, interval_ms, subs=None):
        self.chooser, self.interval = chooser, interval_ms
        self.subs = subs or SUBS
        self.next_t = -1.0
        self.cur = 1
        self.log = []  # (t, state, sub, first_frame_idx)

    def act(self, f, sim):
        if sim.t >= self.next_t:
            self.cur = self.chooser(f)
            self.log.append((sim.t, f, self.cur, sim.decision_idx))
            self.next_t = sim.t + self.interval
        return self.subs[self.cur].act(f, sim)


def interval_board_power(profile, sim, i0, i1, dur_ms):
    """Per-board power over one meta interval from the frames dispatched in it."""
    counts = [0] * sim.n
    for idx, node in sim.dispatch_log:
        if i0 <= idx < i1:
            counts[node] += 1
    sec = max(dur_ms, 1.0) / 1000.0
    return [node_idle_w(nd) + node_dyn_mj(nd) / 1000.0 * counts[i] / sec
            for i, nd in enumerate(profile["nodes"])]


def run_meta_episode(profile, scenario, chooser, interval_ms, w_energy, warmup_ms=5000,
                     power=False, w_pmax=0.0):
    sim = EdgeSim(profile, scenario, power_feats=power)
    ctl = MetaController(chooser, interval_ms, SUBS_POWER if power else SUBS)
    times = []
    while True:
        f = sim.next_decision()
        if f is None:
            break
        times.append(sim.t)
        sim.apply(ctl.act(f, sim))
    sim.drain()
    R = np.zeros(len(times), np.float32)
    e2e, drops, sent, energy = [], 0, 0, 0.0
    for idx, lat, dropped, en in sim.completed:
        R[idx] = reward_for(lat if lat is not None else 0.0, profile["slo_ms"], dropped, en, w_energy)
        if times[idx] >= warmup_ms:
            sent += 1
            energy += en
            if dropped:
                drops += 1
            else:
                e2e.append(lat)
    # one transition per meta decision: mean reward of the frames it routed
    # (power-aware: minus w_pmax * (highest board power in the interval - idle) / PWR_NORM_W)
    trs = []
    maxw = []
    for j, (t, s, a, i0) in enumerate(ctl.log):
        i1 = ctl.log[j + 1][3] if j + 1 < len(ctl.log) else len(times)
        if i1 <= i0:
            continue
        r = float(np.mean(R[i0:i1]))
        if power:
            t1 = ctl.log[j + 1][0] if j + 1 < len(ctl.log) else sim.t
            pw = interval_board_power(profile, sim, i0, i1, t1 - t)
            if t >= warmup_ms:
                maxw.append(max(pw))
            r -= w_pmax * max(0.0, max(pw) - IDLE_REF_W) / PWR_NORM_W
        last = j + 1 >= len(ctl.log)
        s2 = s if last else ctl.log[j + 1][1]
        trs.append((s, a, r, s2, 1.0 if last else 0.0))
    e2e = np.asarray(e2e) if e2e else np.asarray([0.0])
    slo = profile["slo_ms"]
    subs = np.bincount([a for _, _, a, _ in ctl.log], minlength=len(ctl.subs))
    stats = {"sent": sent, "slo_pct": 100.0 * float(np.sum(e2e <= slo)) / max(sent, 1),
             "drop_pct": 100.0 * drops / max(sent, 1), "p50": float(np.percentile(e2e, 50)),
             "p95": float(np.percentile(e2e, 95)),
             "mj_per_ontime": energy / max(1.0, float(np.sum(e2e <= slo))),
             "sub_share": (subs / max(1, subs.sum())).round(2).tolist(),
             "max_board_w": float(np.mean(maxw)) if maxw else 0.0}
    return trs, stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--algo", choices=["dqn", "ddqn"], default="ddqn")
    ap.add_argument("--profile", default=None)
    ap.add_argument("--interval-ms", type=float, default=500.0)
    ap.add_argument("--episodes", type=int, default=300)
    ap.add_argument("--episode-ms", type=int, default=60000)
    ap.add_argument("--gamma", type=float, default=0.9)
    ap.add_argument("--lr", type=float, default=3e-4)
    ap.add_argument("--hidden", type=int, default=64)
    ap.add_argument("--updates-per-episode", type=int, default=300)
    ap.add_argument("--batch", type=int, default=64)
    ap.add_argument("--target-every", type=int, default=300)
    ap.add_argument("--w-energy", type=float, default=0.1)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--power", action="store_true",
                    help="power-aware: power features, power_balanced sub-policy, max-board-power penalty")
    ap.add_argument("--w-pmax", type=float, default=1.0, help="weight of the max-board-power penalty (--power)")
    ap.add_argument("--out", default=None)
    ap.add_argument("--log", default=None)
    args = ap.parse_args()

    profile = load_profile(args.profile)
    n = len(profile["nodes"])
    dim = feature_dim(n, power=args.power)
    names = SUB_NAMES_POWER if args.power else SUB_NAMES
    K = len(names)
    nrng = np.random.default_rng(args.seed)
    prng = random.Random(args.seed)
    net = MLP([dim, args.hidden, args.hidden, K], nrng)
    tgt = MLP([dim, args.hidden, args.hidden, K], nrng)
    tgt.copy_from(net)
    buf = Replay(200_000, dim)

    def greedy(f):
        return int(np.argmax(net.forward(f[None, :])[0]))

    t_start, steps, log_rows = time.time(), 0, []
    for ep in range(args.episodes):
        eps = max(0.05, 1.0 - ep / (0.6 * args.episodes))

        def chooser(f, eps=eps):
            return prng.randrange(K) if prng.random() < eps else greedy(f)

        sc = random_scenario(profile, prng, args.episode_ms)
        trs, st = run_meta_episode(profile, sc, chooser, args.interval_ms, args.w_energy,
                                   power=args.power, w_pmax=args.w_pmax)
        for tr in trs:
            buf.add(*tr)
        losses = []
        if buf.n >= args.batch * 4:
            for _ in range(args.updates_per_episode):
                s, a, r, s2, d = buf.sample(args.batch, nrng)
                qt = tgt.forward(s2)
                if args.algo == "ddqn":
                    a2 = np.argmax(net.forward(s2), axis=1)
                    qn = qt[np.arange(len(a2)), a2]
                else:
                    qn = qt.max(axis=1)
                losses.append(net.step(s, a, (r + args.gamma * (1 - d) * qn).astype(np.float32), args.lr))
                steps += 1
                if steps % args.target_every == 0:
                    tgt.copy_from(net)
        mr = float(np.mean([t[2] for t in trs])) if trs else 0.0
        log_rows.append((ep, eps, mr, float(np.mean(losses)) if losses else 0.0))
        if (ep + 1) % 20 == 0:
            print(f"ep {ep+1}/{args.episodes} eps={eps:.2f} mean_reward={mr:+.3f} "
                  f"loss={log_rows[-1][3]:.4f} ({time.time()-t_start:.0f}s)", flush=True)

    if args.log:
        with open(args.log, "w") as f:
            f.write("episode,epsilon,mean_reward,loss\n")
            for r in log_rows:
                f.write(",".join(str(x) for x in r) + "\n")

    # ---- evaluation: each fixed sub-policy vs the learned meta-policy
    scen = eval_scenarios(profile, args.episode_ms)
    cols = names + [f"meta_{args.algo}"]
    print(f"\n{'scenario':14s} " + " ".join(f"{c:>26s}" for c in cols))
    results = {}
    for name, sc in scen.items():
        row = {}
        for k in range(K):
            _, st = run_meta_episode(profile, sc, lambda f, k=k: k, args.interval_ms, args.w_energy,
                                     power=args.power, w_pmax=args.w_pmax)
            row[names[k]] = st
        _, st = run_meta_episode(profile, sc, greedy, args.interval_ms, args.w_energy,
                                 power=args.power, w_pmax=args.w_pmax)
        row[cols[-1]] = st
        results[name] = row
        print(f"{name:14s} " + " ".join(
            f"{row[c]['slo_pct']:5.1f}% {row[c]['drop_pct']:4.1f}%d p95={row[c]['p95']:4.0f}" .rjust(26)
            for c in cols))
        print(f"{'':14s} meta chose ({', '.join(names)}): {row[cols[-1]]['sub_share']}")
        if args.power:
            print(f"{'':14s} mean max board power (W): " + "  ".join(
                f"{c}={row[c]['max_board_w']:.2f}" for c in cols))

    if args.out:
        obj = {
            "algo": args.algo, "type": "meta", "feature_version": 2 if args.power else 1,
            "power_feats": bool(args.power),
            "n_nodes": n, "n_actions": K, "feats_per_node": FEATS_PER_NODE,
            "sub_policies": names, "interval_ms": args.interval_ms,
            "slo_ms": profile["slo_ms"], "max_inflight": profile["max_inflight"],
            "constants": {"ewma_alpha": EWMA_ALPHA, "rate_alpha": RATE_ALPHA, "inflight_norm": INFLIGHT_NORM,
                          "svc_norm_ms": SVC_NORM_MS, "stale_norm_ms": STALE_NORM_MS,
                          "rate_norm_fps": RATE_NORM_FPS, "init_svc_ms": INIT_SVC_MS, "init_e2e_ms": INIT_E2E_MS,
                          "pwr_tau_ms": PWR_TAU_MS, "pwr_norm_w": PWR_NORM_W},
            "nodes": [{"name": nd["name"], "decode_ms": nd.get("decode_ms", 0.0),
                       "energy_mj": nd.get("energy_mj", 40.0), "pre_ms": nd.get("pre_ms", 4.0),
                       "post_ms": nd.get("post_ms", 2.0),
                       "idle_w": node_idle_w(nd), "dyn_mj": node_dyn_mj(nd)} for nd in profile["nodes"]],
            "layers": [{"W": W.tolist(), "b": b.tolist()} for W, b in zip(net.W, net.b)],
            "train_info": {"episodes": args.episodes, "gamma": args.gamma, "seed": args.seed,
                           "w_energy": args.w_energy, "power": bool(args.power), "w_pmax": args.w_pmax,
                           "eval": results},
        }
        json.dump(obj, open(args.out, "w"))
        print(f"exported {args.out}")


if __name__ == "__main__":
    main()
