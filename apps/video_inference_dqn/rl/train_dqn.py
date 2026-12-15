#!/usr/bin/env python3
"""Train a per-frame DQN or Double-DQN node selector in the calibrated simulator,
compare it with round-robin / least-loaded / SED, and export weights for Go.

    python3 rl/train_dqn.py --algo ddqn --profile rl/profile.json --out rl/ddqn_policy.json
    python3 rl/train_dqn.py --algo dqn  --profile rl/profile.json --out rl/dqn_policy.json

Pure numpy (no torch needed), so it runs on the Jetsons and on a laptop.
"""
import argparse
import json
import os
import random
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from edge_sim import (EdgeSim, LeastInflight, RoundRobin, SED, SEDShed, eval_scenarios,  # noqa: E402
                      feature_dim, load_profile, random_scenario, reward_for, run_episode,
                      FEATS_PER_NODE, EWMA_ALPHA, RATE_ALPHA, INFLIGHT_NORM, SVC_NORM_MS,
                      STALE_NORM_MS, RATE_NORM_FPS, INIT_SVC_MS, INIT_E2E_MS)


# ------------------------------------------------------------------ MLP + Adam
class MLP:
    def __init__(self, sizes, rng):
        self.W, self.b = [], []
        for a, c in zip(sizes[:-1], sizes[1:]):
            self.W.append(rng.standard_normal((a, c)).astype(np.float32) * np.sqrt(2.0 / a))
            self.b.append(np.zeros(c, dtype=np.float32))
        self.m = [np.zeros_like(p) for p in self.params()]
        self.v = [np.zeros_like(p) for p in self.params()]
        self.t = 0

    def params(self):
        return self.W + self.b

    def copy_from(self, other):
        self.W = [w.copy() for w in other.W]
        self.b = [b.copy() for b in other.b]

    def forward(self, x, keep=False):
        acts = [x]
        h = x
        for i, (W, b) in enumerate(zip(self.W, self.b)):
            h = h @ W + b
            if i < len(self.W) - 1:
                h = np.maximum(h, 0.0)
            acts.append(h)
        return (h, acts) if keep else h

    def step(self, x, a, target, lr, clip=1.0):
        """One Adam step on Huber loss of Q(x, a) vs target."""
        q, acts = self.forward(x, keep=True)
        B = x.shape[0]
        err = q[np.arange(B), a] - target
        g_err = np.clip(err, -clip, clip) / B
        grad = np.zeros_like(q)
        grad[np.arange(B), a] = g_err
        gW, gb = [None] * len(self.W), [None] * len(self.b)
        for i in reversed(range(len(self.W))):
            gW[i] = acts[i].T @ grad
            gb[i] = grad.sum(0)
            if i > 0:
                grad = (grad @ self.W[i].T) * (acts[i] > 0)
        self.t += 1
        b1, b2, eps = 0.9, 0.999, 1e-8
        for k, (p, g) in enumerate(zip(self.params(), gW + gb)):
            self.m[k] = b1 * self.m[k] + (1 - b1) * g
            self.v[k] = b2 * self.v[k] + (1 - b2) * g * g
            mh = self.m[k] / (1 - b1 ** self.t)
            vh = self.v[k] / (1 - b2 ** self.t)
            p -= lr * mh / (np.sqrt(vh) + eps)
        return float(np.mean(np.abs(err)))


class Replay:
    def __init__(self, cap, dim):
        self.s = np.zeros((cap, dim), np.float32)
        self.a = np.zeros(cap, np.int64)
        self.r = np.zeros(cap, np.float32)
        self.s2 = np.zeros((cap, dim), np.float32)
        self.d = np.zeros(cap, np.float32)
        self.cap, self.n, self.i = cap, 0, 0

    def add(self, s, a, r, s2, d):
        self.s[self.i], self.a[self.i], self.r[self.i], self.s2[self.i], self.d[self.i] = s, a, r, s2, d
        self.i = (self.i + 1) % self.cap
        self.n = min(self.n + 1, self.cap)

    def sample(self, B, rng):
        idx = rng.integers(0, self.n, B)
        return self.s[idx], self.a[idx], self.r[idx], self.s2[idx], self.d[idx]


class QPolicy:
    def __init__(self, net, eps=0.0, rng=None):
        self.net, self.eps, self.rng = net, eps, rng or random.Random(0)
        self.name = "rl"

    def act(self, f, sim):
        n_act = self.net.W[-1].shape[1]
        if self.eps > 0 and self.rng.random() < self.eps:
            # explore nodes mostly; shedding only occasionally
            if n_act > sim.n and self.rng.random() < 0.1:
                return sim.n
            return self.rng.randrange(sim.n)
        return int(np.argmax(self.net.forward(f[None, :])[0]))


# ------------------------------------------------------------------ training
def collect_episode(profile, scenario, policy, w_energy=0.0):
    """Run one episode; return (s, a, r, s2, done) transitions."""
    sim = EdgeSim(profile, scenario)
    S, A = [], []
    while True:
        f = sim.next_decision()
        if f is None:
            break
        S.append(f)
        A.append(policy.act(f, sim))
        sim.apply(A[-1])
    sim.drain()
    R = np.zeros(len(S), np.float32)
    for idx, lat, dropped, en in sim.completed:
        R[idx] = reward_for(lat if lat is not None else 0.0, profile["slo_ms"], dropped, en, w_energy)
    out = []
    for i in range(len(S) - 1):
        out.append((S[i], A[i], R[i], S[i + 1], 0.0))
    if S:
        out.append((S[-1], A[-1], R[-1], S[-1], 1.0))
    return out


def evaluate(profile, policies, scen):
    res = {}
    for name, sc in scen.items():
        res[name] = {p.name: run_episode(profile, sc, p) for p in policies}
    return res


def print_table(res, keys):
    print(f"{'scenario':15s} " + " ".join(f"{k:>24s}" for k in keys))
    for sname, row in res.items():
        cells = []
        for k in keys:
            r = row[k]
            cells.append(f"{r['slo_pct']:5.1f}% {r['drop_pct']:4.1f}%d p95={r['p95']:4.0f} {r['mj_per_ontime']:3.0f}mJ")
        print(f"{sname:15s} " + " ".join(f"{c:>24s}" for c in cells))


def export(net, profile, algo, path, train_info):
    obj = {
        "algo": algo,
        "feature_version": 1,
        "n_nodes": len(profile["nodes"]),
        "n_actions": int(net.W[-1].shape[1]),
        "feats_per_node": FEATS_PER_NODE,
        "slo_ms": profile["slo_ms"],
        "max_inflight": profile["max_inflight"],
        "constants": {
            "ewma_alpha": EWMA_ALPHA, "rate_alpha": RATE_ALPHA, "inflight_norm": INFLIGHT_NORM,
            "svc_norm_ms": SVC_NORM_MS, "stale_norm_ms": STALE_NORM_MS, "rate_norm_fps": RATE_NORM_FPS,
            "init_svc_ms": INIT_SVC_MS, "init_e2e_ms": INIT_E2E_MS,
        },
        "nodes": [{"name": nd["name"], "decode_ms": nd.get("decode_ms", 0.0),
                   "energy_mj": nd.get("energy_mj", 40.0),
                   "pre_ms": nd.get("pre_ms", 4.0), "post_ms": nd.get("post_ms", 2.0)}
                  for nd in profile["nodes"]],
        "layers": [{"W": W.tolist(), "b": b.tolist()} for W, b in zip(net.W, net.b)],
        "train_info": train_info,
    }
    with open(path, "w") as f:
        json.dump(obj, f)
    print(f"exported {path}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--algo", choices=["dqn", "ddqn"], default="ddqn")
    ap.add_argument("--profile", default=None, help="profile.json from calibrate.py (default: built-in)")
    ap.add_argument("--episodes", type=int, default=60)
    ap.add_argument("--episode-ms", type=int, default=60000)
    ap.add_argument("--gamma", type=float, default=0.9)
    ap.add_argument("--lr", type=float, default=5e-4)
    ap.add_argument("--hidden", type=int, default=64)
    ap.add_argument("--updates-per-episode", type=int, default=1500)
    ap.add_argument("--batch", type=int, default=128)
    ap.add_argument("--target-every", type=int, default=500)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--w-energy", type=float, default=0.1, help="energy weight in the reward (0 = latency only)")
    ap.add_argument("--shed", action="store_true", help="add a 'skip frame' action (load shedding)")
    ap.add_argument("--out", default=None)
    ap.add_argument("--log", default=None, help="CSV of the training curve")
    args = ap.parse_args()

    profile = load_profile(args.profile)
    n = len(profile["nodes"])
    dim = feature_dim(n)
    nrng = np.random.default_rng(args.seed)
    prng = random.Random(args.seed)

    n_act = n + 1 if args.shed else n
    net = MLP([dim, args.hidden, args.hidden, n_act], nrng)
    tgt = MLP([dim, args.hidden, args.hidden, n_act], nrng)
    tgt.copy_from(net)
    buf = Replay(300_000, dim)

    # Warm start the replay with SED + random behaviour so early Q-targets are sensible
    for k in range(4):
        sc = random_scenario(profile, prng, args.episode_ms)
        warm = (SEDShed() if args.shed else SED()) if k % 2 == 0 else QPolicy(net, eps=1.0, rng=prng)
        for tr in collect_episode(profile, sc, warm, args.w_energy):
            buf.add(*tr)

    scen = eval_scenarios(profile, args.episode_ms)
    log_rows = []
    steps = 0
    t_start = time.time()
    for ep in range(args.episodes):
        eps = max(0.05, 1.0 - ep / (0.6 * args.episodes))
        sc = random_scenario(profile, prng, args.episode_ms)
        trs = collect_episode(profile, sc, QPolicy(net, eps=eps, rng=prng), args.w_energy)
        for tr in trs:
            buf.add(*tr)
        ep_reward = float(np.mean([t[2] for t in trs])) if trs else 0.0
        losses = []
        for _ in range(args.updates_per_episode):
            s, a, r, s2, d = buf.sample(args.batch, nrng)
            q_next_t = tgt.forward(s2)
            if args.algo == "ddqn":
                a2 = np.argmax(net.forward(s2), axis=1)
                q_next = q_next_t[np.arange(len(a2)), a2]
            else:
                q_next = q_next_t.max(axis=1)
            target = r + args.gamma * (1.0 - d) * q_next
            losses.append(net.step(s, a, target.astype(np.float32), args.lr))
            steps += 1
            if steps % args.target_every == 0:
                tgt.copy_from(net)
        # quick validation on two scenarios every 10 episodes
        val = ""
        if (ep + 1) % 10 == 0 or ep == args.episodes - 1:
            pol = QPolicy(net)
            v1 = run_episode(profile, scen["steady_80"], pol)
            v2 = run_episode(profile, scen["netem_fast"], pol)
            val = f" | val steady80 SLO={v1['slo_pct']:.1f}% netem SLO={v2['slo_pct']:.1f}%"
        log_rows.append((ep, eps, ep_reward, float(np.mean(losses))))
        print(f"ep {ep+1:3d}/{args.episodes} eps={eps:.2f} mean_reward={ep_reward:+.3f} "
              f"loss={np.mean(losses):.4f} ({time.time()-t_start:.0f}s){val}", flush=True)

    if args.log:
        with open(args.log, "w") as f:
            f.write("episode,epsilon,mean_reward,loss\n")
            for r in log_rows:
                f.write(",".join(str(x) for x in r) + "\n")

    print("\n== Evaluation in simulator (SLO attainment %, drop %, p95 ms) ==")
    pol = QPolicy(net)
    pol.name = args.algo
    pol.name = args.algo + ("_shed" if args.shed else "")
    base = [RoundRobin(n), LeastInflight(), SED()] + ([SEDShed()] if args.shed else [])
    res = evaluate(profile, base + [pol], scen)
    print_table(res, [b.name for b in base] + [pol.name])

    if args.out:
        export(net, profile, args.algo, args.out,
               {"episodes": args.episodes, "gamma": args.gamma, "seed": args.seed, "w_energy": args.w_energy,
                "eval": {k: {p: v for p, v in row.items()} for k, row in res.items()}})


if __name__ == "__main__":
    main()
