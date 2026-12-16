"""Discrete-event simulator of the ASET edge cluster, calibrated from real runs.

One scheduler dispatches every frame to one of N compute nodes. Each node is a
single FIFO server (one Python YOLO worker). A frame's end-to-end latency is
    pre-delay (S3+S4) + queue wait + service (decode+YOLO) + post-delay (S7+S8)
and a node is "in flight" from dispatch until its result returns, exactly like
the Go scheduler's in-flight counter. Frames are dropped at the scheduler when
the chosen node already has more than MAX_INFLIGHT frames in flight.

The feature vector and the EWMA update rules below are mirrored one-to-one in
internal/scheduler/rlpolicy.go. Change them in both places or not at all.
"""
import heapq
import json
import math
import random

import numpy as np

# ---- constants shared with Go (rlpolicy.go) --------------------------------
FEATS_PER_NODE = 5
EWMA_ALPHA = 0.1        # per completed frame, per node
RATE_ALPHA = 0.02       # per arrival
INFLIGHT_NORM = 32.0
SVC_NORM_MS = 50.0
STALE_NORM_MS = 1000.0
RATE_NORM_FPS = 200.0
INIT_SVC_MS = 20.0
INIT_E2E_MS = 50.0

# ---- power model (feature_version 2, power-aware models only) --------------
# Board power = idle_w + dyn_mj/1000 * (frames/s dispatched to the board), measured
# on Dec 16 (scripts/12_power_char.sh). The dispatch rate is an exponentially
# decaying count with time constant PWR_TAU_MS, identical in rlpolicy.go.
PWR_TAU_MS = 1000.0
PWR_NORM_W = 3.0        # power feature = (predicted power - idle) / PWR_NORM_W
IDLE_REF_W = 4.7        # reference idle for the max-power penalty
DEFAULT_IDLE_W = 4.7
DEFAULT_DYN_MJ = 50.0


def feature_dim(n_nodes, power=False):
    return n_nodes * FEATS_PER_NODE + 1 + (n_nodes if power else 0)


def node_idle_w(nd):
    return float(nd.get("idle_w", DEFAULT_IDLE_W))


def node_dyn_mj(nd):
    return float(nd.get("dyn_mj", DEFAULT_DYN_MJ))


DEFAULT_PROFILE = {
    "slo_ms": 100.0,
    "max_inflight": 32,
    "nodes": [  # from the Dec 14 S6 breakdown; replaced by calibrate.py output
        {"name": "node1", "svc_ms": 22.0, "svc_cv": 0.15, "pre_ms": 4.0, "post_ms": 2.0},
        {"name": "node2", "svc_ms": 18.0, "svc_cv": 0.15, "pre_ms": 4.0, "post_ms": 2.0},
        {"name": "node3", "svc_ms": 23.0, "svc_cv": 0.15, "pre_ms": 4.0, "post_ms": 2.0},
    ],
}


def load_profile(path=None):
    if path is None:
        return json.loads(json.dumps(DEFAULT_PROFILE))
    with open(path) as f:
        return json.load(f)


ENERGY_REF_MJ = 40.0  # typical dynamic energy per frame on these boards


def reward_for(e2e_ms, slo_ms, dropped, energy_mj=0.0, w_energy=0.0):
    """SLO-aligned reward. On-time frames earn 0.5..1 (faster is better). A late
    frame is a miss, like a skipped one, and costs at least as much (-1..-1.5),
    because it also delays the frames queued behind it. A skip/drop costs -1.
    Energy: minus w_energy * (dynamic energy of the frame / 40 mJ)."""
    if dropped:
        return -1.0  # skipped frames use no inference energy
    e = w_energy * energy_mj / ENERGY_REF_MJ
    if e2e_ms <= slo_ms:
        return float(1.0 - 0.5 * e2e_ms / slo_ms) - e          # on time: 0.5 .. 1.0, faster is better
    return float(-1.0 - 0.5 * min(1.0, (e2e_ms - slo_ms) / slo_ms)) - e  # late: -1.0 .. -1.5


class Scenario:
    """Load and events for one episode. Times in ms."""

    def __init__(self, duration_ms, total_fps, n_streams=20, mult=None,
                 events=None, seed=0):
        self.duration_ms = duration_ms
        self.total_fps = total_fps
        self.n_streams = n_streams
        self.mult = mult  # per-node static service multiplier (domain randomisation)
        self.events = events or []  # dicts: type, node, t0, t1, value
        self.seed = seed

    def service_mult(self, node, t):
        m = self.mult[node] if self.mult else 1.0
        for e in self.events:
            if e["node"] != node:
                continue
            if e["type"] == "capdrop" and e["t0"] <= t < e["t1"]:
                m *= e["value"]
            elif e["type"] == "thermal" and t >= e["t0"]:
                frac = min(1.0, (t - e["t0"]) / max(1.0, e["t1"] - e["t0"]))
                m *= 1.0 + (e["value"] - 1.0) * frac
        return m

    def extra_net(self, node, t):
        d = 0.0
        for e in self.events:
            if e["type"] == "netem" and e["node"] == node and e["t0"] <= t < e["t1"]:
                d += e["value"]
        return d

    def burst_fps(self, t):
        f = 0.0
        for e in self.events:
            if e["type"] == "burst" and e["t0"] <= t < e["t1"]:
                f += e["value"]
        return f


class EdgeSim:
    def __init__(self, profile, scenario, rng=None, power_feats=False):
        self.power_feats = power_feats
        self.p = profile
        self.sc = scenario
        self.n = len(profile["nodes"])
        self.slo = float(profile["slo_ms"])
        self.max_if = int(profile["max_inflight"])
        self.rng = rng or random.Random(scenario.seed)
        self.reset()

    # ---------------------------------------------------------------- state
    def reset(self):
        n = self.n
        self.t = 0.0
        self.ev = []  # heap of (time, seq, kind, payload)
        self.seq = 0
        self.inflight = [0] * n
        self.queue = [[] for _ in range(n)]
        self.busy = [False] * n
        self.svc_ewma = [INIT_SVC_MS] * n
        self.e2e_ewma = [INIT_E2E_MS] * n
        self.last_result = [0.0] * n
        self.rate_ewma = 0.0
        self.last_arrival = None
        self.frames = {}
        self.next_id = 0
        self.completed = []  # (decision_idx, e2e, dropped, energy_mj)
        self.decision_idx = 0
        self.shed = 0
        self.disp_rate = [0.0] * n   # decaying dispatch count (frames/s), see PWR_TAU_MS
        self.disp_t = [0.0] * n
        self.dispatch_log = []       # (decision idx, node) for every dispatched frame
        # periodic streams with random phase
        per = 1000.0 / max(1e-6, self.sc.total_fps / self.sc.n_streams)
        for k in range(self.sc.n_streams):
            self._push(self.rng.uniform(0, per), "arrive", ("base", k, per))
        # burst generator ticks every 10 ms and spawns Poisson extra frames
        if any(e["type"] == "burst" for e in self.sc.events):
            self._push(0.0, "burst_tick", None)

    def _push(self, t, kind, payload):
        self.seq += 1
        heapq.heappush(self.ev, (t, self.seq, kind, payload))

    def features(self):
        f = []
        now = self.t
        for i in range(self.n):
            inf = self.inflight[i]
            f.append(min(inf / INFLIGHT_NORM, 1.5))
            f.append(self.svc_ewma[i] / SVC_NORM_MS)
            f.append(min(self.e2e_ewma[i] / self.slo, 5.0))
            f.append(min((inf + 1) * self.svc_ewma[i] / self.slo, 5.0))
            stale = (now - self.last_result[i]) / STALE_NORM_MS if inf > 0 else 0.0
            f.append(min(max(stale, 0.0), 1.0))
        f.append(min(self.rate_ewma / RATE_NORM_FPS, 2.0))
        if self.power_feats:
            for i in range(self.n):
                nd = self.p["nodes"][i]
                f.append(min(max((self.pred_power(i) - node_idle_w(nd)) / PWR_NORM_W, 0.0), 2.0))
        return np.asarray(f, dtype=np.float32)

    def rate_now(self, i):
        return self.disp_rate[i] * math.exp(-(self.t - self.disp_t[i]) / PWR_TAU_MS)

    def pred_power(self, i, extra_fps=0.0):
        nd = self.p["nodes"][i]
        return node_idle_w(nd) + node_dyn_mj(nd) / 1000.0 * (self.rate_now(i) + extra_fps)

    # ---------------------------------------------------------------- loop
    def next_decision(self):
        """Advance to the next frame arrival. Returns features, or None at end."""
        while self.ev:
            t, _, kind, payload = heapq.heappop(self.ev)
            if t > self.sc.duration_ms:
                self.ev = []
                break
            self.t = t
            if kind == "arrive":
                tag, k, per = payload
                if tag == "base":
                    jitter = self.rng.uniform(-1.0, 1.0)
                    self._push(t + per + jitter, "arrive", payload)
                self._on_arrival()
                return self.features()
            elif kind == "burst_tick":
                extra = self.sc.burst_fps(t)
                if extra > 0:
                    for _ in range(self._poisson(extra * 0.01)):
                        self._push(t + self.rng.uniform(0, 10), "arrive", ("burst", -1, 0))
                self._push(t + 10.0, "burst_tick", None)
            elif kind == "at_node":
                self._enqueue(payload)
            elif kind == "done":
                self._on_done(payload)
            elif kind == "result":
                self._on_result(payload)
        return None

    def _poisson(self, lam):
        L, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.rng.random()
            if p <= L:
                return k
            k += 1

    def _on_arrival(self):
        if self.last_arrival is not None:
            dt = max(self.t - self.last_arrival, 0.05)
            self.rate_ewma += RATE_ALPHA * (1000.0 / dt - self.rate_ewma)
        self.last_arrival = self.t

    def apply(self, node):
        """Dispatch the frame that triggered the current decision.
        node == n means "shed": the frame is skipped at the scheduler."""
        idx = self.decision_idx
        self.decision_idx += 1
        if node >= self.n:
            self.completed.append((idx, None, True, 0.0))
            self.shed += 1
            return
        if self.inflight[node] > self.max_if:
            self.completed.append((idx, None, True, 0.0))
            return
        self.disp_rate[node] = self.rate_now(node) + 1000.0 / PWR_TAU_MS
        self.disp_t[node] = self.t
        self.dispatch_log.append((idx, node))
        fid = self.next_id
        self.next_id += 1
        self.frames[fid] = {"idx": idx, "node": node, "t0": self.t}
        self.inflight[node] += 1
        nd = self.p["nodes"][node]
        pre = nd["pre_ms"] + self.sc.extra_net(node, self.t) + self.rng.uniform(-0.5, 0.5)
        self._push(self.t + max(pre, 0.1), "at_node", fid)

    def _enqueue(self, fid):
        node = self.frames[fid]["node"]
        self.queue[node].append(fid)
        if not self.busy[node]:
            self._start(node)

    def _start(self, node):
        fid = self.queue[node].pop(0)
        self.busy[node] = True
        nd = self.p["nodes"][node]
        mean = nd["svc_ms"] * self.sc.service_mult(node, self.t)
        cv = nd.get("svc_cv", 0.15)
        sigma = math.sqrt(math.log(1 + cv * cv))
        mu = math.log(mean) - sigma * sigma / 2
        svc = self.rng.lognormvariate(mu, sigma)
        self.frames[fid]["svc"] = svc
        self._push(self.t + svc, "done", fid)

    def _on_done(self, fid):
        node = self.frames[fid]["node"]
        self.busy[node] = False
        if self.queue[node]:
            self._start(node)
        nd = self.p["nodes"][node]
        post = nd["post_ms"] + self.sc.extra_net(node, self.t) + self.rng.uniform(-0.3, 0.3)
        self._push(self.t + max(post, 0.1), "result", fid)

    def _on_result(self, fid):
        fr = self.frames.pop(fid)
        node = fr["node"]
        self.inflight[node] -= 1
        e2e = self.t - fr["t0"]
        self.svc_ewma[node] += EWMA_ALPHA * (fr["svc"] - self.svc_ewma[node])
        self.e2e_ewma[node] += EWMA_ALPHA * (e2e - self.e2e_ewma[node])
        self.last_result[node] = self.t
        energy = self.p["nodes"][node].get("energy_mj", ENERGY_REF_MJ) * self.sc.service_mult(node, self.t)
        self.completed.append((fr["idx"], e2e, False, energy))

    def drain(self):
        """Finish in-flight frames after the last arrival (no new decisions)."""
        while self.ev:
            t, _, kind, payload = heapq.heappop(self.ev)
            self.t = t
            if kind == "at_node":
                self._enqueue(payload)
            elif kind == "done":
                self._on_done(payload)
            elif kind == "result":
                self._on_result(payload)


# ---------------------------------------------------------------- baselines
class RoundRobin:
    name = "round_robin"

    def __init__(self, n):
        self.n, self.i = n, -1

    def act(self, f, sim):
        self.i = (self.i + 1) % self.n
        return self.i


class LeastInflight:
    name = "least_loaded"

    def act(self, f, sim):
        return int(np.argmin(sim.inflight))


class SED:
    """Shortest expected delay: argmin (in_flight + 1) * observed service time."""
    name = "sed"

    def act(self, f, sim):
        return int(np.argmin([(sim.inflight[i] + 1) * sim.svc_ewma[i] for i in range(sim.n)]))


class SEDShed:
    """SED, but skip the frame when even the best node is expected to miss the SLO."""
    name = "sed_shed"

    def act(self, f, sim):
        est = [(sim.inflight[i] + 1) * sim.svc_ewma[i]
               + sim.p["nodes"][i]["pre_ms"] + sim.p["nodes"][i]["post_ms"] for i in range(sim.n)]
        best = int(np.argmin(est))
        return sim.n if est[best] > sim.slo else best


class PowerBalanced:
    """Among nodes expected to meet the SLO, the one whose predicted board power after
    taking this frame is lowest; if none can meet the SLO, SED. Mirrors SubPowerBalanced in Go."""
    name = "power_balanced"

    def act(self, f, sim):
        est = [(sim.inflight[i] + 1) * sim.svc_ewma[i]
               + sim.p["nodes"][i]["pre_ms"] + sim.p["nodes"][i]["post_ms"] for i in range(sim.n)]
        ok = [i for i in range(sim.n) if est[i] <= sim.slo]
        if ok:
            return min(ok, key=lambda i: sim.pred_power(i, 1000.0 / PWR_TAU_MS))
        return int(np.argmin(est))


class RandomPolicy:
    name = "random"

    def __init__(self, n, seed=0):
        self.n, self.r = n, random.Random(seed)

    def act(self, f, sim):
        return self.r.randrange(self.n)


# ---------------------------------------------------------------- scenarios
def capacity_fps(profile, mult=None):
    return sum(1000.0 / (nd["svc_ms"] * (mult[i] if mult else 1.0))
               for i, nd in enumerate(profile["nodes"]))


def random_scenario(profile, rng, duration_ms=60000):
    n = len(profile["nodes"])
    mult = [rng.uniform(0.8, 1.25) for _ in range(n)]  # domain randomisation
    cap = capacity_fps(profile, mult)
    load = rng.uniform(0.2, 1.05) * cap
    events = []
    u = rng.random()
    node = rng.randrange(n)
    t0 = rng.uniform(10000, 30000)
    if u < 0.20:
        events.append({"type": "capdrop", "node": node, "t0": t0, "t1": t0 + rng.uniform(15000, 30000),
                       "value": rng.uniform(1.8, 3.0)})
    elif u < 0.35:
        events.append({"type": "netem", "node": node, "t0": t0, "t1": t0 + rng.uniform(15000, 30000),
                       "value": rng.uniform(15, 45)})
    elif u < 0.60:
        events.append({"type": "burst", "node": -1, "t0": t0, "t1": t0 + rng.uniform(8000, 20000),
                       "value": rng.uniform(0.4, 0.9) * cap})
    elif u < 0.70:
        events.append({"type": "thermal", "node": node, "t0": t0, "t1": duration_ms,
                       "value": rng.uniform(1.2, 1.5)})
    return Scenario(duration_ms, load, mult=mult, events=events, seed=rng.randrange(1 << 30))


def eval_scenarios(profile, duration_ms=60000):
    """Fixed scenarios used for every policy (same seeds)."""
    cap = capacity_fps(profile)
    out = {}
    for frac in (0.3, 0.6, 0.8, 0.95):
        out[f"steady_{int(frac*100)}"] = Scenario(duration_ms, frac * cap, seed=11)
    fast = int(np.argmin([nd["svc_ms"] for nd in profile["nodes"]]))
    out["capdrop_fast"] = Scenario(duration_ms, 0.7 * cap, seed=12, events=[
        {"type": "capdrop", "node": fast, "t0": 20000, "t1": 45000, "value": 2.5}])
    out["netem_fast"] = Scenario(duration_ms, 0.6 * cap, seed=13, events=[
        {"type": "netem", "node": fast, "t0": 20000, "t1": 45000, "value": 35.0}])
    out["burst"] = Scenario(duration_ms, 0.5 * cap, seed=14, events=[
        {"type": "burst", "node": -1, "t0": 20000, "t1": 35000, "value": 0.6 * cap}])
    out["thermal"] = Scenario(duration_ms, 0.7 * cap, seed=15, events=[
        {"type": "thermal", "node": fast, "t0": 10000, "t1": 60000, "value": 1.4}])
    return out


def run_episode(profile, scenario, policy, warmup_ms=5000):
    sim = EdgeSim(profile, scenario)
    times = []
    while True:
        f = sim.next_decision()
        if f is None:
            break
        times.append(sim.t)
        sim.apply(policy.act(f, sim))
    sim.drain()
    e2e, drops, sent, energy = [], 0, 0, 0.0
    for idx, lat, dropped, en in sim.completed:
        if times[idx] < warmup_ms:
            continue
        sent += 1
        energy += en
        if dropped:
            drops += 1
        else:
            e2e.append(lat)
    e2e = np.asarray(e2e) if e2e else np.asarray([0.0])
    slo = profile["slo_ms"]
    return {
        "sent": sent,
        "slo_pct": 100.0 * float(np.sum(e2e <= slo)) / max(sent, 1),
        "drop_pct": 100.0 * drops / max(sent, 1),
        "p50": float(np.percentile(e2e, 50)),
        "p95": float(np.percentile(e2e, 95)),
        "mj_per_ontime": energy / max(1.0, float(np.sum(e2e <= slo))),
    }
