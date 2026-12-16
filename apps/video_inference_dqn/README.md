# ASET inside fw-edge

This app lives at `apps/video_inference_dqn`. Run the scripts from that directory (`bash scripts/<name>.sh`). Go packages import `apps/video_inference_dqn/proto` (`package dqnproto`). The framework engine, resource monitor, and the Jetson video app are separate. MQTT here is the scheduler-to-compute experiment transport (`-transport mqtt`), not the framework bus.

# ASET: Adaptive Scheduling for Edge Video Analytics

ASET is a distributed real-time video analytics system for a cluster of NVIDIA Jetson boards. A central scheduler receives JPEG frames from many camera streams and sends each frame to one of several compute nodes, which run YOLO object detection with TensorRT and return bounding boxes. The scheduler's goal is to deliver as many frames as possible within a 100 ms end-to-end deadline.

This branch adds a two-level reinforcement learning (RL) scheduler, hand-written baseline policies, fixes to the measurement pipeline, and the scripts used to run and analyse the experiments. The previous DQN scheduler is kept for comparison.

## Contents

1. [Cluster](#cluster)
2. [Architecture](#architecture)
3. [Frame pipeline and latency stages](#frame-pipeline-and-latency-stages)
4. [Scheduling policies](#scheduling-policies)
5. [Previous RL scheduler and new RL scheduler](#previous-rl-scheduler-and-new-rl-scheduler)
6. [Results](#results)
7. [Pipeline fixes](#pipeline-fixes)
8. [Getting started](#getting-started)
9. [Running experiments](#running-experiments)
10. [Training the RL scheduler](#training-the-rl-scheduler)
11. [Repository structure](#repository-structure)
12. [Limitations](#limitations)

## Cluster

All results in this document were measured on three Jetson Orin Nano boards on one LAN (round-trip time about 0.4 ms).

| Board | Role | Power mode | Ports |
| --- | --- | --- | --- |
| nvidia2 (node1) | scheduler, load generator, compute node | 15 W | scheduler 9998; compute gRPC 9997 |
| nvidia1 (node2) | compute node (fastest) | MAXN SUPER | compute gRPC 9997 |
| nvidia3 (node3) | compute node | 15 W | compute gRPC 9997 |

Each compute node runs a Go gRPC server (`compute_bin`) and a Python YOLO worker (`compute/edge-compute-yolo/main.py`) connected over local TCP (port 5000) and a tracker gRPC channel (port 5005). The model is YOLO11n, exported to a TensorRT FP16 engine built on each board (input 640 x 640).

Measured per-frame decode plus inference time: about 16.7 ms on node2 and 20 to 21 ms on node1 and node3. Total cluster capacity is about 156 frames per second (FPS).

## Architecture

```
  20 camera streams (Go load generator, or Next.js frontend on the frontend branch)
                         |  gRPC / WebSocket, JPEG frames
                         v
  +------------------------------------------------------+
  |  Scheduler (Go), port 9998, on nvidia2                |
  |   - computes 16 state features per decision           |
  |   - two-level RL selects a policy every 500 ms        |
  |   - the selected policy routes or skips each frame    |
  |   - logs per-frame stage timings and decisions        |
  +----------+-------------------+-------------------+----+
             | gRPC              | gRPC              | gRPC
             v                   v                   v
     +---------------+   +---------------+   +---------------+
     | node1         |   | node2         |   | node3         |
     | nvidia2, 15 W |   | nvidia1, MAXN |   | nvidia3, 15 W |
     | YOLO11n TRT   |   | YOLO11n TRT   |   | YOLO11n TRT   |
     +---------------+   +---------------+   +---------------+
             |                   |                   |
             +---- boxes (x1, y1, x2, y2, class, confidence) ----> client
```

The previous DQN scheduler ran as a separate Python service (`scheduler/dqn_service.py`, port 5010) queried by the scheduler over HTTP. The new RL scheduler runs inside the Go scheduler process.

## Frame pipeline and latency stages

Every frame is timed at nine stages. The scheduler writes one row per frame to `frame_stages.csv`.

| Stage | Description |
| --- | --- |
| S1 | client to scheduler (network) |
| S2 | scheduling decision |
| S3 | scheduler to compute node (gRPC) |
| S4 | compute node to Python worker (local TCP) |
| S5 | JPEG decode and queue wait before inference |
| S6 | YOLO inference (pre-processing, TensorRT, NMS) |
| S7 | Python worker to compute node |
| S8 | compute node to scheduler (gRPC) |
| S9 | scheduler to client (network) |

S6 depends on the board and is almost unaffected by scheduling. S5 contains the queue wait and is the stage that scheduling controls.

## Scheduling policies

The policy is selected with the scheduler flag `-policy`.

| `-policy` | Name | Rule |
| --- | --- | --- |
| -1 | Previous DQN | external PyTorch DQN chooses node1, node2 or greedy (see below) |
| 2 | Previous greedy | node with the best weighted score of reported metrics |
| 0, 1, 4 | Pin | every frame to node1, node2 or node3 |
| 3 | Round-robin | nodes in turn |
| 5 | Least-loaded | node with the fewest frames in flight |
| 6 | SED | shortest expected delay: argmin over nodes of (n_i + 1) x S_i |
| 7 | SED+skip | SED, but skip the frame if even the best node is predicted to miss the deadline |
| 8, 9 | Per-frame RL (DDQN, DQN) | a network chooses node1, node2, node3 or skip for every frame |
| 10, 11 | Two-level RL (DDQN, DQN) | a network chooses one of four policies every 500 ms (main contribution) |

Here n_i is the number of frames in flight on node i and S_i is an exponentially weighted moving average of its measured service time.

## Previous RL scheduler and new RL scheduler

| | Previous DQN (`-policy -1`) | Two-level RL (`-policy 10`, `11`) |
| --- | --- | --- |
| Runs in | separate Python service, queried over HTTP | inside the Go scheduler (`internal/scheduler/rlpolicy.go`) |
| State | 18 values: CPU, memory, temperature, frames in flight, latency and throughput per node | 16 values: per node frames in flight, service time, recent latency relative to the deadline, predicted delay relative to the deadline, information age; plus arrival rate |
| Actions | 3: send to node1, send to node2, greedy | 4 policies: least-loaded, SED, SED+skip, energy-first |
| Decision frequency | queried in the background; each frame reuses the latest answer | every 500 ms; the selected policy routes each frame |
| Deadline awareness | none | in the state and in the reward |
| Frame skipping | not possible | through SED+skip |
| Network | 18-128-128-3 (PyTorch) | 16-64-64-4 (exported to JSON, evaluated in Go) |
| Training | trained for the earlier Jetson Nano cluster; training code not included | trained offline in a simulator calibrated on the Orin Nano boards (`rl/`) |
| Decision cost | about 1.5 ms per HTTP query | about 0.01 ms |

### State features of the new RL scheduler

For each node i, with deadline D = 100 ms:

| Feature | Definition | Normalisation |
| --- | --- | --- |
| Frames in flight | n_i | / 32, capped at 1.5 |
| Service time | EWMA of measured decode plus inference time | / 50 ms |
| Recent latency | EWMA of end-to-end latency | / D, capped at 5 |
| Predicted delay | (n_i + 1) x service time | / D, capped at 5 |
| Information age | time since the node's last result, if it has frames in flight | / 1000 ms, capped at 1 |

The arrival rate (EWMA, normalised by 200 FPS) is the sixteenth feature. Moving averages use a factor of 0.1 per completed frame (0.02 per arrival for the rate). The same definitions are implemented in `rl/edge_sim.py` and `internal/scheduler/rlpolicy.go`.

### Reward

For a frame with end-to-end latency L, deadline D and inference energy E (mJ), with energy weight w = 0.1:

```
on time  (L <= D):  r =  1 - 0.5 * L / D                       - w * E / 40
late     (L >  D):  r = -1 - 0.5 * min(1, (L - D) / D)         - w * E / 40
skipped:            r = -1
```

A late frame is penalised more than a skipped frame because it also delays the frames queued behind it. The reward of one two-level decision is the mean reward of the frames routed during its 500 ms interval.

### Learning algorithm

Both DQN and double DQN (DDQN) are provided. The network is trained to minimise the Huber loss between Q(s, a) and the target

```
DQN:   y = r + gamma * max_a' Q_target(s', a')
DDQN:  y = r + gamma * Q_target(s', argmax_a' Q(s', a'))
```

with experience replay and a periodically copied target network. Training hyperparameters for the two-level model:

| Parameter | Value |
| --- | --- |
| Episodes | 300, each 60 s of simulated time |
| Discount factor gamma | 0.9 |
| Optimiser | Adam, learning rate 3e-4 |
| Batch size | 64 |
| Updates per episode | 300 |
| Target network update | every 300 updates |
| Replay buffer | 200,000 transitions |
| Exploration | epsilon from 1.0 to 0.05 over the first 60 % of episodes |

Each training episode randomises node speeds (factor 0.8 to 1.25), load (20 % to 105 % of capacity) and one event: node slowdown, added network delay, load burst, gradual thermal slowdown, or none. During evaluation on the cluster the model is frozen (epsilon = 0).

## Results

All runs: 20 streams, 640 x 480 JPEG frames, 100 ms deadline, three Orin Nano boards as described above. "On time" is the share of frames sent after a 10 s warm-up whose result arrived within 100 ms.

### Previous DQN compared with two-level RL (DDQN), steady load

| Load | On time | p50 latency | p95 latency | S5 queue wait | Frames refused |
| --- | --- | --- | --- | --- | --- |
| 40 FPS | 100 % to 100 % | 23 to 23 ms | 32 to 31 ms | 4 to 3 ms | 0 to 0 |
| 80 FPS | 48 % to 100 % | 106 to 26 ms | 348 to 36 ms | 103 to 6 ms | 0 to 0 |
| 120 FPS | 34 % to 99.9 % | 181 to 31 ms | 502 to 40 ms | 169 to 9 ms | 102 to 0 |
| 150 FPS | 8 % to 99.6 % | 248 to 50 ms | 565 to 79 ms | 232 to 32 ms | 1,169 to 0 |

At 150 FPS the two-level RL skipped 15 of 10,480 frames deliberately. S6 (inference) is about 19 ms in all runs, so the difference comes from routing.

### All policies, frames within 100 ms

| Policy | Steady 150 FPS (mean of 3) | Load bursts (100 to 200 FPS) | +35 ms delay to node2 | Real video, 100 FPS |
| --- | --- | --- | --- | --- |
| Previous DQN | 7.5 % | 24.1 % | 39.4 % | 27.7 % |
| Previous greedy | 19.0 % | 30.2 % | 49.2 % | 46.2 % |
| Round-robin | 33.3 % | 55.2 % | 99.99 % | not run |
| Least-loaded | 99.6 % | 55.4 % | 99.95 % | not run |
| SED | 66.6 % | 55.7 % | 99.99 % | 99.97 % |
| SED+skip | 99.8 % | 89.4 % | 99.99 % | 98.7 % |
| Per-frame RL (DQN) | 99.6 % | 87.5 % | 99.93 % | 96.8 % |
| Two-level RL (DQN) | 99.8 % | 88.1 % | 99.97 % | 99.9 % |
| Two-level RL (DDQN) | 99.8 % | 89.2 % | 99.99 % | not run |

The dynamic scenarios use one run each. In the burst scenario the offered load exceeds cluster capacity, so all policies lose about 10 % of frames; policies that can skip late frames keep p95 latency below 100 ms (85 to 98 ms), while the others reach 585 to 715 ms. Real-video runs use 640 x 360 frames from 20 traffic and crowd videos.

The two-level RL matches the best fixed policy in every scenario tested, while each other fixed policy falls behind in at least one. It does not outperform SED+skip: at high load it selects SED+skip for most frames (about 94 % at 150 FPS).

## Pipeline fixes

These changes apply to every policy, including the previous DQN, so that all policies are measured under the same conditions.

| Component | Issue | Fix |
| --- | --- | --- |
| `scheduler/dqn_service.py` | every request failed with an error (missing `global EPSILON`), so the scheduler always fell back to node1 | fixed; added `--eval` mode without exploration |
| `compute/edge-compute-yolo/main.py` | queue of 5 frames that silently discarded the oldest frame | blocking queue (default 64); queue wait is now measured in S5 |
| `benchmark/main.go` | all streams sent frames at the same instant | random start phase per stream; per-frame CSV and JSON summary; real JPEG input |
| `internal/scheduler/scheduler.go` | stage averages included warm-up; no per-frame log | per-frame `frame_stages.csv`, per-decision `decisions.csv`, one-second statistics window, in-flight limit (`-max-inflight`) |
| `compute/main.go` | power value estimated from CPU load when no sensor was read | reads the INA3221 power sensor; reports -1 if unavailable |

## Getting started

Requirements: JetPack 6 with TensorRT and CUDA on every board; Go 1.21 or later on nvidia1; Python 3.10 with `ultralytics`, `opencv-python`, `grpcio` and `numpy`. Board addresses, user names and paths are set in `scripts/cluster.env`.

```bash
# On nvidia1 (node1), from apps/video_inference_dqn:

# 1. Check software versions and dependencies (run on each board)
bash scripts/00_check_node.sh

#    Build the Go binaries, copy them to the peers, and build a TensorRT engine on every board
bash scripts/01_sync_and_build.sh

# 2. Start YOLO and the compute server on all three boards
bash scripts/02_start_nodes.sh start

# 3. Start the scheduler with the two-level RL (DDQN)
source scripts/cluster.env
./scheduler_bin -policy 10 -meta-model rl/meta_ddqn_policy.json -epsilon 0 -epsilon-min 0 \
  -max-inflight 32 -node1-addr $NODE1 -node2-addr $NODE2 -node3-addr $NODE3

# 4. Send load: 20 streams at 6 FPS each (120 FPS) for 70 s
./benchmark_bin -streams 20 -fps 6 -duration 70 -warmup 10 -out frames.csv -summary summary.json

# Stop the compute nodes
bash scripts/02_start_nodes.sh stop
```

The Next.js multi-stream frontend (branch `frontend`) connects to `ws://<scheduler-address>:9998` and can be used instead of the load generator for demonstrations.

## Running experiments

`scripts/03_run.sh` performs one complete run: it starts the scheduler with the given policy, runs the load generator, and stores everything in `results/<label>/` (summary, per-frame latencies, stage timings, decisions, scheduler metrics, and power logs from all boards).

```bash
# bash scripts/03_run.sh <label> <policy> <streams> [duration_s] [fps_per_stream] [scheduler flags]
bash scripts/03_run.sh test_p10_120fps 10 20 70 6 -no-failover
```

| Script | Purpose |
| --- | --- |
| `scripts/04_sweeps.sh` | single-node capacity characterisation |
| `scripts/05_dynamic.sh` | dynamic scenarios: load bursts, added network delay, GPU clock cap |
| `scripts/06_eval.sh` | full evaluation: all policies, steady loads of 40 to 150 FPS and dynamic scenarios, with repetitions |
| `scripts/07_remaining.sh`, `scripts/09_quick_interf.sh` | additional runs (two-level RL, real video, co-located GPU job) |
| `scripts/analyze.py` | aggregates all runs into `results/summary.csv` and draws comparison figures |
| `plot_overheads.py` | per-stage latency breakdown of one run |
| `scheduler/plot_metrics.py` | scheduler metrics dashboard of one run |
| `scripts/plot_decisions.py` | per-second routing decisions and, for two-level RL, the selected policy |

Detailed operating notes are in `scripts/RUNBOOK.md`.

## Training the RL scheduler

```bash
# Calibrate the simulator from measured runs (service time, transfer time and energy per node)
python3 rl/calibrate.py results --slo-ms 100 --out rl/profile.json

# Two-level RL (main model)
python3 rl/train_meta.py --algo ddqn --profile rl/profile.json --out rl/meta_ddqn_policy.json
python3 rl/train_meta.py --algo dqn  --profile rl/profile.json --out rl/meta_dqn_policy.json

# Per-frame RL
python3 rl/train_dqn.py --algo ddqn --profile rl/profile.json --out rl/ddqn_policy.json
python3 rl/train_dqn.py --algo dqn  --profile rl/profile.json --out rl/dqn_policy.json
```

Training uses NumPy only and takes a few minutes on a CPU. `rl/finetune_real.py` can refine a model from decisions logged on the cluster.

## Repository structure

```
scheduler/            scheduler entry point, previous DQN service, metrics dashboard
compute/              compute node server and Python YOLO worker
benchmark/            multi-stream load generator
internal/scheduler/
  scheduler.go        scheduling, policies, statistics and logging
  rlpolicy.go         RL models, state features, SED and two-level policy selection
rl/                   simulator, calibration, training scripts and trained models
scripts/              cluster setup, experiment runs and analysis
plot_overheads.py     per-stage latency breakdown
```

## Limitations

- The RL models are trained in simulation and frozen on the cluster; they have not yet been fine-tuned on real data.
- Dynamic-scenario results are from a single run per policy; further repetitions are in progress.
- A co-located second YOLO job on node2 did not measurably slow it, so a stronger node-slowdown scenario is still needed.
- Measurements over the remote link (frontend on a laptop) are dominated by network latency (about 33 ms per frame for S1), so all reported results use the load generator on the cluster LAN.
