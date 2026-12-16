# ICFEC 2027 runbook (Dec 14 – Dec 20)

Run everything from the main board, inside `apps/video_inference_dqn` of the fw-edge checkout (`bash scripts/<name>.sh`). Peers receive a copy of the repo as `~/fw-edge`. Edit `scripts/cluster.env` first (peer user@IP list). The engine and the Jetson video app are not part of these runs.

## 0. Once: passwordless SSH and sudo (5 min)
```bash
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519   # skip if it exists
ssh-copy-id <user>@10.237.19.101 ; ssh-copy-id <user>@10.237.19.103
# on EACH Orin, for the dynamic scenarios:
echo "$USER ALL=(root) NOPASSWD: /usr/sbin/nvpmodel, /usr/sbin/tc" | sudo tee /etc/sudoers.d/bench
```

## 1. Bring-up

C2 path (edge actor on each board, one compute container per board):

```bash
docker compose -f compose.engine.yaml up -d          # on the controller, once
bash scripts/01_sync_and_build.sh                    # TensorRT engine on each board; rsyncs this repo
bash scripts/02_start_nodes.sh start                 # actors, then POST /api/v1/deploy placement=each
bash scripts/03_run.sh smoke_greedy 2 8 60
```

`02_start_nodes.sh native` is the bare-metal `compute_bin` path. `03_run.sh` still starts `scheduler_bin` on this board and reads compute addresses from the engine when `ENGINE_URL` answers.

## 1b. Previous bare-metal bring-up
```bash
bash scripts/00_check_node.sh                 # also run it on both peers; save the output for the paper's testbed table
rm -f yolo11n.engine                          # only if nvidia1's engine was copied from another board
bash scripts/01_sync_and_build.sh             # builds the Go binaries once, syncs, builds an FP16 engine on each board
bash scripts/02_start_nodes.sh                # starts YOLO + compute on all 3; check every "metrics:" line is non-empty
bash scripts/03_run.sh smoke_greedy 2 8 60    # 8 streams x 30 FPS, greedy policy
bash scripts/03_run.sh smoke_dqn   -1 8 60    # fixed DQN sidecar in eval mode
python3 scripts/analyze.py                    # results/summary.csv: loss_pct should be ~0; node1/2/3_share_pct > 0 for greedy
```
Check `results/smoke_*/scheduler.log` to confirm three nodes are listed, and `compute.log` on each board for `Power sensor:` (not WARNING).

## 2. Experiments
| What | Command | Time |
|---|---|---|
| Capacity curve per power mode (node2) | set the mode on .101 (`sudo nvpmodel -m <id>`), then `bash scripts/04_sweeps.sh char 15W`, repeat with `7W` | ~10 min per mode |
| Policy comparison, 3 reps | set the heterogeneous modes first, then `bash scripts/04_sweeps.sh policy het` | ~2.5 h |
| Thermal drift | `bash scripts/04_sweeps.sh thermal t25` | 25 min |
| Capacity drop mid-run | `bash scripts/05_dynamic.sh capdrop <policy> 12 v1 <low_id> <high_id>` per policy | 3 min each |
| WAN delay on node2 | `bash scripts/05_dynamic.sh netem <policy> 12 v1` | 3 min each |
| Bursts | `bash scripts/05_dynamic.sh burst <policy> 6 v1` | 3 min each |

Policies: `3` round-robin, `5` least in-flight, `2` greedy, `-1` DQN, `-2` DDQN, `0/1/4` pin node1/2/3.
All baselines run with `-no-failover`; learned policies run with epsilon 0 (eval).

For real video frames instead of the synthetic one: extract JPEGs (`ffmpeg -i traffic.mp4 -vf scale=640:-1 -q:v 4 frames/%05d.jpg`) and `export JPEG_DIR=$PWD/frames` before running.

## 3. Figures
```bash
python3 scripts/analyze.py      # -> results/summary.csv and results/figures/*.pdf
```

## Power-aware policies and MQTT (commits 192892f and 9b2c662)
- Policies `12` (power-balanced), `13` (power-aware two-level DDQN) and `14` (power-aware two-level DQN). Models: `rl/meta_ddqn_power.json`, `rl/meta_dqn_power.json`.
- `-transport mqtt` sends frames on `aset/node/<node>/frames` and results on `aset/results/<node>`. Start the broker with `bash scripts/10_broker.sh start` before `02_start_nodes.sh`. gRPC remains the default.
- `scripts/11_transport_matrix.sh` crosses transport, policy, clients, and load. `scripts/12_power_char.sh` and `scripts/power_char.py` measure board power. `scripts/13_gpu_max.sh` saturates each TensorRT engine.

## What changed in the code (and why)
- `cmd/scheduler/dqn_service.py`: missing `global EPSILON` caused every `/predict` to raise UnboundLocalError → HTTP 500. Added `--eval`.
- `internal/scheduler/scheduler.go`: non-200 sidecar replies are now errors (the Go side used to decode `action=0` from the 500 body, so "DQN" pinned Node 1). New forced policies 3 (round-robin), 4 (pin last node), 5 (least in-flight). `DisableFailover` flag. `SetExploration`.
- `cmd/scheduler/main.go`: `-epsilon`, `-epsilon-min`, `-no-failover` flags; startup log of the config.
- `cmd/benchmark/main.go`: `-streams`, `-warmup`, `-out` (per-frame CSV), `-summary` (p50/p95/p99, loss, goodput), `-jpeg-dir`.
- `cmd/compute/main.go`: the INA3221 path is found by glob. If no sensor is found, power is -1 instead of the old estimate `5 + 5·CPU%`.
