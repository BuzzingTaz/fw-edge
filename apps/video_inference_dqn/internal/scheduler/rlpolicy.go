package scheduler

// Per-frame learned scheduling (DQN / Double-DQN) and the queueing baselines
// it is compared against (SED, SED with load shedding).
//
// The feature vector and EWMA rules MUST stay identical to rl/edge_sim.py
// (EdgeSim.features / _on_result / _on_arrival). The exported model JSON
// carries the constants, and LoadRLModel refuses a model whose layout differs.

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"
)

// ShedNode is returned by the selector when the frame should be skipped.
const ShedNode = "__shed__"

// Forced policy numbers handled here.
const (
	PolicySED      = 6
	PolicySEDShed  = 7
	PolicyRL       = 8
	PolicyMetaRL   = 10 // two-level: RL picks one of the sub-policies below every interval
	PolicyPowerBal = 12 // fixed baseline: always the power-balanced sub-policy
)

// Sub-policies the two-level agent chooses between (index = dashboard "Policy k").
const (
	SubLeastLoaded   = 0
	SubSED           = 1
	SubSEDShed       = 2
	SubEnergyFirst   = 3
	SubPowerBalanced = 4 // power-aware models only: lowest predicted board power among nodes meeting the SLO
)

// Power model defaults (overridden by idle_w / dyn_mj in the model JSON). Mirrors rl/edge_sim.py.
const (
	defaultIdleW = 4.7
	defaultDynMJ = 50.0
)

type rlConstants struct {
	EWMAAlpha    float64 `json:"ewma_alpha"`
	RateAlpha    float64 `json:"rate_alpha"`
	InflightNorm float64 `json:"inflight_norm"`
	SvcNormMs    float64 `json:"svc_norm_ms"`
	StaleNormMs  float64 `json:"stale_norm_ms"`
	RateNormFPS  float64 `json:"rate_norm_fps"`
	InitSvcMs    float64 `json:"init_svc_ms"`
	InitE2EMs    float64 `json:"init_e2e_ms"`
	PwrTauMs     float64 `json:"pwr_tau_ms"` // power-aware models (feature_version 2)
	PwrNormW     float64 `json:"pwr_norm_w"`
}

type rlLayer struct {
	W [][]float64 `json:"W"`
	B []float64   `json:"b"`
}

type rlNodeInfo struct {
	Name     string  `json:"name"`
	EnergyMJ float64 `json:"energy_mj"`
	DecodeMs float64 `json:"decode_ms"` // added to observed YOLO time = service time used in the simulator
	PreMs    float64 `json:"pre_ms"`
	PostMs   float64 `json:"post_ms"`
	IdleW    float64 `json:"idle_w"` // measured board idle power (W)
	DynMJ    float64 `json:"dyn_mj"` // measured dynamic energy per frame (mJ)
}

// RLModel is the JSON exported by rl/train_dqn.py.
type RLModel struct {
	Algo         string       `json:"algo"`
	Type         string       `json:"type"` // "" = per-frame, "meta" = two-level
	IntervalMs   float64      `json:"interval_ms"`
	SubPolicies  []string     `json:"sub_policies"`
	NNodes       int          `json:"n_nodes"`
	NActions     int          `json:"n_actions"`
	FeatsPerNode int          `json:"feats_per_node"`
	PowerFeats   bool         `json:"power_feats"` // feature_version 2: + one predicted-power feature per node
	SLOMs        float64      `json:"slo_ms"`
	Constants    rlConstants  `json:"constants"`
	Layers       []rlLayer    `json:"layers"`
	Nodes        []rlNodeInfo `json:"nodes"`
}

type rlNodeStats struct {
	svcEWMA    float64
	e2eEWMA    float64
	lastResult time.Time
	dispRate   float64   // decaying dispatch count (frames/s), time constant pwrTauMs
	dispT      time.Time // time of the last dispatch to this node
}

var (
	rlMu          sync.Mutex
	rlModel       *RLModel
	rlConst       = rlConstants{0.1, 0.02, 32, 50, 1000, 200, 20, 50, 1000, 3}
	rlSLO         = 100.0
	rlNodeOffsets = map[string]rlNodeInfo{}
	rlStats       = map[string]*rlNodeStats{}
	rlRate        float64
	rlLastArrival time.Time
	rlEpsilon     float64
	rlRand        = rand.New(rand.NewSource(time.Now().UnixNano()))

	pwrTauMs = 1000.0
	pwrNormW = 3.0

	metaModel  *RLModel
	metaCur    = SubSED
	metaNext   time.Time
	metaPeriod = 500 * time.Millisecond

	decisionMu  sync.Mutex
	decisionCSV *ReopeningCSV
)

func (s *Scheduler) parseModel(path string) (*RLModel, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m RLModel
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.NNodes != len(s.nodes) {
		return nil, fmt.Errorf("model trained for %d nodes, scheduler has %d", m.NNodes, len(s.nodes))
	}
	want := m.NNodes*5 + 1
	if m.PowerFeats {
		want += m.NNodes
	}
	if m.FeatsPerNode != 5 || len(m.Layers) == 0 || len(m.Layers[0].W) != want {
		return nil, fmt.Errorf("model feature layout does not match this scheduler (feature_version 1 or 2)")
	}
	if m.NActions == 0 {
		m.NActions = len(m.Layers[len(m.Layers)-1].B)
	}
	return &m, nil
}

// LoadMetaModel loads a two-level model exported by rl/train_meta.py (used by -policy 10).
func (s *Scheduler) LoadMetaModel(path string) error {
	m, err := s.parseModel(path)
	if err != nil {
		return err
	}
	if m.Type != "meta" || !(m.NActions == 4 || (m.NActions == 5 && m.PowerFeats)) {
		return fmt.Errorf("%s is not a two-level model with 4 sub-policies (or 5 for a power-aware model)", path)
	}
	rlMu.Lock()
	defer rlMu.Unlock()
	metaModel = m
	rlConst = m.Constants
	if m.SLOMs > 0 {
		rlSLO = m.SLOMs
	}
	if m.IntervalMs > 0 {
		metaPeriod = time.Duration(m.IntervalMs * float64(time.Millisecond))
	}
	if m.Constants.PwrTauMs > 0 {
		pwrTauMs = m.Constants.PwrTauMs
	}
	if m.Constants.PwrNormW > 0 {
		pwrNormW = m.Constants.PwrNormW
	}
	for _, n := range m.Nodes {
		rlNodeOffsets[n.Name] = n
	}
	return nil
}

// metaChoose returns the active sub-policy, re-deciding every metaPeriod.
func (s *Scheduler) metaChoose(feats []float64) int {
	rlMu.Lock()
	defer rlMu.Unlock()
	if metaModel == nil {
		return SubSED
	}
	now := time.Now()
	if now.After(metaNext) {
		x := feats
		if metaModel.PowerFeats {
			x = append(append([]float64{}, feats...), s.powerFeaturesLocked(now)...)
		}
		q := rlForward(metaModel, x)
		best := 0
		for j := range q {
			if q[j] > q[best] {
				best = j
			}
		}
		metaCur = best
		metaNext = now.Add(metaPeriod)
	}
	return metaCur
}

// runSubPolicy routes one frame with sub-policy k. Returns a node or ShedNode.
func (s *Scheduler) runSubPolicy(k int) string {
	switch k {
	case SubLeastLoaded:
		best := s.nodes[0]
		bestIF := s.GetInFlight(best)
		for _, n := range s.nodes[1:] {
			if v := s.GetInFlight(n); v < bestIF {
				best, bestIF = n, v
			}
		}
		return best
	case SubSEDShed:
		return s.selectByPolicy(PolicySEDShed, nil)
	case SubPowerBalanced:
		now := time.Now()
		rlMu.Lock()
		slo := rlSLO
		pick, pickP := "", 0.0
		for _, node := range s.nodes {
			st := rlStatsFor(node)
			off := rlNodeOffsets[node]
			d := float64(s.GetInFlight(node)+1)*st.svcEWMA + off.PreMs + off.PostMs
			if d > slo {
				continue
			}
			p := rlPredPowerLocked(node, now, 1000.0/pwrTauMs)
			if pick == "" || p < pickP {
				pick, pickP = node, p
			}
		}
		rlMu.Unlock()
		if pick != "" {
			return pick
		}
		n, _ := s.pickSED()
		return n
	case SubEnergyFirst:
		rlMu.Lock()
		slo := rlSLO
		type cand struct {
			name   string
			d, emj float64
		}
		var cs []cand
		for _, node := range s.nodes {
			st := rlStatsFor(node)
			off := rlNodeOffsets[node]
			e := off.EnergyMJ
			if e <= 0 {
				e = 40
			}
			cs = append(cs, cand{node, float64(s.GetInFlight(node)+1)*st.svcEWMA + off.PreMs + off.PostMs, e})
		}
		rlMu.Unlock()
		pick, pickE := "", 0.0
		for _, c := range cs {
			if c.d < 0.5*slo && (pick == "" || c.emj < pickE) {
				pick, pickE = c.name, c.emj
			}
		}
		if pick != "" {
			return pick
		}
		n, _ := s.pickSED()
		return n
	default:
		n, _ := s.pickSED()
		return n
	}
}

// LoadRLModel loads weights and constants exported by rl/train_dqn.py.
func (s *Scheduler) LoadRLModel(path string, epsilon float64) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var m RLModel
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	if m.NNodes != len(s.nodes) {
		return fmt.Errorf("model trained for %d nodes, scheduler has %d", m.NNodes, len(s.nodes))
	}
	if m.FeatsPerNode != 5 || len(m.Layers) == 0 || len(m.Layers[0].W) != m.NNodes*5+1 {
		return fmt.Errorf("model feature layout does not match this scheduler (feature_version 1)")
	}
	if m.NActions == 0 {
		m.NActions = len(m.Layers[len(m.Layers)-1].B)
	}
	rlMu.Lock()
	defer rlMu.Unlock()
	rlModel = &m
	rlConst = m.Constants
	if m.SLOMs > 0 {
		rlSLO = m.SLOMs
	}
	for _, n := range m.Nodes {
		rlNodeOffsets[n.Name] = n
	}
	rlEpsilon = epsilon
	return nil
}

// SetSchedulingSLO sets the SLO used by the SED-shed baseline when no model is loaded.
func SetSchedulingSLO(ms float64) {
	rlMu.Lock()
	if ms > 0 {
		rlSLO = ms
	}
	rlMu.Unlock()
}

func rlStatsFor(node string) *rlNodeStats {
	st, ok := rlStats[node]
	if !ok {
		st = &rlNodeStats{svcEWMA: rlConst.InitSvcMs, e2eEWMA: rlConst.InitE2EMs}
		rlStats[node] = st
	}
	return st
}

// rlObserveArrival updates the arrival-rate EWMA (call once per incoming frame).
func rlObserveArrival() {
	rlMu.Lock()
	now := time.Now()
	if !rlLastArrival.IsZero() {
		dt := math.Max(float64(now.Sub(rlLastArrival).Microseconds())/1000.0, 0.05)
		rlRate += rlConst.RateAlpha * (1000.0/dt - rlRate)
	}
	rlLastArrival = now
	rlMu.Unlock()
}

// rlObserveResult updates per-node EWMAs when a result returns.
// svc = observed YOLO time + calibrated decode time; e2e = dispatch -> result (S2..S8).
func rlObserveResult(node string, yoloMs, e2eMs float64) {
	rlMu.Lock()
	st := rlStatsFor(node)
	svc := yoloMs + rlNodeOffsets[node].DecodeMs
	if svc > 0 {
		st.svcEWMA += rlConst.EWMAAlpha * (svc - st.svcEWMA)
	}
	if e2eMs > 0 {
		st.e2eEWMA += rlConst.EWMAAlpha * (e2eMs - st.e2eEWMA)
	}
	st.lastResult = time.Now()
	rlMu.Unlock()
}

// rlObserveDispatch updates a node's decaying dispatch count (call once per dispatched frame).
// Identical to EdgeSim.apply / rate_now in rl/edge_sim.py.
func rlObserveDispatch(node string) {
	rlMu.Lock()
	st := rlStatsFor(node)
	now := time.Now()
	st.dispRate = rlRateNowLocked(st, now) + 1000.0/pwrTauMs
	st.dispT = now
	rlMu.Unlock()
}

func rlRateNowLocked(st *rlNodeStats, now time.Time) float64 {
	if st.dispT.IsZero() {
		return 0
	}
	dt := float64(now.Sub(st.dispT).Microseconds()) / 1000.0
	return st.dispRate * math.Exp(-dt/pwrTauMs)
}

func nodeIdleW(node string) float64 {
	if v := rlNodeOffsets[node].IdleW; v > 0 {
		return v
	}
	return defaultIdleW
}

func nodeDynMJ(node string) float64 {
	if v := rlNodeOffsets[node].DynMJ; v > 0 {
		return v
	}
	return defaultDynMJ
}

// rlPredPowerLocked: predicted board power (W) = idle + dyn_mJ/1000 * (dispatch rate + extra fps).
func rlPredPowerLocked(node string, now time.Time, extraFPS float64) float64 {
	st := rlStatsFor(node)
	return nodeIdleW(node) + nodeDynMJ(node)/1000.0*(rlRateNowLocked(st, now)+extraFPS)
}

// PredictedPower returns each node's predicted board power (W), for logging.
func (s *Scheduler) PredictedPower() map[string]float64 {
	rlMu.Lock()
	defer rlMu.Unlock()
	now := time.Now()
	out := make(map[string]float64, len(s.nodes))
	for _, n := range s.nodes {
		out[n] = rlPredPowerLocked(n, now, 0)
	}
	return out
}

// powerFeaturesLocked: one feature per node, (predicted power - idle) / pwrNormW, capped at 2.
// Caller holds rlMu. Identical to the power part of EdgeSim.features.
func (s *Scheduler) powerFeaturesLocked(now time.Time) []float64 {
	f := make([]float64, 0, len(s.nodes))
	for _, node := range s.nodes {
		v := (rlPredPowerLocked(node, now, 0) - nodeIdleW(node)) / pwrNormW
		f = append(f, math.Min(math.Max(v, 0), 2.0))
	}
	return f
}

// rlFeatures builds the feature vector (identical to EdgeSim.features).
func (s *Scheduler) rlFeatures() []float64 {
	f := make([]float64, 0, len(s.nodes)*5+1)
	now := time.Now()
	rlMu.Lock()
	defer rlMu.Unlock()
	for _, node := range s.nodes {
		st := rlStatsFor(node)
		inf := float64(s.GetInFlight(node))
		f = append(f, math.Min(inf/rlConst.InflightNorm, 1.5))
		f = append(f, st.svcEWMA/rlConst.SvcNormMs)
		f = append(f, math.Min(st.e2eEWMA/rlSLO, 5.0))
		f = append(f, math.Min((inf+1)*st.svcEWMA/rlSLO, 5.0))
		stale := 0.0
		if inf > 0 && !st.lastResult.IsZero() {
			stale = float64(now.Sub(st.lastResult).Milliseconds()) / rlConst.StaleNormMs
		}
		f = append(f, math.Min(math.Max(stale, 0), 1.0))
	}
	f = append(f, math.Min(rlRate/rlConst.RateNormFPS, 2.0))
	return f
}

func rlForward(m *RLModel, x []float64) []float64 {
	h := x
	for li, L := range m.Layers {
		out := make([]float64, len(L.B))
		copy(out, L.B)
		for i, xi := range h {
			if xi == 0 {
				continue
			}
			row := L.W[i]
			for j := range out {
				out[j] += xi * row[j]
			}
		}
		if li < len(m.Layers)-1 {
			for j := range out {
				if out[j] < 0 {
					out[j] = 0
				}
			}
		}
		h = out
	}
	return h
}

// pickSED returns the node with the smallest expected delay, and that delay (ms).
func (s *Scheduler) pickSED() (string, float64) {
	rlMu.Lock()
	defer rlMu.Unlock()
	best, bestD := s.nodes[0], math.Inf(1)
	for _, node := range s.nodes {
		st := rlStatsFor(node)
		off := rlNodeOffsets[node]
		d := float64(s.GetInFlight(node)+1)*st.svcEWMA + off.PreMs + off.PostMs
		if d < bestD {
			best, bestD = node, d
		}
	}
	return best, bestD
}

// selectByPolicy handles policies 6/7/8. Returns a node name or ShedNode.
func (s *Scheduler) selectByPolicy(policy int, feats []float64) string {
	switch policy {
	case PolicySED:
		n, _ := s.pickSED()
		return n
	case PolicyPowerBal:
		return s.runSubPolicy(SubPowerBalanced)
	case PolicySEDShed:
		n, d := s.pickSED()
		rlMu.Lock()
		slo := rlSLO
		rlMu.Unlock()
		if d > slo {
			return ShedNode
		}
		return n
	case PolicyRL:
		rlMu.Lock()
		m := rlModel
		eps := rlEpsilon
		rlMu.Unlock()
		if m == nil {
			n, _ := s.pickSED()
			return n
		}
		var a int
		if eps > 0 && rlRand.Float64() < eps {
			a = rlRand.Intn(len(s.nodes))
		} else {
			q := rlForward(m, feats)
			a = 0
			for j := range q {
				if q[j] > q[a] {
					a = j
				}
			}
		}
		if a >= len(s.nodes) {
			return ShedNode
		}
		return s.nodes[a]
	}
	return s.nodes[0]
}

// ---- decision log (state, action) for fine-tuning on real data -------------

// EnableDecisionCSV writes one row per scheduling decision.
func EnableDecisionCSV(path string, nNodes int) error {
	var hdr strings.Builder
	hdr.WriteString("frame_id,decision_ms,policy,action,outcome")
	for i := 0; i < nNodes*5+1; i++ {
		fmt.Fprintf(&hdr, ",f%d", i)
	}
	hdr.WriteString("\n")

	csv, err := NewReopeningCSV(path, hdr.String(), 1<<16, time.Second)
	if err != nil {
		return err
	}
	decisionMu.Lock()
	old := decisionCSV
	decisionCSV = csv
	decisionMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// EnsureDecisionCSV recreates decisions.csv (and its parent directory)
// if it was removed while the scheduler is running.
func EnsureDecisionCSV() error {
	decisionMu.Lock()
	csv := decisionCSV
	decisionMu.Unlock()
	if csv == nil {
		return nil
	}
	return csv.Ensure()
}

// CloseDecisionCSV flushes and closes the decision CSV if open.
func CloseDecisionCSV() error {
	decisionMu.Lock()
	csv := decisionCSV
	decisionCSV = nil
	decisionMu.Unlock()
	if csv == nil {
		return nil
	}
	return csv.Close()
}

// outcome: 0 = dispatched, 1 = shed by the policy, 2 = dropped at the in-flight cap
func logDecision(frameID string, policy, action int, outcome int, feats []float64) {
	decisionMu.Lock()
	csv := decisionCSV
	decisionMu.Unlock()
	if csv == nil {
		return
	}
	nowMs := time.Now().UnixMilli()
	_ = csv.Write(func(w io.Writer) {
		fmt.Fprintf(w, "%s,%d,%d,%d,%d", frameID, nowMs, policy, action, outcome)
		for _, v := range feats {
			fmt.Fprintf(w, ",%.5f", v)
		}
		io.WriteString(w, "\n")
	})
}

func flushDecisionCSV() {
	decisionMu.Lock()
	csv := decisionCSV
	decisionMu.Unlock()
	if csv != nil {
		_ = csv.Flush()
	}
}

func decisionLogEnabled() bool {
	decisionMu.Lock()
	defer decisionMu.Unlock()
	return decisionCSV != nil
}
