package scheduler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// Frame represents a video frame with metadata
type Frame struct {
	Data       []byte
	Timestamp  int64
	FrameID    string
	StreamID   string
	PickedNode string
	StageTS    StageTimestamps
	Feats      []float64 // scheduler state at decision time (RL features)
	Action     int       // chosen node index, or len(nodes) for a shed
}

// StageTimestamps tracks latency at each pipeline stage (all in milliseconds)
type StageTimestamps struct {
	ClientCaptureMs          int64
	SchedulerReceiveMs       int64
	SchedulerDecisionMs      int64
	ComputeReceiveMs         int64
	UDPSendMs                int64
	PythonReceiveMs          int64
	YOLOInferenceStartMs     int64
	YOLOInferenceEndMs       int64
	PythonGRPCSendMs         int64
	ComputeReceiveResultMs   int64
	SchedulerReceiveResultMs int64
	FrontendSendMs           int64
}

// PerStageLatency holds computed latency for each stage (in ms)
type PerStageLatency struct {
	Stage1_ClientToScheduler   float64 // ClientCapture -> SchedulerReceive
	Stage2_SchedulerDecision   float64 // SchedulerReceive -> SchedulerDecision
	Stage3_SchedulerToCompute  float64 // SchedulerDecision -> ComputeReceive
	Stage4_ComputeToPython     float64 // ComputeReceive -> PythonReceive
	Stage5_PythonDecode        float64 // PythonReceive -> YOLOStart
	Stage6_YOLOInference       float64 // YOLOStart -> YOLOEnd
	Stage7_PythonToCompute     float64 // YOLOEnd -> ComputeReceiveResult
	Stage8_ComputeToScheduler  float64 // ComputeReceiveResult -> SchedulerReceiveResult
	Stage9_SchedulerToFrontend float64 // SchedulerReceiveResult -> FrontendSend
	TotalEndToEnd              float64 // ClientCapture -> FrontendSend
}

// FrameLatencyRecord stores per-frame latency data for export
type FrameLatencyRecord struct {
	FrameID   string
	StreamID  string
	NodeName  string
	Timestamp int64
	Stages    PerStageLatency
	RawTS     StageTimestamps
}

// Global ring buffer for recent frame latency records (thread-safe)
var (
	latencyRecords    []*FrameLatencyRecord
	latencyRecordsMu  sync.RWMutex
	maxLatencyRecords = 5000
)

type Nodes []string
type Node string

type NodeMetrics struct {
	CPU         float64 `json:"cpu"`
	GPU         float64 `json:"gpu"`
	Memory      float64 `json:"memory"`
	Temperature float64 `json:"temperature"`
	Queue       float64 `json:"queue"`
	Latency     float64 `json:"latency"`
	Throughput  float64 `json:"throughput"`
	Power       float64 `json:"power"`
}

// HardwareMetrics carries board-level sensor readings published by resource_monitor.
// Optional sensors use Has* flags so partial samples keep previous values.
type HardwareMetrics struct {
	CPU            float64
	Memory         float64
	HasGPU         bool
	GPU            float64
	HasTemperature bool
	Temperature    float64
	HasPower       bool
	Power          float64
}

const throughputWindow = 5 * time.Second

// WindowConfig controls window-based scheduling
type WindowConfig struct {
	Enabled    bool
	WindowSize int
}

// StreamState tracks per-stream statistics
type StreamState struct {
	StreamID         string
	FrameCount       int64
	DroppedFrames    int64
	LastDecisionNode Node
	WindowQueue      []*Frame
	mu               sync.Mutex
}

// Scheduler is the central scheduling engine
type Scheduler struct {
	nodes           Nodes
	metricsMu       sync.RWMutex
	nodeMetrics     map[string]NodeMetrics
	nodeLatEWMA     map[string]float64
	nodeCompletions map[string][]time.Time
	dqnSidecarURL   string

	// Round-robin state
	rrIndex int
	rrMutex sync.Mutex

	// Dispatch callback
	OnDispatch func(Node, *Frame)

	// Telemetry statistics
	StatsMu            sync.RWMutex
	TotalFrames        int64
	NodeFrames         map[string]int64
	PolicyFrames       map[int]int64
	DqnInferenceTime   float64 // ms
	DecisionTime       float64 // ms
	ExplorationTime    float64 // ms
	ExploitationTime   float64 // ms
	LastSelectedNode   string
	LastSelectedPolicy int
	DroppedFrames      int64
	ShedFrames         int64 // frames deliberately skipped by a shedding policy (subset of DroppedFrames)
	SchedulerQueueLen  int64

	// Per-stage latency aggregations (updated every second)
	AvgStageLatency PerStageLatency
	StageLatencyMu  sync.RWMutex

	// Epsilon-greedy
	epsilon      float64
	epsilonDecay float64
	epsilonMin   float64

	// gRPC connection pool
	nodeConns map[string]*grpc.ClientConn
	connMu    sync.RWMutex

	// Window scheduling
	windowConfig WindowConfig
	windowMu     sync.Mutex
	windowBuffer []*Frame
	windowCount  int

	// Multi-stream support
	streams   map[string]*StreamState
	streamsMu sync.RWMutex

	// Frame tracking for latency (bounded to prevent leaks)
	frameTracker   map[string]*Frame
	frameTrackerMu sync.Mutex

	// Routing overrides for benchmarking
	streamOverrides map[string]string
	overridesMu     sync.RWMutex

	// Real-time in-flight frame tracking
	inFlight   map[string]*int32
	inFlightMu sync.RWMutex

	// DQN Decision Cache
	lastDQNAction        int
	lastDQNDur           float64
	lastExplorationTime  float64
	lastExploitationTime float64
	lastDQNQueryTime     time.Time
	dqnCacheMu           sync.Mutex

	// Policy Override
	ForcedPolicy int

	// DisableFailover turns off the in-flight>=60 safety override so that
	// pinned / round-robin baselines are measured as pure policies.
	DisableFailover bool

	// MaxInFlight: frames are dropped (and counted) at the scheduler when the
	// chosen node already has this many frames in flight. 0 = default 500.
	MaxInFlight int

	rrCounter uint64
}

// SetExploration sets the scheduler-side epsilon-greedy parameters.
// Use eps=0, min=0 for evaluation runs (no random actions).
func (s *Scheduler) SetExploration(eps, epsMin float64) {
	s.StatsMu.Lock()
	s.epsilon = eps
	s.epsilonMin = epsMin
	s.StatsMu.Unlock()
}

func NewScheduler(nodes Nodes, dqnURL string, windowConfig WindowConfig) *Scheduler {
	s := &Scheduler{
		nodes:           nodes,
		ForcedPolicy:    -1,
		nodeMetrics:     make(map[string]NodeMetrics),
		nodeLatEWMA:     make(map[string]float64),
		nodeCompletions: make(map[string][]time.Time),
		dqnSidecarURL:   dqnURL,
		rrIndex:         0,
		NodeFrames:      make(map[string]int64),
		PolicyFrames:    make(map[int]int64),
		epsilon:         0.30,
		epsilonDecay:    0.995,
		epsilonMin:      0.05,
		nodeConns:       make(map[string]*grpc.ClientConn),
		windowConfig:    windowConfig,
		windowBuffer:    make([]*Frame, 0, windowConfig.WindowSize),
		streams:         make(map[string]*StreamState),
		frameTracker:    make(map[string]*Frame),
		streamOverrides: make(map[string]string),
		inFlight:        make(map[string]*int32),
	}

	for _, node := range nodes {
		s.nodeMetrics[node] = NodeMetrics{
			CPU:         20.0,
			Memory:      20.0,
			Temperature: 35.0,
			Queue:       0.0,
			Latency:     5.0,
			Throughput:  0.0,
			Power:       5.0,
		}
		s.NodeFrames[node] = 0
		var val int32 = 0
		s.inFlight[node] = &val
	}
	for i := 0; i < 4; i++ {
		s.PolicyFrames[i] = 0
	}

	go s.frameTrackerCleanup()
	go s.latencyAggregator() // NEW: background aggregation
	go s.startDQNWorker()    // NEW: decoupled non-blocking DQN RL background query worker

	return s
}

// startDQNWorker polls the DQN sidecar asynchronously in the background so frame scheduling is never blocked by HTTP
func (s *Scheduler) startDQNWorker() {
	ticker := time.NewTicker(30 * time.Millisecond)
	go func() {
		for range ticker.C {
			state := s.ConstructStateVector()
			action, _, exploreTime, exploitTime, err := s.QueryDQNSidecar(state)
			s.dqnCacheMu.Lock()
			if err == nil {
				s.lastDQNAction = action
				s.lastExplorationTime = exploreTime
				s.lastExploitationTime = exploitTime
				s.lastDQNDur = 1.5
			}
			s.lastDQNQueryTime = time.Now()
			s.dqnCacheMu.Unlock()
		}
	}()
}

// SetStreamOverrides updates the routing overrides map dynamically
func (s *Scheduler) SetStreamOverrides(overrides map[string]string) {
	s.overridesMu.Lock()
	s.streamOverrides = overrides
	s.overridesMu.Unlock()
}

// latencyAggregator computes rolling average of per-stage latencies every second
func (s *Scheduler) latencyAggregator() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		latencyRecordsMu.RLock()
		records := make([]*FrameLatencyRecord, len(latencyRecords))
		copy(records, latencyRecords)
		latencyRecordsMu.RUnlock()

		if len(records) == 0 {
			continue
		}

		flushFrameStagesCSV()
		flushDecisionCSV()

		var sum PerStageLatency
		var count int
		cutoff := time.Now().UnixMilli() - 1000
		for _, r := range records {
			if r.Stages.TotalEndToEnd <= 0 {
				continue // incomplete record
			}
			if r.Timestamp < cutoff {
				continue // per-second average: only frames completed in the last 1 s
			}
			sum.Stage1_ClientToScheduler += r.Stages.Stage1_ClientToScheduler
			sum.Stage2_SchedulerDecision += r.Stages.Stage2_SchedulerDecision
			sum.Stage3_SchedulerToCompute += r.Stages.Stage3_SchedulerToCompute
			sum.Stage4_ComputeToPython += r.Stages.Stage4_ComputeToPython
			sum.Stage5_PythonDecode += r.Stages.Stage5_PythonDecode
			sum.Stage6_YOLOInference += r.Stages.Stage6_YOLOInference
			sum.Stage7_PythonToCompute += r.Stages.Stage7_PythonToCompute
			sum.Stage8_ComputeToScheduler += r.Stages.Stage8_ComputeToScheduler
			sum.Stage9_SchedulerToFrontend += r.Stages.Stage9_SchedulerToFrontend
			sum.TotalEndToEnd += r.Stages.TotalEndToEnd
			count++
		}

		if count > 0 {
			var avg PerStageLatency
			avg.Stage1_ClientToScheduler = sum.Stage1_ClientToScheduler / float64(count)
			avg.Stage2_SchedulerDecision = sum.Stage2_SchedulerDecision / float64(count)
			avg.Stage3_SchedulerToCompute = sum.Stage3_SchedulerToCompute / float64(count)
			avg.Stage4_ComputeToPython = sum.Stage4_ComputeToPython / float64(count)
			avg.Stage5_PythonDecode = sum.Stage5_PythonDecode / float64(count)
			avg.Stage6_YOLOInference = sum.Stage6_YOLOInference / float64(count)
			avg.Stage7_PythonToCompute = sum.Stage7_PythonToCompute / float64(count)
			avg.Stage8_ComputeToScheduler = sum.Stage8_ComputeToScheduler / float64(count)
			avg.Stage9_SchedulerToFrontend = sum.Stage9_SchedulerToFrontend / float64(count)
			avg.TotalEndToEnd = sum.TotalEndToEnd / float64(count)

			s.StageLatencyMu.Lock()
			s.AvgStageLatency = avg
			s.StageLatencyMu.Unlock()
		}
	}
}

// GetAvgStageLatency returns the current rolling average
func (s *Scheduler) GetAvgStageLatency() PerStageLatency {
	s.StageLatencyMu.RLock()
	defer s.StageLatencyMu.RUnlock()
	return s.AvgStageLatency
}

// frameTrackerCleanup removes old frame entries and recovers leaked inFlight counters
func (s *Scheduler) frameTrackerCleanup() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		s.frameTrackerMu.Lock()
		now := time.Now().UnixMilli()
		for id, f := range s.frameTracker {
			if now-f.Timestamp > 30000 { // 30 second safety timeout for truly lost frames
				if f.PickedNode != "" {
					s.DecrementInFlight(f.PickedNode)
				}
				s.IncrementDroppedFrames()
				delete(s.frameTracker, id)
			}
		}
		s.frameTrackerMu.Unlock()
	}
}

// GetOrCreateStream returns a stream state, creating if needed
func (s *Scheduler) GetOrCreateStream(streamID string) *StreamState {
	s.streamsMu.Lock()
	defer s.streamsMu.Unlock()
	if st, ok := s.streams[streamID]; ok {
		return st
	}
	st := &StreamState{
		StreamID:    streamID,
		WindowQueue: make([]*Frame, 0, s.windowConfig.WindowSize),
	}
	s.streams[streamID] = st
	return st
}

// RemoveStream cleans up a disconnected stream
func (s *Scheduler) RemoveStream(streamID string) {
	s.streamsMu.Lock()
	defer s.streamsMu.Unlock()
	delete(s.streams, streamID)
}

// GetNodeConnection returns a gRPC connection to a node
func (s *Scheduler) GetNodeConnection(nodeAddr string) (*grpc.ClientConn, error) {
	s.connMu.RLock()
	conn, exists := s.nodeConns[nodeAddr]
	s.connMu.RUnlock()

	if exists && conn != nil {
		state := conn.GetState()
		if state != connectivity.Shutdown && state != connectivity.TransientFailure {
			return conn, nil
		}
		conn.Close()
	}

	s.connMu.Lock()
	defer s.connMu.Unlock()

	if conn, exists := s.nodeConns[nodeAddr]; exists && conn != nil {
		state := conn.GetState()
		if state != connectivity.Shutdown && state != connectivity.TransientFailure {
			return conn, nil
		}
		conn.Close()
	}

	conn, err := grpc.NewClient(nodeAddr,
		grpc.WithInsecure(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy":"round_robin"}`),
	)
	if err != nil {
		return nil, err
	}

	s.nodeConns[nodeAddr] = conn
	return conn, nil
}

// CloseAllConnections closes all managed connections
func (s *Scheduler) CloseAllConnections() {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	for addr, conn := range s.nodeConns {
		if conn != nil {
			conn.Close()
		}
		delete(s.nodeConns, addr)
	}
}

// UpdateNodeMetrics updates metrics for a node
func (s *Scheduler) UpdateNodeMetrics(node string, metrics NodeMetrics) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	s.nodeMetrics[node] = metrics
}

// UpdateHardwareMetrics updates board sensor fields from resource_monitor without
// overwriting local execution metrics (queue, latency EWMA, completion throughput).
func (s *Scheduler) UpdateHardwareMetrics(node string, hw HardwareMetrics) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	m := s.nodeMetrics[node]
	m.CPU = hw.CPU
	m.Memory = hw.Memory
	if hw.HasGPU {
		m.GPU = hw.GPU
	}
	if hw.HasTemperature {
		m.Temperature = hw.Temperature
	}
	if hw.HasPower {
		m.Power = hw.Power
	}
	s.nodeMetrics[node] = m
}

func (s *Scheduler) recordNodeCompletion(node string, latMs float64, now time.Time) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	if latMs > 0 {
		if prev, ok := s.nodeLatEWMA[node]; !ok || prev == 0 {
			s.nodeLatEWMA[node] = latMs
		} else {
			s.nodeLatEWMA[node] = 0.9*prev + 0.1*latMs
		}
		m := s.nodeMetrics[node]
		m.Latency = s.nodeLatEWMA[node]
		s.nodeMetrics[node] = m
	}
	cutoff := now.Add(-throughputWindow)
	ts := s.nodeCompletions[node]
	idx := 0
	for idx < len(ts) && ts[idx].Before(cutoff) {
		idx++
	}
	if idx > 0 {
		copy(ts, ts[idx:])
		ts = ts[:len(ts)-idx]
	}
	s.nodeCompletions[node] = append(ts, now)
}

func (s *Scheduler) liveMetricsRLocked(node string, now time.Time) (NodeMetrics, bool) {
	m, exists := s.nodeMetrics[node]
	if !exists {
		return NodeMetrics{}, false
	}
	m.Queue = float64(s.GetInFlight(node))
	if lat, ok := s.nodeLatEWMA[node]; ok && lat > 0 {
		m.Latency = lat
	}
	if ts, tracked := s.nodeCompletions[node]; tracked {
		cutoff := now.Add(-throughputWindow)
		idx := sort.Search(len(ts), func(i int) bool {
			return !ts[i].Before(cutoff)
		})
		m.Throughput = float64(len(ts)-idx) / throughputWindow.Seconds()
	}
	return m, true
}

// GetNodeMetrics retrieves metrics for a node, combining board sensors with live
// scheduler-side queue depth, latency EWMA, and 5s completion throughput.
func (s *Scheduler) GetNodeMetrics(node string) (NodeMetrics, bool) {
	s.metricsMu.RLock()
	defer s.metricsMu.RUnlock()
	return s.liveMetricsRLocked(node, time.Now())
}

// ConstructStateVector builds the 18-dimensional state vector
func (s *Scheduler) ConstructStateVector() []float64 {
	s.metricsMu.RLock()
	defer s.metricsMu.RUnlock()

	now := time.Now()
	state := make([]float64, 0, 18)
	for i := 0; i < 3; i++ {
		nodeName := "node1"
		if i < len(s.nodes) {
			nodeName = s.nodes[i]
		}
		m, _ := s.liveMetricsRLocked(nodeName, now)
		state = append(state, m.CPU, m.Memory, m.Temperature, m.Queue, m.Latency, m.Throughput)
	}
	return state
}

// QueryDQNSidecar calls the DQN service and returns timing metadata
func (s *Scheduler) QueryDQNSidecar(state []float64) (int, []float64, float64, float64, error) {
	payload := map[string][]float64{"state": state}
	jsonPayload, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, 0, 0, err
	}

	client := &http.Client{Timeout: 300 * time.Millisecond}
	start := time.Now()
	resp, err := client.Post(s.dqnSidecarURL+"/predict", "application/json", bytes.NewBuffer(jsonPayload))
	httpDur := time.Since(start).Seconds() * 1000.0

	if err != nil {
		return 0, nil, 0, httpDur, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, nil, 0, httpDur, fmt.Errorf("dqn sidecar returned HTTP %d", resp.StatusCode)
	}

	var result struct {
		Action             int       `json:"action"`
		QValues            []float64 `json:"q_values"`
		ExplorationTimeMs  float64   `json:"exploration_time_ms"`
		ExploitationTimeMs float64   `json:"exploitation_time_ms"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, nil, 0, httpDur, err
	}

	return result.Action, result.QValues, result.ExplorationTimeMs, result.ExploitationTimeMs, nil
}

func (s *Scheduler) calculateNodeScore(node string, m NodeMetrics) float64 {
	latencyScore := math.Exp(-m.Latency / 100.0)
	queueScore := 1.0 - (m.Queue / 50.0)
	if queueScore < 0 {
		queueScore = 0
	}
	inFlight := float64(s.GetInFlight(node))
	inFlightScore := math.Exp(-inFlight / 40.0)

	cpuScore := 1.0
	if m.CPU > 95.0 {
		cpuScore = 0
	} else if m.CPU > 80.0 {
		cpuScore = 1.0 - (m.CPU-80.0)/15.0
	}
	tempScore := (85.0 - m.Temperature) / (85.0 - 45.0)
	if tempScore > 1.0 {
		tempScore = 1.0
	}
	if tempScore < 0 {
		tempScore = 0
	}
	memScore := 1.0 - (m.Memory / 100.0)
	if memScore < 0 {
		memScore = 0
	}

	return 0.35*inFlightScore + 0.25*latencyScore + 0.25*queueScore +
		0.05*cpuScore + 0.05*tempScore + 0.05*memScore
}

// SelectNodeHierarchical makes a scheduling decision with full latency tracking
func (s *Scheduler) SelectNodeHierarchical(frame *Frame) (Node, int, StageTimestamps) {
	startDecision := time.Now()
	stageTS := frame.StageTS
	stageTS.SchedulerReceiveMs = startDecision.UnixMilli()

	// Check if this stream has a pinned compute node override
	s.overridesMu.RLock()
	overrideNode, hasOverride := s.streamOverrides[frame.StreamID]
	s.overridesMu.RUnlock()

	if hasOverride && overrideNode != "" && overrideNode != "dqn" {
		s.StatsMu.Lock()
		s.TotalFrames++
		s.NodeFrames[overrideNode]++
		s.LastSelectedNode = overrideNode
		s.LastSelectedPolicy = -1 // Indicates benchmarking/manual override policy
		s.StatsMu.Unlock()

		stageTS.SchedulerDecisionMs = time.Now().UnixMilli()
		return Node(overrideNode), -1, stageTS
	}

	// Instantly read latest cached DQN policy action (0.01ms zero-latency read)
	s.dqnCacheMu.Lock()
	action := s.lastDQNAction
	dqnDur := s.lastDQNDur
	exploreTime := s.lastExplorationTime
	exploitTime := s.lastExploitationTime
	s.dqnCacheMu.Unlock()

	// Epsilon-greedy or Forced Policy Override
	isExploration := false
	if s.ForcedPolicy >= 0 {
		action = s.ForcedPolicy
	} else {
		s.StatsMu.Lock()
		currentEpsilon := s.epsilon
		s.epsilon = s.epsilon * s.epsilonDecay
		if s.epsilon < s.epsilonMin {
			s.epsilon = s.epsilonMin
		}
		s.StatsMu.Unlock()

		if rand.Float64() < currentEpsilon {
			action = rand.Intn(3)
			isExploration = true
		}
	}

	var pickedNode string

	now := time.Now()
	s.metricsMu.RLock()
	metrics := make(map[string]NodeMetrics, len(s.nodes))
	for _, node := range s.nodes {
		if m, ok := s.liveMetricsRLocked(node, now); ok {
			metrics[node] = m
		}
	}
	s.metricsMu.RUnlock()

	var feats []float64
	if (action >= PolicySED && action <= PolicyRL) || action == PolicyMetaRL || action == PolicyPowerBal || decisionLogEnabled() {
		feats = s.rlFeatures()
	}
	frame.Feats = feats
	statAction := action // what the dashboard's "Policy k" counters record

	switch action {
	case PolicySED, PolicySEDShed, PolicyRL, PolicyPowerBal:
		pickedNode = s.selectByPolicy(action, feats)
	case PolicyMetaRL:
		sub := s.metaChoose(feats)
		statAction = sub
		pickedNode = s.runSubPolicy(sub)
	case 0:
		pickedNode = s.nodes[0]
	case 1:
		if len(s.nodes) > 1 {
			pickedNode = s.nodes[1]
		} else {
			pickedNode = s.nodes[0]
		}
	case 2:
		pickedNode = s.findBestNode(metrics)
	case 3: // Round-robin baseline (forced policy only)
		i := atomic.AddUint64(&s.rrCounter, 1)
		pickedNode = s.nodes[int(i-1)%len(s.nodes)]
	case 4: // Pin to Node 3 (forced policy only)
		pickedNode = s.nodes[len(s.nodes)-1]
	case 5: // Least in-flight baseline (forced policy only)
		pickedNode = s.nodes[0]
		best := s.GetInFlight(pickedNode)
		for _, n := range s.nodes[1:] {
			if v := s.GetInFlight(n); v < best {
				best = v
				pickedNode = n
			}
		}
	default:
		pickedNode = s.findBestNode(metrics)
	}

	if pickedNode == ShedNode {
		frame.Action = len(s.nodes)
		stageTS.SchedulerDecisionMs = time.Now().UnixMilli()
		s.StatsMu.Lock()
		s.TotalFrames++
		s.PolicyFrames[statAction]++
		s.ShedFrames++
		s.DecisionTime = time.Since(startDecision).Seconds() * 1000.0
		s.LastSelectedPolicy = statAction
		s.StatsMu.Unlock()
		return Node(ShedNode), action, stageTS
	}

	// Safety failover only under extreme node backlog (> 60 in-flight frames)
	if !s.DisableFailover && s.GetInFlight(pickedNode) >= 60 {
		pickedNode = s.findBestNode(metrics)
	}

	for i, n := range s.nodes {
		if n == pickedNode {
			frame.Action = i
		}
	}
	rlObserveDispatch(pickedNode) // per-node dispatch rate for the power model (all policies)
	decisionDur := time.Since(startDecision).Seconds() * 1000.0
	stageTS.SchedulerDecisionMs = time.Now().UnixMilli()

	// Update stats
	s.StatsMu.Lock()
	s.TotalFrames++
	s.NodeFrames[pickedNode]++
	s.PolicyFrames[statAction]++
	s.DqnInferenceTime = dqnDur
	s.DecisionTime = decisionDur
	if isExploration {
		s.ExplorationTime = exploreTime
		s.ExploitationTime = 0
	} else {
		s.ExplorationTime = 0
		s.ExploitationTime = exploitTime
	}
	s.LastSelectedNode = pickedNode
	s.LastSelectedPolicy = statAction
	s.StatsMu.Unlock()

	return Node(pickedNode), action, stageTS
}

func (s *Scheduler) findBestNode(metrics map[string]NodeMetrics) string {
	var candidateNodes []string
	for _, node := range s.nodes {
		if s.GetInFlight(node) < 15 {
			candidateNodes = append(candidateNodes, node)
		}
	}
	if len(candidateNodes) == 0 {
		candidateNodes = s.nodes
	}

	bestNode := candidateNodes[0]
	bestScore := -1.0

	for _, node := range candidateNodes {
		score := s.calculateNodeScore(node, metrics[node])
		if score > bestScore {
			bestScore = score
			bestNode = node
		}
	}
	return bestNode
}

// ScheduleFrame is the entry point for per-frame scheduling
func (s *Scheduler) ScheduleFrame(frame *Frame) {
	if frame.FrameID == "" {
		frame.FrameID = fmt.Sprintf("frame-%d-%d", time.Now().UnixNano(), rand.Int63())
	}

	// Track frame for end-to-end latency
	s.frameTrackerMu.Lock()
	s.frameTracker[frame.FrameID] = frame
	s.frameTrackerMu.Unlock()

	rlObserveArrival()

	// If window scheduling is disabled, dispatch immediately
	if !s.windowConfig.Enabled || s.windowConfig.WindowSize <= 1 {
		pickedNode, policy, stageTS := s.SelectNodeHierarchical(frame)
		frame.PickedNode = string(pickedNode)
		frame.StageTS = stageTS

		if string(pickedNode) == ShedNode {
			s.IncrementDroppedFrames()
			s.frameTrackerMu.Lock()
			delete(s.frameTracker, frame.FrameID)
			s.frameTrackerMu.Unlock()
			logDecision(frame.FrameID, policy, frame.Action, 1, frame.Feats)
			return
		}

		inFlight := s.GetInFlight(string(pickedNode))
		maxIF := s.MaxInFlight
		if maxIF <= 0 {
			maxIF = 500
		}
		if int(inFlight) > maxIF {
			s.IncrementDroppedFrames()
			s.frameTrackerMu.Lock()
			delete(s.frameTracker, frame.FrameID)
			s.frameTrackerMu.Unlock()
			logDecision(frame.FrameID, policy, frame.Action, 2, frame.Feats)
			return
		}
		logDecision(frame.FrameID, policy, frame.Action, 0, frame.Feats)

		if s.OnDispatch != nil {
			s.OnDispatch(pickedNode, frame)
		}
		return
	}

	// Per-stream window-based scheduling
	stream := s.GetOrCreateStream(frame.StreamID)
	stream.mu.Lock()
	stream.WindowQueue = append(stream.WindowQueue, frame)

	if len(stream.WindowQueue) >= s.windowConfig.WindowSize {
		// Make ONE decision for the entire window
		windowStart := time.Now()
		// Use the first frame's timestamp for decision
		decisionFrame := stream.WindowQueue[0]
		pickedNode, action, stageTS := s.SelectNodeHierarchical(decisionFrame)

		// Dispatch all frames in the window to the same node
		for _, f := range stream.WindowQueue {
			f.StageTS = stageTS
			f.StageTS.SchedulerDecisionMs = time.Now().UnixMilli()
			if s.OnDispatch != nil {
				s.OnDispatch(pickedNode, f)
			}
		}

		// Log window scheduling overhead
		windowOverhead := time.Since(windowStart).Seconds() * 1000.0
		fmt.Printf("WINDOW: dispatched %d frames of %s to %s in %.2fms (action=%d)\n",
			len(stream.WindowQueue), frame.StreamID, pickedNode, windowOverhead, action)

		// Reset stream window queue
		stream.WindowQueue = stream.WindowQueue[:0]
	}
	stream.mu.Unlock()
}

// ComputePerStageLatency calculates all stage latencies from raw timestamps
// and applies symmetric clock drift correction for cross-machine stages S3 and S8.
func ComputePerStageLatency(ts StageTimestamps) PerStageLatency {
	var lat PerStageLatency
	if ts.ClientCaptureMs > 0 && ts.SchedulerReceiveMs > 0 {
		lat.Stage1_ClientToScheduler = float64(ts.SchedulerReceiveMs - ts.ClientCaptureMs)
	}
	if ts.SchedulerReceiveMs > 0 && ts.SchedulerDecisionMs > 0 {
		lat.Stage2_SchedulerDecision = float64(ts.SchedulerDecisionMs - ts.SchedulerReceiveMs)
	}

	// Calculate cross-machine networking with clock drift correction
	if ts.SchedulerDecisionMs > 0 && ts.ComputeReceiveMs > 0 &&
		ts.ComputeReceiveResultMs > 0 && ts.SchedulerReceiveResultMs > 0 {

		totalRTT := float64(ts.SchedulerReceiveResultMs - ts.SchedulerDecisionMs)
		computeDuration := float64(ts.ComputeReceiveResultMs - ts.ComputeReceiveMs)
		netLatency := totalRTT - computeDuration
		if netLatency < 0 {
			netLatency = 0
		}
		oneWayNet := netLatency / 2.0

		lat.Stage3_SchedulerToCompute = oneWayNet
		lat.Stage8_ComputeToScheduler = oneWayNet
	} else {
		// Fallback without drift correction if timestamps are incomplete
		if ts.SchedulerDecisionMs > 0 && ts.ComputeReceiveMs > 0 {
			lat.Stage3_SchedulerToCompute = float64(ts.ComputeReceiveMs - ts.SchedulerDecisionMs)
		}
		if ts.ComputeReceiveResultMs > 0 && ts.SchedulerReceiveResultMs > 0 {
			lat.Stage8_ComputeToScheduler = float64(ts.SchedulerReceiveResultMs - ts.ComputeReceiveResultMs)
		}
	}

	if ts.ComputeReceiveMs > 0 && ts.PythonReceiveMs > 0 {
		lat.Stage4_ComputeToPython = float64(ts.PythonReceiveMs - ts.ComputeReceiveMs)
	}
	if ts.PythonReceiveMs > 0 && ts.YOLOInferenceStartMs > 0 {
		lat.Stage5_PythonDecode = float64(ts.YOLOInferenceStartMs - ts.PythonReceiveMs)
	}
	if ts.YOLOInferenceStartMs > 0 && ts.YOLOInferenceEndMs > 0 {
		lat.Stage6_YOLOInference = float64(ts.YOLOInferenceEndMs - ts.YOLOInferenceStartMs)
	}
	if ts.YOLOInferenceEndMs > 0 && ts.ComputeReceiveResultMs > 0 {
		lat.Stage7_PythonToCompute = float64(ts.ComputeReceiveResultMs - ts.YOLOInferenceEndMs)
	}
	if ts.SchedulerReceiveResultMs > 0 && ts.FrontendSendMs > 0 {
		lat.Stage9_SchedulerToFrontend = float64(ts.FrontendSendMs - ts.SchedulerReceiveResultMs)
	}
	if ts.ClientCaptureMs > 0 && ts.FrontendSendMs > 0 {
		lat.TotalEndToEnd = float64(ts.FrontendSendMs - ts.ClientCaptureMs)
	}
	return lat
}

// RecordResultLatency records when a result comes back and computes per-stage breakdown
func (s *Scheduler) RecordResultLatency(frameID string, nodeName string, resultTS StageTimestamps) {
	s.DecrementInFlight(nodeName)

	var computeLatMs float64
	if resultTS.ComputeReceiveMs > 0 && resultTS.ComputeReceiveResultMs >= resultTS.ComputeReceiveMs {
		computeLatMs = float64(resultTS.ComputeReceiveResultMs - resultTS.ComputeReceiveMs)
	}

	s.frameTrackerMu.Lock()
	if frame, ok := s.frameTracker[frameID]; ok {
		frame.StageTS.SchedulerReceiveResultMs = time.Now().UnixMilli()
		frame.StageTS.ComputeReceiveResultMs = resultTS.ComputeReceiveResultMs
		frame.StageTS.YOLOInferenceStartMs = resultTS.YOLOInferenceStartMs
		frame.StageTS.YOLOInferenceEndMs = resultTS.YOLOInferenceEndMs
		frame.StageTS.PythonGRPCSendMs = resultTS.PythonGRPCSendMs
		frame.StageTS.ComputeReceiveMs = resultTS.ComputeReceiveMs
		frame.StageTS.PythonReceiveMs = resultTS.PythonReceiveMs
		frame.StageTS.UDPSendMs = resultTS.UDPSendMs
		frame.StageTS.FrontendSendMs = resultTS.FrontendSendMs

		// Calculate stage latency
		stages := ComputePerStageLatency(frame.StageTS)
		record := &FrameLatencyRecord{
			FrameID:   frameID,
			StreamID:  frame.StreamID,
			NodeName:  nodeName,
			Timestamp: time.Now().UnixMilli(),
			Stages:    stages,
			RawTS:     frame.StageTS,
		}

		if stages.TotalEndToEnd > 0 {
			writeFrameStagesRow(record)
		}
		dispatchToResult := stages.Stage2_SchedulerDecision + stages.Stage3_SchedulerToCompute +
			stages.Stage4_ComputeToPython + stages.Stage5_PythonDecode + stages.Stage6_YOLOInference +
			stages.Stage7_PythonToCompute + stages.Stage8_ComputeToScheduler
		if computeLatMs == 0 && dispatchToResult > 0 {
			computeLatMs = dispatchToResult
		}
		rlObserveResult(nodeName, stages.Stage6_YOLOInference, dispatchToResult)

		latencyRecordsMu.Lock()
		latencyRecords = append(latencyRecords, record)
		if len(latencyRecords) > maxLatencyRecords {
			latencyRecords = latencyRecords[len(latencyRecords)-maxLatencyRecords:]
		}
		latencyRecordsMu.Unlock()

		delete(s.frameTracker, frameID)
	}
	s.frameTrackerMu.Unlock()

	s.recordNodeCompletion(nodeName, computeLatMs, time.Now())
}

// ---- Per-frame stage log (one row per completed frame, with the node used) ----
var (
	frameCSVMu sync.Mutex
	frameCSV   *ReopeningCSV
)

const frameStagesCSVHeader = "frame_id,stream_id,node,result_ms,s1,s2,s3,s4,s5,s6,s7,s8,s9,e2e_ms\n"

// EnableFrameStagesCSV starts writing one CSV row per completed frame.
func EnableFrameStagesCSV(path string) error {
	csv, err := NewReopeningCSV(path, frameStagesCSVHeader, 1<<16, time.Second)
	if err != nil {
		return err
	}
	frameCSVMu.Lock()
	old := frameCSV
	frameCSV = csv
	frameCSVMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// EnsureFrameStagesCSV recreates frame_stages.csv (and its parent directory)
// if it was removed while the scheduler is running.
func EnsureFrameStagesCSV() error {
	frameCSVMu.Lock()
	csv := frameCSV
	frameCSVMu.Unlock()
	if csv == nil {
		return nil
	}
	return csv.Ensure()
}

// CloseFrameStagesCSV flushes and closes the per-frame stage CSV if open.
func CloseFrameStagesCSV() error {
	frameCSVMu.Lock()
	csv := frameCSV
	frameCSV = nil
	frameCSVMu.Unlock()
	if csv == nil {
		return nil
	}
	return csv.Close()
}

func writeFrameStagesRow(r *FrameLatencyRecord) {
	frameCSVMu.Lock()
	csv := frameCSV
	frameCSVMu.Unlock()
	if csv == nil {
		return
	}
	st := r.Stages
	_ = csv.Write(func(w io.Writer) {
		fmt.Fprintf(w, "%s,%s,%s,%d,%.2f,%.3f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f\n",
			r.FrameID, r.StreamID, r.NodeName, r.Timestamp,
			st.Stage1_ClientToScheduler, st.Stage2_SchedulerDecision, st.Stage3_SchedulerToCompute,
			st.Stage4_ComputeToPython, st.Stage5_PythonDecode, st.Stage6_YOLOInference,
			st.Stage7_PythonToCompute, st.Stage8_ComputeToScheduler, st.Stage9_SchedulerToFrontend,
			st.TotalEndToEnd)
	})
}

func flushFrameStagesCSV() {
	frameCSVMu.Lock()
	csv := frameCSV
	frameCSVMu.Unlock()
	if csv != nil {
		_ = csv.Flush()
	}
}

// RecordFrontendSend records when a result is written to the frontend WebSocket/client
func (s *Scheduler) RecordFrontendSend(frameID string, sendMs int64) {
	latencyRecordsMu.Lock()
	defer latencyRecordsMu.Unlock()
	for i := len(latencyRecords) - 1; i >= 0; i-- {
		if latencyRecords[i].FrameID == frameID {
			if latencyRecords[i].RawTS.SchedulerReceiveResultMs > 0 {
				lat := float64(sendMs - latencyRecords[i].RawTS.SchedulerReceiveResultMs)
				if lat >= 0 {
					latencyRecords[i].Stages.Stage9_SchedulerToFrontend = lat
					if latencyRecords[i].RawTS.ClientCaptureMs > 0 {
						latencyRecords[i].Stages.TotalEndToEnd = float64(sendMs - latencyRecords[i].RawTS.ClientCaptureMs)
					}
				}
			}
			break
		}
	}
}

// GetRecentLatencyRecords returns the last N latency records
func GetRecentLatencyRecords(n int) []*FrameLatencyRecord {
	latencyRecordsMu.RLock()
	defer latencyRecordsMu.RUnlock()
	if n > len(latencyRecords) {
		n = len(latencyRecords)
	}
	result := make([]*FrameLatencyRecord, n)
	copy(result, latencyRecords[len(latencyRecords)-n:])
	return result
}

// IncrementDroppedFrames atomically increments dropped frame counter
func (s *Scheduler) IncrementDroppedFrames() {
	atomic.AddInt64(&s.DroppedFrames, 1)
}

// GetDroppedFrames returns current dropped frame count
func (s *Scheduler) GetDroppedFrames() int64 {
	return atomic.LoadInt64(&s.DroppedFrames)
}

// GetSchedulerQueueLen returns current queue length (sum of all stream window queues)
func (s *Scheduler) GetSchedulerQueueLen() int64 {
	s.streamsMu.RLock()
	defer s.streamsMu.RUnlock()
	var total int64
	for _, stream := range s.streams {
		stream.mu.Lock()
		total += int64(len(stream.WindowQueue))
		stream.mu.Unlock()
	}
	return total
}

func (s *Scheduler) GetInFlight(node string) int32 {
	s.inFlightMu.RLock()
	valPtr, exists := s.inFlight[node]
	s.inFlightMu.RUnlock()
	if !exists || valPtr == nil {
		return 0
	}
	return atomic.LoadInt32(valPtr)
}

func (s *Scheduler) IncrementInFlight(node string) {
	s.inFlightMu.RLock()
	valPtr, exists := s.inFlight[node]
	s.inFlightMu.RUnlock()
	if exists && valPtr != nil {
		atomic.AddInt32(valPtr, 1)
	}
}

func (s *Scheduler) DecrementInFlight(node string) {
	s.inFlightMu.RLock()
	valPtr, exists := s.inFlight[node]
	s.inFlightMu.RUnlock()
	if exists && valPtr != nil {
		val := atomic.AddInt32(valPtr, -1)
		if val < 0 {
			atomic.StoreInt32(valPtr, 0)
		}
	}
}

func (s *Scheduler) ResetInFlight(node string) {
	s.inFlightMu.RLock()
	valPtr, exists := s.inFlight[node]
	s.inFlightMu.RUnlock()
	if exists && valPtr != nil {
		atomic.StoreInt32(valPtr, 0)
	}
}
