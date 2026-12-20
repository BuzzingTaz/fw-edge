package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/BuzzingTaz/fw-edge-apps/apps/video_inference_dqn/internal/scheduler"
	pb "github.com/BuzzingTaz/fw-edge-apps/apps/video_inference_dqn/proto"
	epb "github.com/BuzzingTaz/fw-edge-apps/proto"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/proto"
)

var (
	nodeAddrs = map[string]string{
		"node1": "localhost:9997",
		"node2": "localhost:9995",
		"node3": "localhost:9993",
	}
	globalScheduler *scheduler.Scheduler

	// Per-client state instead of global
	clientStates   = make(map[string]*clientState)
	clientStatesMu sync.RWMutex

	upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	metricsCSV *scheduler.ReopeningCSV
	logChan    = make(chan metricsLogEntry, 5000) // Increased buffer

	// Config flags
	windowSize       = flag.Int("window-size", 1, "Window size for batch scheduling (1=per-frame)")
	enableWindow     = flag.Bool("enable-window", false, "Enable window-based scheduling")
	schedulerPort    = flag.String("port", ":9998", "Scheduler WebSocket/gRPC multiplexed port")
	node1Addr        = flag.String("node1-addr", "localhost:9997", "gRPC address of compute Node 1")
	node2Addr        = flag.String("node2-addr", "localhost:9995", "gRPC address of compute Node 2")
	node3Addr        = flag.String("node3-addr", "", "gRPC address of compute Node 3 (empty for 2-node mode)")
	dqnAddr          = flag.String("dqn-addr", "http://localhost:5010", "HTTP address of the DQN sidecar service")
	forcedPolicyFlag = flag.Int("policy", -1, "Force scheduling policy (-1=Auto/DQN or DDQN sidecar, 0=Pin Node1, 1=Pin Node2, 2=Dynamic greedy, 3=Round-robin, 4=Pin last node, 5=Least in-flight, 6=SED, 7=SED+shed, 8=per-frame RL model, 10=two-level RL picking policies 0-3)")
	epsilonFlag      = flag.Float64("epsilon", 0.30, "Scheduler-side initial exploration rate for policy -1 (use 0 for evaluation)")
	epsilonMinFlag   = flag.Float64("epsilon-min", 0.05, "Scheduler-side minimum exploration rate for policy -1 (use 0 for evaluation)")
	rlModelFlag      = flag.String("rl-model", "", "Policy JSON from rl/train_dqn.py (used by -policy 8)")
	metaModelFlag    = flag.String("meta-model", "", "Two-level policy JSON from rl/train_meta.py (used by -policy 10)")
	rlEpsilonFlag    = flag.Float64("rl-epsilon", 0, "Random-node exploration rate for -policy 8 (data collection for fine-tuning)")
	sloFlag          = flag.Float64("slo-ms", 100, "Per-frame latency SLO in ms (SED-shed baseline; RL uses the model's SLO)")
	decisionsFlag    = flag.String("decisions", "decisions.csv", "Per-decision state/action log (empty to disable)")
	frameStagesFlag  = flag.String("frame-stages", "frame_stages.csv", "Per-frame stage latency CSV (empty to disable)")
	maxInFlightFlag  = flag.Int("max-inflight", 500, "Drop a frame at the scheduler if its chosen node already has this many in flight")
	noFailoverFlag   = flag.Bool("no-failover", false, "Disable the in-flight>=60 failover to the greedy policy (pure baselines)")
	transportFlag    = flag.String("transport", "grpc", "Scheduler-to-compute transport: grpc (direct streams) or mqtt (via broker)")
	mqttBrokerFlag   = flag.String("mqtt-broker", "tcp://127.0.0.1:1884", "MQTT broker address (used with -transport mqtt)")
	mqttQoSFlag      = flag.Int("mqtt-qos", 0, "MQTT QoS for frames and results (0 or 1)")
	edgeNatsURLFlag  = flag.String("edge-nats-url", "", "Edge NATS server URL for resource_monitor metrics (or EDGE_NATS_URL env)")
	computeNodesFlag = flag.String("compute-nodes", "", "Comma-separated C2 node IDs for compute slots node1..N (or FW_NODES_COMPUTE env)")
)

// MQTT transport: frames are published to aset/node/<node>/frames and each compute
// node publishes its results to aset/results/<node>.
var mqttClient mqtt.Client

func mqttMode() bool { return *transportFlag == "mqtt" }

// buildPacket converts a scheduled frame into the wire message sent to a compute node.
func buildPacket(f *scheduler.Frame) *pb.RTPPacket {
	// Mark compute receive time just before sending
	f.StageTS.ComputeReceiveMs = time.Now().UnixMilli()
	return &pb.RTPPacket{
		Data:     f.Data,
		FrameId:  f.FrameID,
		StreamId: f.StreamID,
		StageTs: &pb.StageTimestamps{
			ClientCaptureMs:          f.StageTS.ClientCaptureMs,
			SchedulerReceiveMs:       f.StageTS.SchedulerReceiveMs,
			SchedulerDecisionMs:      f.StageTS.SchedulerDecisionMs,
			ComputeReceiveMs:         f.StageTS.ComputeReceiveMs,
			UdpSendMs:                f.StageTS.UDPSendMs,
			PythonReceiveMs:          f.StageTS.PythonReceiveMs,
			YoloInferenceStartMs:     f.StageTS.YOLOInferenceStartMs,
			YoloInferenceEndMs:       f.StageTS.YOLOInferenceEndMs,
			PythonGrpcSendMs:         f.StageTS.PythonGRPCSendMs,
			ComputeReceiveResultMs:   f.StageTS.ComputeReceiveResultMs,
			SchedulerReceiveResultMs: f.StageTS.SchedulerReceiveResultMs,
			FrontendSendMs:           f.StageTS.FrontendSendMs,
		},
	}
}

// startMQTT connects to the broker and subscribes to results from all compute nodes.
func startMQTT() {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(*mqttBrokerFlag)
	opts.SetClientID(fmt.Sprintf("aset-scheduler-%d", time.Now().UnixNano()))
	opts.SetAutoReconnect(true)
	opts.SetCleanSession(true)
	opts.SetOrderMatters(false) // result handlers run concurrently
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		t := c.Subscribe("aset/results/+", byte(*mqttQoSFlag), func(_ mqtt.Client, m mqtt.Message) {
			parts := strings.Split(m.Topic(), "/")
			nodeName := parts[len(parts)-1]
			res := &pb.InferenceResult{}
			if err := proto.Unmarshal(m.Payload(), res); err != nil {
				slog.Error("MQTT: bad result payload", "topic", m.Topic(), "err", err)
				return
			}
			if d := injectedDelay(nodeName); d > 0 {
				go func() { time.Sleep(d); processInferenceResult(res, nodeName) }()
				return
			}
			processInferenceResult(res, nodeName)
		})
		t.Wait()
		if t.Error() != nil {
			slog.Error("MQTT: subscribe failed", "err", t.Error())
			return
		}
		slog.Info("MQTT: connected and subscribed to aset/results/+", "broker", *mqttBrokerFlag)
	})
	mqttClient = mqtt.NewClient(opts)
	for {
		t := mqttClient.Connect()
		t.Wait()
		if t.Error() == nil {
			return
		}
		slog.Error("MQTT: broker not reachable, retrying", "broker", *mqttBrokerFlag, "err", t.Error())
		time.Sleep(2 * time.Second)
	}
}

type metricsLogEntry struct {
	line   string
	active bool
}

func ensureOutputCSVs() {
	if metricsCSV != nil {
		if err := metricsCSV.Ensure(); err != nil {
			slog.Warn("Failed to ensure metrics CSV", "err", err)
		}
	}
	if err := scheduler.EnsureDecisionCSV(); err != nil {
		slog.Warn("Failed to ensure decision CSV", "err", err)
	}
	if err := scheduler.EnsureFrameStagesCSV(); err != nil {
		slog.Warn("Failed to ensure frame stages CSV", "err", err)
	}
}

type clientState struct {
	userID    string
	writeChan chan interface{}
	done      chan struct{}
	conn      *websocket.Conn
	streamID  string
	once      sync.Once
}

func (cs *clientState) Close() {
	cs.once.Do(func() {
		if cs.conn != nil {
			cs.conn.Close()
		}
		close(cs.writeChan)
	})
}

// Node connection management
var (
	nodeConns         = make(map[string]*grpc.ClientConn)
	activeStreams     = make(map[string]grpc.BidiStreamingClient[pb.RTPPacket, pb.InferenceResult])
	streamsMu         sync.RWMutex
	connMu            sync.RWMutex
	connectingNodes   = make(map[string]bool)
	connectingNodesMu sync.Mutex
)

func calculateQoS(m scheduler.NodeMetrics) float64 {
	qosL := math.Exp(-m.Latency / 50.0)
	qosQ := 1.0 - (m.Queue / 5.0)
	if qosQ < 0.0 {
		qosQ = 0.0
	}
	qosA := 1.0
	if m.CPU > 95.0 {
		qosA = 0.0
	}
	qosTH := m.Throughput / 300.0
	if qosTH > 1.0 {
		qosTH = 1.0
	}
	if qosTH < 0.0 {
		qosTH = 0.0
	}
	qosT := (85.0 - m.Temperature) / (85.0 - 45.0)
	if qosT > 1.0 {
		qosT = 1.0
	}
	if qosT < 0.0 {
		qosT = 0.0
	}
	return 0.25*qosL + 0.20*qosQ + 0.20*qosA + 0.20*qosTH + 0.15*qosT
}

func ensureNodeStreams() {
	if mqttMode() {
		return
	}
	streamsMu.Lock()
	defer streamsMu.Unlock()

	for nodeName, addr := range nodeAddrs {
		if _, exists := activeStreams[nodeName]; exists && activeStreams[nodeName] != nil {
			continue
		}

		connectingNodesMu.Lock()
		if connectingNodes[nodeName] {
			connectingNodesMu.Unlock()
			continue
		}
		connectingNodes[nodeName] = true
		connectingNodesMu.Unlock()

		// Connect asynchronously per node to prevent one offline node from blocking others
		go func(node string, targetAddr string) {
			defer func() {
				connectingNodesMu.Lock()
				delete(connectingNodes, node)
				connectingNodesMu.Unlock()
			}()

			// Close old connection
			connMu.Lock()
			if oldConn, exists := nodeConns[node]; exists && oldConn != nil {
				oldConn.Close()
				delete(nodeConns, node)
			}
			connMu.Unlock()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			conn, err := grpc.DialContext(ctx, targetAddr,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithKeepaliveParams(keepalive.ClientParameters{
					Time:                120 * time.Second,
					Timeout:             20 * time.Second,
					PermitWithoutStream: true,
				}),
				grpc.WithBlock(),
			)
			cancel()
			if err != nil {
				slog.Error("Failed to connect to node", "node", node, "addr", targetAddr, "err", err)
				return
			}

			connMu.Lock()
			nodeConns[node] = conn
			connMu.Unlock()

			client := pb.NewComputeStreamClient(conn)
			stream, err := client.StreamVideo(context.Background())
			if err != nil {
				slog.Error("Failed to open stream to node", "node", node, "addr", targetAddr, "err", err)
				conn.Close()
				return
			}

			streamsMu.Lock()
			activeStreams[node] = stream
			streamsMu.Unlock()

			if globalScheduler != nil {
				globalScheduler.ResetInFlight(node)
			}

			slog.Info("Established gRPC stream to node", "node", node, "addr", targetAddr)
			go ReadInferenceData(stream, node)
		}(nodeName, addr)
	}
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	slog.Info("WebSocket handler called")

	pathParts := strings.Split(strings.TrimPrefix(r.URL.Path, "/ws/"), "/")
	userID := pathParts[0]

	if userID == "" {
		http.Error(w, "userID is required", http.StatusBadRequest)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		slog.Error("WebSocket upgrade failed", "err", err)
		return
	}

	// Per-client write channel
	writeChan := make(chan interface{}, 2000) // Larger buffer for multi-stream high throughput
	done := make(chan struct{})

	// Writer goroutine - ONLY goroutine that calls WriteJSON for this connection
	go func() {
		defer close(done)
		for msg := range writeChan {
			if err := conn.WriteJSON(msg); err != nil {
				slog.Error("WebSocket write error", "err", err, "userID", userID)
				return
			}
			sendMs := time.Now().UnixMilli()
			if res, ok := msg.(*pb.InferenceResult); ok && res != nil && globalScheduler != nil {
				globalScheduler.RecordFrontendSend(res.FrameId, sendMs)
			}
		}
	}()

	// Store client state
	streamID := fmt.Sprintf("stream-%s", userID)
	cs := &clientState{
		userID:    userID,
		writeChan: writeChan,
		done:      done,
		conn:      conn,
		streamID:  streamID,
	}

	clientStatesMu.Lock()
	if oldState, exists := clientStates[streamID]; exists {
		oldState.Close()
		<-oldState.done
	}
	clientStates[streamID] = cs
	clientStatesMu.Unlock()

	slog.Info("WebSocket connection established for user", "userID", userID, "streamID", streamID)

	ensureOutputCSVs()
	ensureNodeStreams()

	// Read frames from frontend
	go func() {
		defer func() {
			cs.Close()
			<-done

			clientStatesMu.Lock()
			if current, exists := clientStates[streamID]; exists && current == cs {
				delete(clientStates, streamID)
			}
			clientStatesMu.Unlock()

			if globalScheduler != nil {
				globalScheduler.RemoveStream(streamID)
			}

			slog.Info("WebSocket client disconnected", "userID", userID)
		}()

		for {
			messageType, data, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					slog.Error("WebSocket read error", "err", err)
				}
				return
			}

			if messageType != websocket.BinaryMessage {
				slog.Warn("Received non-binary message, skipping")
				continue
			}

			slog.Debug("Received JPEG frame", "size", len(data), "userID", userID)

			nowMs := time.Now().UnixMilli()
			frame := &scheduler.Frame{
				Data:      data,
				Timestamp: nowMs,
				FrameID:   fmt.Sprintf("%s-%d", streamID, time.Now().UnixNano()),
				StreamID:  streamID,
				StageTS: scheduler.StageTimestamps{
					ClientCaptureMs:    nowMs - 33, // Approximate: frame was captured ~33ms ago at 30fps
					SchedulerReceiveMs: nowMs,
				},
			}
			globalScheduler.ScheduleFrame(frame)
		}
	}()
}

func ReadInferenceData(stream grpc.BidiStreamingClient[pb.RTPPacket, pb.InferenceResult], nodeName string) {
	defer func() {
		streamsMu.Lock()
		delete(activeStreams, nodeName)
		streamsMu.Unlock()
		if globalScheduler != nil {
			globalScheduler.ResetInFlight(nodeName)
		}
	}()

	for {
		inferenceData, err := stream.Recv()
		if err == io.EOF {
			slog.Info("Server closed the inference stream", "node", nodeName)
			return
		}
		if err != nil {
			slog.Error("Error receiving inference data", "node", nodeName, "err", err)
			return
		}

		// Emulated network delay on this node's result path (scripts/05_dynamic.sh netem):
		// hold the result for the configured time without blocking later results.
		if d := injectedDelay(nodeName); d > 0 {
			go func(r *pb.InferenceResult) {
				time.Sleep(d)
				processInferenceResult(r, nodeName)
			}(inferenceData)
			continue
		}
		processInferenceResult(inferenceData, nodeName)
	}
}

// processInferenceResult handles one result returned by a compute node.
func processInferenceResult(inferenceData *pb.InferenceResult, nodeName string) {
	// Record result latency with all per-stage timestamps
	if globalScheduler != nil && inferenceData.FrameId != "" {
		var stageTS scheduler.StageTimestamps
		if inferenceData.StageTs != nil {
			inferenceData.StageTs.SchedulerReceiveResultMs = time.Now().UnixMilli()

			stageTS = scheduler.StageTimestamps{
				ClientCaptureMs:          inferenceData.StageTs.ClientCaptureMs,
				SchedulerReceiveMs:       inferenceData.StageTs.SchedulerReceiveMs,
				SchedulerDecisionMs:      inferenceData.StageTs.SchedulerDecisionMs,
				ComputeReceiveMs:         inferenceData.StageTs.ComputeReceiveMs,
				UDPSendMs:                inferenceData.StageTs.UdpSendMs,
				PythonReceiveMs:          inferenceData.StageTs.PythonReceiveMs,
				YOLOInferenceStartMs:     inferenceData.StageTs.YoloInferenceStartMs,
				YOLOInferenceEndMs:       inferenceData.StageTs.YoloInferenceEndMs,
				PythonGRPCSendMs:         inferenceData.StageTs.PythonGrpcSendMs,
				ComputeReceiveResultMs:   inferenceData.StageTs.ComputeReceiveResultMs,
				SchedulerReceiveResultMs: inferenceData.StageTs.SchedulerReceiveResultMs,
				FrontendSendMs:           time.Now().UnixMilli(), // Set when we send to frontend
			}
		}
		globalScheduler.RecordResultLatency(inferenceData.FrameId, nodeName, stageTS)
	}

	slog.Debug("Received inference results",
		"node", nodeName,
		"timestamp", inferenceData.Timestamp,
		"detections", len(inferenceData.Detections),
		"frame_id", inferenceData.FrameId,
		"stream_id", inferenceData.StreamId)

	// Find the right client to send to by StreamID
	clientStatesMu.RLock()
	cs, ok := clientStates[inferenceData.StreamId]
	var targetCh chan interface{}
	if ok {
		targetCh = cs.writeChan
	}
	clientStatesMu.RUnlock()

	if targetCh != nil {
		select {
		case targetCh <- inferenceData:
		default:
			slog.Warn("WebSocket/gRPC write channel full, dropping result", "node", nodeName, "streamID", inferenceData.StreamId)
			if globalScheduler != nil {
				globalScheduler.IncrementDroppedFrames()
			}
		}
	} else {
		slog.Warn("No client state found for streamID", "streamID", inferenceData.StreamId, "node", nodeName)
	}
}

// injectedDelay returns the emulated extra latency for a node, read from
// /tmp/aset_delay_<node>_ms (written by scripts/05_dynamic.sh). Cached for 200 ms.
var (
	delayMu    sync.Mutex
	delayCache = map[string]time.Duration{}
	delayRead  = map[string]time.Time{}
)

func injectedDelay(node string) time.Duration {
	delayMu.Lock()
	defer delayMu.Unlock()
	if t, ok := delayRead[node]; ok && time.Since(t) < 200*time.Millisecond {
		return delayCache[node]
	}
	delayRead[node] = time.Now()
	var d time.Duration
	if b, err := os.ReadFile("/tmp/aset_delay_" + node + "_ms"); err == nil {
		var ms float64
		if _, err := fmt.Sscanf(strings.TrimSpace(string(b)), "%f", &ms); err == nil && ms > 0 {
			d = time.Duration(ms * float64(time.Millisecond))
		}
	}
	delayCache[node] = d
	return d
}

func init() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
}

func resolvePolicyPreset(policy int, rlModel, metaModel string) (int, string, string) {
	skipMeta := strings.EqualFold(strings.TrimSpace(metaModel), "none")
	if skipMeta {
		metaModel = ""
	}
	switch policy {
	case -2:
		return -1, rlModel, metaModel
	case 7:
		if !skipMeta && metaModel == "" {
			metaModel = "rl/meta_ddqn_policy.json"
		}
		return 7, rlModel, metaModel
	case 8:
		if rlModel == "" {
			rlModel = "rl/ddqn_policy.json"
		}
		return 8, rlModel, metaModel
	case 9:
		if rlModel == "" {
			rlModel = "rl/dqn_policy.json"
		}
		return 8, rlModel, metaModel
	case 10:
		if metaModel == "" {
			metaModel = "rl/meta_ddqn_policy.json"
		}
		return 10, rlModel, metaModel
	case 11:
		if metaModel == "" {
			metaModel = "rl/meta_dqn_policy.json"
		}
		return 10, rlModel, metaModel
	case 12:
		if metaModel == "" {
			metaModel = "rl/meta_ddqn_power.json"
		}
		return 12, rlModel, metaModel
	case 13:
		if metaModel == "" {
			metaModel = "rl/meta_ddqn_power.json"
		}
		return 10, rlModel, metaModel
	case 14:
		if metaModel == "" {
			metaModel = "rl/meta_dqn_power.json"
		}
		return 10, rlModel, metaModel
	default:
		return policy, rlModel, metaModel
	}
}

func parseEndpointList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if ep := strings.TrimSpace(part); ep != "" {
			out = append(out, ep)
		}
	}
	return out
}

func applySchedulerEnvDefaults() (string, []string, map[string]string) {
	set := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if !set["policy"] {
		if v := strings.TrimSpace(os.Getenv("POLICY")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*forcedPolicyFlag = n
			}
		}
	}
	if !set["transport"] {
		if v := strings.TrimSpace(os.Getenv("TRANSPORT")); v != "" {
			*transportFlag = strings.ToLower(v)
		}
	}
	if !set["mqtt-broker"] {
		if v := strings.TrimSpace(os.Getenv("MQTT_BROKER")); v != "" {
			*mqttBrokerFlag = v
		} else if *transportFlag == "mqtt" {
			var host string
			if addrs := parseEndpointList(os.Getenv("FW_ADDR_MOSQUITTO")); len(addrs) > 0 {
				host = addrs[0]
			}
			if host == "" {
				host = strings.TrimSpace(os.Getenv("FW_MAIN_ADDR"))
			}
			if host == "" {
				host = "127.0.0.1"
			}
			mport := strings.TrimSpace(os.Getenv("MQTT_PORT"))
			if mport == "" {
				mport = "1884"
			}
			*mqttBrokerFlag = fmt.Sprintf("tcp://%s:%s", host, mport)
		}
	}
	if !set["mqtt-qos"] {
		if v := strings.TrimSpace(os.Getenv("MQTT_QOS")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*mqttQoSFlag = n
			}
		}
	}
	if !set["dqn-addr"] {
		if v := strings.TrimSpace(os.Getenv("DQN_ADDR")); v != "" {
			*dqnAddr = v
		}
	}
	if !set["epsilon"] {
		if v := strings.TrimSpace(os.Getenv("EPSILON")); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				*epsilonFlag = f
			}
		}
	}
	if !set["epsilon-min"] {
		if v := strings.TrimSpace(os.Getenv("EPSILON_MIN")); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				*epsilonMinFlag = f
			}
		}
	}
	if !set["rl-model"] {
		if v := strings.TrimSpace(os.Getenv("RL_MODEL")); v != "" {
			*rlModelFlag = v
		}
	}
	if !set["meta-model"] {
		if v := strings.TrimSpace(os.Getenv("META_MODEL")); v != "" {
			*metaModelFlag = v
		}
	}
	if !set["rl-epsilon"] {
		if v := strings.TrimSpace(os.Getenv("RL_EPSILON")); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				*rlEpsilonFlag = f
			}
		}
	}
	if !set["slo-ms"] {
		if v := strings.TrimSpace(os.Getenv("SLO_MS")); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				*sloFlag = f
			}
		}
	}
	if !set["max-inflight"] {
		if v := strings.TrimSpace(os.Getenv("MAX_INFLIGHT")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*maxInFlightFlag = n
			}
		}
	}
	if !set["no-failover"] {
		if v := strings.TrimSpace(os.Getenv("NO_FAILOVER")); v == "1" || strings.EqualFold(v, "true") {
			*noFailoverFlag = true
		}
	}
	if !set["edge-nats-url"] {
		if v := strings.TrimSpace(os.Getenv("EDGE_NATS_URL")); v != "" {
			*edgeNatsURLFlag = v
		} else if mainAddr := strings.TrimSpace(os.Getenv("FW_MAIN_ADDR")); mainAddr != "" {
			*edgeNatsURLFlag = fmt.Sprintf("nats://%s:4223", mainAddr)
		}
	}
	if !set["compute-nodes"] {
		if v := strings.TrimSpace(os.Getenv("FW_NODES_COMPUTE")); v != "" {
			*computeNodesFlag = v
		}
	}

	*forcedPolicyFlag, *rlModelFlag, *metaModelFlag = resolvePolicyPreset(*forcedPolicyFlag, *rlModelFlag, *metaModelFlag)

	var dynNodes []string
	var dynAddrs map[string]string
	if !set["node1-addr"] && !set["node2-addr"] && !set["node3-addr"] {
		if eps := parseEndpointList(os.Getenv("FW_ENDPOINTS_COMPUTE")); len(eps) > 0 {
			dynNodes = make([]string, len(eps))
			dynAddrs = make(map[string]string, len(eps))
			for i, ep := range eps {
				name := fmt.Sprintf("node%d", i+1)
				dynNodes[i] = name
				dynAddrs[name] = ep
			}
		}
	}

	metricsPath := "scheduler_metrics.csv"
	if runID := strings.TrimSpace(os.Getenv("RUN_ID")); runID != "" {
		outDir := filepath.Join("results", runID)
		if err := os.MkdirAll(outDir, 0755); err != nil {
			slog.Error("Failed to create run output directory", "dir", outDir, "err", err)
		} else {
			metricsPath = filepath.Join(outDir, "scheduler_metrics.csv")
			if !set["decisions"] && *decisionsFlag != "" {
				*decisionsFlag = filepath.Join(outDir, filepath.Base(*decisionsFlag))
			}
			if !set["frame-stages"] && *frameStagesFlag != "" {
				*frameStagesFlag = filepath.Join(outDir, filepath.Base(*frameStagesFlag))
			}
		}
	}

	return metricsPath, dynNodes, dynAddrs
}

func registerSchedulerWithEngine(ctx context.Context, listenPort string) {
	natsURL := strings.TrimSpace(os.Getenv("CENTRAL_NATS_URL"))
	if natsURL == "" {
		return
	}
	advertise := strings.TrimSpace(os.Getenv("ADVERTISE_ADDR"))
	if advertise == "" {
		slog.Warn("CENTRAL_NATS_URL is set but ADVERTISE_ADDR is empty; scheduler will not register")
		return
	}
	appID := strings.TrimSpace(os.Getenv("APP_ID"))
	if appID == "" {
		appID = "video_inference_dqn"
	}
	componentID := strings.TrimSpace(os.Getenv("COMPONENT_ID"))
	if componentID == "" {
		componentID = "scheduler"
	}
	id := strings.TrimSpace(os.Getenv("NODE_ID"))
	if id == "" {
		id, _ = os.Hostname()
	}
	endpoint := net.JoinHostPort(advertise, listenPort)

	var nc *nats.Conn
	for {
		var err error
		nc, err = nats.Connect(
			natsURL,
			nats.Name(fmt.Sprintf("%s-%s-%s", appID, componentID, id)),
			nats.RetryOnFailedConnect(true),
			nats.ReconnectWait(2*time.Second),
			nats.MaxReconnects(-1),
		)
		if err == nil {
			break
		}
		slog.Warn("engine registration: nats connect failed", "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	defer nc.Close()

	req := &epb.AppRegistrationRequest{
		AppId:       appID,
		ComponentId: componentID,
		NodeId:      id,
		Endpoint:    endpoint,
	}
	data, _ := proto.Marshal(req)

	logged := false
	for {
		msg, err := nc.Request("c2.engine.app_register", data, 2*time.Second)
		if err != nil {
			slog.Warn("engine registration failed", "err", err)
			logged = false
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		var resp epb.AppRegistrationResponse
		if err := proto.Unmarshal(msg.Data, &resp); err != nil || !resp.Success {
			slog.Warn("engine registration rejected", "err", err)
			logged = false
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
				continue
			}
		}
		if !logged {
			slog.Info("Registered scheduler with engine", "node_id", id, "endpoint", endpoint)
			logged = true
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
}

func buildNodeSlotMap(computeNodesRaw string, slots []string) map[string]string {
	m := make(map[string]string, len(slots)*2)
	for i, id := range parseEndpointList(computeNodesRaw) {
		slot := fmt.Sprintf("node%d", i+1)
		if i < len(slots) {
			slot = slots[i]
		}
		m[id] = slot
	}
	for _, slot := range slots {
		if _, exists := m[slot]; !exists {
			m[slot] = slot
		}
	}
	return m
}

func applyResourceMetrics(sched *scheduler.Scheduler, slotMap map[string]string, rm *epb.ResourceMetrics) (string, bool) {
	if sched == nil || rm == nil {
		return "", false
	}
	slot, ok := slotMap[rm.NodeId]
	if !ok {
		return "", false
	}
	hw := scheduler.HardwareMetrics{
		CPU:    float64(rm.CpuPercent),
		Memory: float64(rm.MemoryPercent),
	}
	if rm.GpuPercent != nil {
		hw.HasGPU = true
		hw.GPU = float64(*rm.GpuPercent)
	}
	if rm.TemperatureC != nil {
		hw.HasTemperature = true
		hw.Temperature = float64(*rm.TemperatureC)
	} else if rm.GpuTemperatureC != nil {
		hw.HasTemperature = true
		hw.Temperature = float64(*rm.GpuTemperatureC)
	}
	if rm.PowerMw != nil {
		hw.HasPower = true
		hw.Power = float64(*rm.PowerMw) / 1000.0
	}
	sched.UpdateHardwareMetrics(slot, hw)
	return slot, true
}

func subscribeResourceMetrics(ctx context.Context, natsURL string, slotMap map[string]string, sched *scheduler.Scheduler) {
	if strings.TrimSpace(natsURL) == "" {
		slog.Warn("EDGE_NATS_URL not set; skipping resource_monitor subscription")
		return
	}
	var nc *nats.Conn
	for {
		var err error
		nc, err = nats.Connect(
			natsURL,
			nats.Name("video_inference_dqn-scheduler-metrics"),
			nats.RetryOnFailedConnect(true),
			nats.ReconnectWait(2*time.Second),
			nats.MaxReconnects(-1),
		)
		if err == nil {
			break
		}
		slog.Warn("resource metrics: edge NATS connect failed", "url", natsURL, "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	defer nc.Close()

	var seen sync.Map
	sub, err := nc.Subscribe("edge.metrics.resource.>", func(msg *nats.Msg) {
		var rm epb.ResourceMetrics
		if err := proto.Unmarshal(msg.Data, &rm); err != nil {
			slog.Warn("resource metrics: bad protobuf payload", "subject", msg.Subject, "err", err)
			return
		}
		if rm.NodeId == "" {
			rm.NodeId = strings.TrimPrefix(msg.Subject, "edge.metrics.resource.")
		}
		slot, ok := applyResourceMetrics(sched, slotMap, &rm)
		if !ok {
			return
		}
		if _, loaded := seen.LoadOrStore(rm.NodeId, struct{}{}); !loaded {
			slog.Info("Receiving resource_monitor metrics",
				"node_id", rm.NodeId,
				"slot", slot,
				"source", rm.StatsSource,
				"jetson", rm.JetsonStatsOk,
			)
		}
	})
	if err != nil {
		slog.Error("resource metrics: subscribe failed", "err", err)
		return
	}
	defer sub.Unsubscribe()

	slog.Info("Subscribed to edge.metrics.resource.>", "url", natsURL, "slots", slotMap)
	<-ctx.Done()
}

const metricsCSVHeader = "timestamp,cpu,memory,temperature,queue,latency,throughput,power,selected_policy,selected_node,qos,dqn_inference_ms,exploration_ms,exploitation_ms,scheduler_decision_ms,total_frames,dropped_frames,scheduler_queue_len,node1_frames,node2_frames,node3_frames,node1_throughput,node2_throughput,node3_throughput,avg_inference_latency,policy0_frames,policy1_frames,policy2_frames,policy3_frames,end_to_end_latency_ms,fps,scheduler_utilization,s1_client_to_sched_ms,s2_sched_decision_ms,s3_sched_to_compute_ms,s4_compute_to_python_ms,s5_python_decode_ms,s6_yolo_inference_ms,s7_python_to_compute_ms,s8_compute_to_sched_ms,s9_sched_to_frontend_ms,node1_gpu,node2_gpu,node3_gpu,node1_cpu,node2_cpu,node3_cpu,node1_memory,node2_memory,node3_memory,policy4_frames,node1_pred_w,node2_pred_w,node3_pred_w,node1_power,node2_power,node3_power\n"

type metricsCSVRow struct {
	ts         int64
	sel        scheduler.NodeMetrics
	selPol     int
	selNode    string
	qos        float64
	dqnDur     float64
	exploreDur float64
	exploitDur float64
	decDur     float64
	total      int64
	dropped    int64
	queueLen   int64
	n1, n2, n3 int64
	m1, m2, m3 scheduler.NodeMetrics
	p0, p1, p2 int64
	p3, p4     int64
	e2eLatency float64
	fps        float64
	util       float64
	avgStages  scheduler.PerStageLatency
	predW      map[string]float64
}

func formatMetricsCSVRow(r metricsCSVRow) string {
	return fmt.Sprintf("%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d,%s,%.4f,%.2f,%.2f,%.2f,%.2f,%d,%d,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f\n",
		r.ts, r.sel.CPU, r.sel.Memory, r.sel.Temperature, r.sel.Queue, r.sel.Latency, r.sel.Throughput, r.sel.Power,
		r.selPol, r.selNode, r.qos, r.dqnDur, r.exploreDur, r.exploitDur, r.decDur,
		r.total, r.dropped, r.queueLen, r.n1, r.n2, r.n3,
		r.m1.Throughput, r.m2.Throughput, r.m3.Throughput, r.sel.Latency,
		r.p0, r.p1, r.p2, r.p3, r.e2eLatency, r.fps, r.util,
		r.avgStages.Stage1_ClientToScheduler,
		r.avgStages.Stage2_SchedulerDecision,
		r.avgStages.Stage3_SchedulerToCompute,
		r.avgStages.Stage4_ComputeToPython,
		r.avgStages.Stage5_PythonDecode,
		r.avgStages.Stage6_YOLOInference,
		r.avgStages.Stage7_PythonToCompute,
		r.avgStages.Stage8_ComputeToScheduler,
		r.avgStages.Stage9_SchedulerToFrontend,
		r.m1.GPU, r.m2.GPU, r.m3.GPU,
		r.m1.CPU, r.m2.CPU, r.m3.CPU,
		r.m1.Memory, r.m2.Memory, r.m3.Memory,
		r.p4, r.predW["node1"], r.predW["node2"], r.predW["node3"],
		r.m1.Power, r.m2.Power, r.m3.Power,
	)
}

func main() {
	flag.Parse()
	metricsCSVPath, dynNodes, dynAddrs := applySchedulerEnvDefaults()

	// Configure node addresses from FW_ENDPOINTS_COMPUTE or CLI flags.
	var nodes []string
	if len(dynNodes) > 0 {
		nodes = dynNodes
		nodeAddrs = dynAddrs
	} else {
		nodes = []string{"node1", "node2"}
		nodeAddrs["node1"] = *node1Addr
		nodeAddrs["node2"] = *node2Addr
		if *node3Addr != "" && *node3Addr != "none" && *node3Addr != "disabled" {
			nodes = append(nodes, "node3")
			nodeAddrs["node3"] = *node3Addr
		} else {
			delete(nodeAddrs, "node3")
		}
	}

	winConfig := scheduler.WindowConfig{
		Enabled:    *enableWindow,
		WindowSize: *windowSize,
	}

	globalScheduler = scheduler.NewScheduler(nodes, *dqnAddr, winConfig)
	globalScheduler.ForcedPolicy = *forcedPolicyFlag
	globalScheduler.SetExploration(*epsilonFlag, *epsilonMinFlag)
	globalScheduler.DisableFailover = *noFailoverFlag
	globalScheduler.MaxInFlight = *maxInFlightFlag
	scheduler.SetSchedulingSLO(*sloFlag)
	if *rlModelFlag != "" {
		if err := globalScheduler.LoadRLModel(*rlModelFlag, *rlEpsilonFlag); err != nil {
			slog.Error("could not load RL model", "path", *rlModelFlag, "err", err)
			os.Exit(1)
		}
		slog.Info("RL model loaded", "path", *rlModelFlag, "epsilon", *rlEpsilonFlag)
	}
	if *metaModelFlag != "" {
		if err := globalScheduler.LoadMetaModel(*metaModelFlag); err != nil {
			slog.Error("could not load two-level model", "path", *metaModelFlag, "err", err)
			os.Exit(1)
		}
		slog.Info("Two-level model loaded", "path", *metaModelFlag)
	}
	if *decisionsFlag != "" {
		if err := scheduler.EnableDecisionCSV(*decisionsFlag, len(nodes)); err != nil {
			slog.Error("could not open decision log", "err", err)
		}
	}
	if *frameStagesFlag != "" {
		if err := scheduler.EnableFrameStagesCSV(*frameStagesFlag); err != nil {
			slog.Error("could not open per-frame stage CSV", "err", err)
		}
	}
	slog.Info("Scheduler config", "policy", *forcedPolicyFlag, "epsilon", *epsilonFlag, "epsilon_min", *epsilonMinFlag, "no_failover", *noFailoverFlag, "max_inflight", *maxInFlightFlag, "nodes", nodes)

	// Load stream overrides for benchmarking
	overrides := loadBenchmarkOverrides()
	if len(overrides) > 0 {
		globalScheduler.SetStreamOverrides(overrides)
	}

	if mqttMode() {
		startMQTT()
		slog.Info("Transport: MQTT", "broker", *mqttBrokerFlag, "qos", *mqttQoSFlag)
	} else {
		slog.Info("Transport: gRPC streams")
	}

	// Proactively connect to all compute nodes immediately at startup
	ensureNodeStreams()

	// Persistent watchdog: keeps gRPC streams to all nodes active 100% of the time
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		for range ticker.C {
			ensureNodeStreams()
		}
	}()

	var err error
	metricsCSV, err = scheduler.NewReopeningCSV(metricsCSVPath, metricsCSVHeader, 0, time.Second)
	if err != nil {
		slog.Error("Failed to open metrics CSV file", "path", metricsCSVPath, "err", err)
	} else {
		go func() {
			for entry := range logChan {
				if err := metricsCSV.WriteString(entry.line, entry.active); err != nil {
					slog.Warn("Failed to write metrics CSV row", "err", err)
				}
			}
		}()
	}

	// Non-blocking dispatch with frame drop policy
	globalScheduler.OnDispatch = func(node scheduler.Node, f *scheduler.Frame) {
		globalScheduler.IncrementInFlight(string(node))

		if mqttMode() {
			data, err := proto.Marshal(buildPacket(f))
			if err == nil {
				t := mqttClient.Publish("aset/node/"+string(node)+"/frames", byte(*mqttQoSFlag), false, data)
				if !t.WaitTimeout(5 * time.Second) {
					err = fmt.Errorf("publish timeout")
				} else {
					err = t.Error()
				}
			}
			if err != nil {
				slog.Error("MQTT: failed to publish frame, dropping", "node", string(node), "frame_id", f.FrameID, "err", err)
				globalScheduler.DecrementInFlight(string(node))
				globalScheduler.IncrementDroppedFrames()
			}
			return
		}

		// Non-blocking send with safety timeout
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		maxRetries := 2
		for attempt := 0; attempt < maxRetries; attempt++ {
			streamsMu.RLock()
			stream, exists := activeStreams[string(node)]
			streamsMu.RUnlock()

			if !exists || stream == nil {
				slog.Warn("No active stream, attempting reconnect", "node", string(node), "attempt", attempt+1)
				ensureNodeStreams()
				select {
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					globalScheduler.DecrementInFlight(string(node))
					globalScheduler.IncrementDroppedFrames()
					return
				}
				continue
			}

			// Send with frame metadata and per-stage timestamps
			pkt := buildPacket(f)

			err := stream.Send(pkt)
			if err == nil {
				return
			}

			slog.Error("Failed to dispatch frame, removing stream", "node", string(node), "err", err, "attempt", attempt+1)
			streamsMu.Lock()
			delete(activeStreams, string(node))
			streamsMu.Unlock()

			ensureNodeStreams()
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				globalScheduler.DecrementInFlight(string(node))
				globalScheduler.IncrementDroppedFrames()
				return
			}
		}

		slog.Error("Failed to dispatch frame after retries, dropping", "node", string(node), "frame_id", f.FrameID)
		globalScheduler.DecrementInFlight(string(node))
		globalScheduler.IncrementDroppedFrames()
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	defer bgCancel()

	// Subscribe to framework resource_monitor metrics over Edge NATS.
	slotMap := buildNodeSlotMap(*computeNodesFlag, nodes)
	go subscribeResourceMetrics(bgCtx, *edgeNatsURLFlag, slotMap, globalScheduler)

	// Telemetry logging goroutine with per-stage latency
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		var lastTotalFrames int64
		var lastTime = time.Now()

		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
			}
			if globalScheduler == nil {
				continue
			}

			now := time.Now()
			elapsed := now.Sub(lastTime).Seconds()
			lastTime = now

			globalScheduler.StatsMu.RLock()
			total := globalScheduler.TotalFrames
			n1 := globalScheduler.NodeFrames["node1"]
			n2 := globalScheduler.NodeFrames["node2"]
			n3 := globalScheduler.NodeFrames["node3"]
			p0 := globalScheduler.PolicyFrames[0]
			p1 := globalScheduler.PolicyFrames[1]
			p2 := globalScheduler.PolicyFrames[2]
			p3 := globalScheduler.PolicyFrames[3]
			p4 := globalScheduler.PolicyFrames[4]
			predW := globalScheduler.PredictedPower()
			dqnDur := globalScheduler.DqnInferenceTime
			decDur := globalScheduler.DecisionTime
			exploreDur := globalScheduler.ExplorationTime
			exploitDur := globalScheduler.ExploitationTime
			selNode := globalScheduler.LastSelectedNode
			selPol := globalScheduler.LastSelectedPolicy
			dropped := globalScheduler.GetDroppedFrames()
			queueLen := globalScheduler.GetSchedulerQueueLen()
			globalScheduler.StatsMu.RUnlock()

			if selNode == "" {
				selNode = "node1"
			}

			m, exists := globalScheduler.GetNodeMetrics(selNode)
			if !exists {
				continue
			}

			clientStatesMu.RLock()
			activeClients := len(clientStates)
			clientStatesMu.RUnlock()
			hasActivity := activeClients > 0 || total != lastTotalFrames

			// Calculate FPS
			fps := float64(total-lastTotalFrames) / elapsed
			lastTotalFrames = total

			// Get per-node throughput
			m1, _ := globalScheduler.GetNodeMetrics("node1")
			m2, _ := globalScheduler.GetNodeMetrics("node2")
			m3, _ := globalScheduler.GetNodeMetrics("node3")

			qos := calculateQoS(m)
			ts := time.Now().Unix()

			// End-to-end latency proxy
			var e2eLatency float64
			globalScheduler.StatsMu.RLock()
			e2eLatency = dqnDur + decDur + m.Latency
			globalScheduler.StatsMu.RUnlock()

			// Scheduler utilization
			var utilization float64
			if total > 0 {
				utilization = float64(total-dropped) / float64(total) * 100.0
			}

			// Get per-stage latency averages
			avgStages := globalScheduler.GetAvgStageLatency()

			slog.Info("Metrics Telemetry",
				"time", ts,
				"node", selNode,
				"policy", selPol,
				"cpu", fmt.Sprintf("%.1f%%", m.CPU),
				"mem", fmt.Sprintf("%.1f%%", m.Memory),
				"temp", fmt.Sprintf("%.1fC", m.Temperature),
				"queue", m.Queue,
				"lat", fmt.Sprintf("%.1fms", m.Latency),
				"tp", fmt.Sprintf("%.1ffps", m.Throughput),
				"power", fmt.Sprintf("%.2fW", m.Power),
				"qos", fmt.Sprintf("%.3f", qos),
				"dqn_ms", fmt.Sprintf("%.2fms", dqnDur),
				"decision_ms", fmt.Sprintf("%.2fms", decDur),
				"explore_ms", fmt.Sprintf("%.2fms", exploreDur),
				"exploit_ms", fmt.Sprintf("%.2fms", exploitDur),
				"total_frames", total,
				"dropped_frames", dropped,
				"scheduler_queue", queueLen,
				"fps", fmt.Sprintf("%.1f", fps),
				"utilization", fmt.Sprintf("%.1f%%", utilization),
				"s1_client_to_sched", fmt.Sprintf("%.1f", avgStages.Stage1_ClientToScheduler),
				"s2_sched_decision", fmt.Sprintf("%.1f", avgStages.Stage2_SchedulerDecision),
				"s3_sched_to_compute", fmt.Sprintf("%.1f", avgStages.Stage3_SchedulerToCompute),
				"s4_compute_to_python", fmt.Sprintf("%.1f", avgStages.Stage4_ComputeToPython),
				"s5_python_decode", fmt.Sprintf("%.1f", avgStages.Stage5_PythonDecode),
				"s6_yolo_inference", fmt.Sprintf("%.1f", avgStages.Stage6_YOLOInference),
				"s7_python_to_compute", fmt.Sprintf("%.1f", avgStages.Stage7_PythonToCompute),
				"s8_compute_to_sched", fmt.Sprintf("%.1f", avgStages.Stage8_ComputeToScheduler),
				"s9_sched_to_frontend", fmt.Sprintf("%.1f", avgStages.Stage9_SchedulerToFrontend),
				"e2e_ms", fmt.Sprintf("%.1f", avgStages.TotalEndToEnd),
			)

			logLine := formatMetricsCSVRow(metricsCSVRow{
				ts:         ts,
				sel:        m,
				selPol:     selPol,
				selNode:    selNode,
				qos:        qos,
				dqnDur:     dqnDur,
				exploreDur: exploreDur,
				exploitDur: exploitDur,
				decDur:     decDur,
				total:      total,
				dropped:    dropped,
				queueLen:   queueLen,
				n1:         n1,
				n2:         n2,
				n3:         n3,
				m1:         m1,
				m2:         m2,
				m3:         m3,
				p0:         p0,
				p1:         p1,
				p2:         p2,
				p3:         p3,
				p4:         p4,
				e2eLatency: e2eLatency,
				fps:        fps,
				util:       utilization,
				avgStages:  avgStages,
				predW:      predW,
			})

			select {
			case logChan <- metricsLogEntry{line: logLine, active: hasActivity}:
			default:
				slog.Warn("CSV log channel full, dropping log line")
			}
		}
	}()

	// Set up multiplexed h2c server for WebSocket and gRPC
	gServer := grpc.NewServer()
	pb.RegisterSchedulerStreamServer(gServer, &schedulerGRPCServer{})

	mux := http.NewServeMux()
	mux.HandleFunc("/ws/", wsHandler)

	mainHandler := h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			gServer.ServeHTTP(w, r)
		} else {
			mux.ServeHTTP(w, r)
		}
	}), &http2.Server{})

	lis, err := net.Listen("tcp", *schedulerPort)
	if err != nil {
		slog.Error("Failed to listen", "port", *schedulerPort, "err", err)
		os.Exit(1)
	}
	slog.Info("Server starting (multiplexing gRPC + WebSocket)", "addr", lis.Addr().String())
	go func() {
		if err := http.Serve(lis, mainHandler); err != nil {
			slog.Error("Failed to start server", "err", err)
		}
	}()

	_, listenPort, _ := net.SplitHostPort(lis.Addr().String())
	go registerSchedulerWithEngine(bgCtx, listenPort)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	slog.Info("Shutdown signal received. Cleaning up...")

	// Graceful shutdown
	bgCancel()
	if metricsCSV != nil {
		_ = metricsCSV.Close()
	}
	_ = scheduler.CloseDecisionCSV()
	_ = scheduler.CloseFrameStagesCSV()

	// Close all client connections
	clientStatesMu.Lock()
	for _, cs := range clientStates {
		close(cs.writeChan)
		if cs.conn != nil {
			cs.conn.Close()
		}
	}
	clientStatesMu.Unlock()

	// Close all streams
	streamsMu.Lock()
	for name := range activeStreams {
		delete(activeStreams, name)
	}
	streamsMu.Unlock()

	connMu.Lock()
	for name, conn := range nodeConns {
		if conn != nil {
			conn.Close()
		}
		delete(nodeConns, name)
	}
	connMu.Unlock()

	if globalScheduler != nil {
		globalScheduler.CloseAllConnections()
	}

	slog.Info("Exiting.")
}

type schedulerGRPCServer struct {
	pb.UnimplementedSchedulerStreamServer
}

func (s *schedulerGRPCServer) StreamFrames(stream pb.SchedulerStream_StreamFramesServer) error {
	slog.Info("gRPC client connected to StreamFrames")

	var clientStateRegistered bool
	var streamID string
	var userID string
	var writeChan chan interface{}
	var done chan struct{}

	defer func() {
		if clientStateRegistered {
			clientStatesMu.Lock()
			delete(clientStates, streamID)
			clientStatesMu.Unlock()

			if globalScheduler != nil {
				globalScheduler.RemoveStream(streamID)
			}
			slog.Info("gRPC client stream closed", "streamID", streamID)
		}
	}()

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			slog.Error("gRPC StreamFrames recv error", "err", err)
			return err
		}

		if !clientStateRegistered {
			streamID = req.StreamId
			parts := strings.Split(streamID, "-")
			if len(parts) >= 2 {
				userID = parts[1]
			} else {
				userID = streamID
			}

			writeChan = make(chan interface{}, 500)
			done = make(chan struct{})

			// Writer goroutine for gRPC client
			go func(ch chan interface{}, d chan struct{}) {
				defer close(d)
				for msg := range ch {
					infRes, ok := msg.(*pb.InferenceResult)
					if !ok {
						continue
					}
					if infRes.StageTs != nil {
						infRes.StageTs.FrontendSendMs = time.Now().UnixMilli()
					}
					if err := stream.Send(infRes); err != nil {
						slog.Error("gRPC StreamFrames send error", "err", err, "streamID", streamID)
						return
					}
				}
			}(writeChan, done)

			cs := &clientState{
				userID:    userID,
				writeChan: writeChan,
				done:      done,
				streamID:  streamID,
			}

			clientStatesMu.Lock()
			clientStates[streamID] = cs
			clientStatesMu.Unlock()

			clientStateRegistered = true
			slog.Info("gRPC client state registered", "streamID", streamID, "userID", userID)

			ensureOutputCSVs()
			ensureNodeStreams()
		}

		// Process frame
		nowMs := time.Now().UnixMilli()
		captureMs := req.CaptureTimestampMs
		if captureMs == 0 {
			captureMs = nowMs - 33
		}
		frame := &scheduler.Frame{
			Data:      req.JpegData,
			Timestamp: nowMs,
			FrameID:   req.FrameId,
			StreamID:  req.StreamId,
			StageTS: scheduler.StageTimestamps{
				ClientCaptureMs:    captureMs,
				SchedulerReceiveMs: nowMs,
			},
		}
		globalScheduler.ScheduleFrame(frame)
	}
}

func loadBenchmarkOverrides() map[string]string {
	overrides := make(map[string]string)
	data, err := os.ReadFile("benchmark_config.json")
	if err != nil {
		return overrides
	}
	var config struct {
		Streams []struct {
			StreamID     string `json:"stream_id"`
			AssignedNode string `json:"assigned_node"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(data, &config); err != nil {
		slog.Error("Failed to parse benchmark_config.json for overrides", "err", err)
		return overrides
	}
	for _, s := range config.Streams {
		if s.AssignedNode != "" && s.AssignedNode != "dqn" {
			overrides[s.StreamID] = s.AssignedNode
		}
	}
	slog.Info("Loaded stream overrides", "count", len(overrides))
	return overrides
}
