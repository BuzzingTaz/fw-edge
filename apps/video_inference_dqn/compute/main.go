package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/apps/video_inference_dqn/proto"
	epb "github.com/BuzzingTaz/fw-edge-apps/proto"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/proto"
)

var (
	port        = flag.Int("port", 9997, "The server port")
	udpPort     = flag.Int("udp-port", 5000, "The UDP port to dial")
	trackerPort = flag.Int("tracker-port", 5005, "The gRPC tracker server port")
	mqttBroker  = flag.String("mqtt-broker", "", "MQTT broker address, e.g. tcp://10.42.1.102:1884 (empty = gRPC only)")
	nodeID      = flag.String("node-id", "", "Node name used in MQTT topics: node1, node2 or node3")
	mqttQoS     = flag.Int("mqtt-qos", 0, "MQTT QoS for frames and results (0 or 1)")
)

// --- Per-stream result routing --------------------------------------
type streamResult struct {
	frameID string
	boxes   []*pb.BoundingBox
	// Python-side timestamps (from YoloInferenceResult)
	pythonReceiveMs    int64   // Repurposed from res.Timestamp
	yoloStartMs        int64   // res.YoloStartMs
	yoloEndMs          int64   // res.YoloEndMs
	inferenceLatencyMs float32 // res.InferenceLatencyMs
}

var (
	pendingResults   = make(map[string]chan streamResult)
	pendingResultsMu sync.RWMutex
)

type frameRecvInfo struct {
	Time      time.Time
	StageTs   *pb.StageTimestamps
	UdpSendMs int64
	StreamId  string
}

// Per-frame receive times -- KEYED BY FRAME_ID, NOT TIMESTAMP
type frameRecvTime struct {
	mu    sync.Mutex
	times map[string]frameRecvInfo // frame_id -> receive info
}

func newFrameRecvTime() *frameRecvTime {
	return &frameRecvTime{times: make(map[string]frameRecvInfo)}
}

func (s *frameRecvTime) Store(frameID string, info frameRecvInfo) {
	s.mu.Lock()
	s.times[frameID] = info
	s.mu.Unlock()
}

func (s *frameRecvTime) LoadAndDelete(frameID string) (frameRecvInfo, bool) {
	s.mu.Lock()
	info, ok := s.times[frameID]
	if ok {
		delete(s.times, frameID)
	}
	s.mu.Unlock()
	return info, ok
}

func (s *frameRecvTime) Cleanup(maxAge time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for id, info := range s.times {
		if now.Sub(info.Time) > maxAge {
			delete(s.times, id)
		}
	}
}

// --- Inference Tracker gRPC (receives results from Python) ----------
type inferenceServer struct {
	pb.UnimplementedInferenceTrackerServer
}

func (s *inferenceServer) StreamResults(stream pb.InferenceTracker_StreamResultsServer) error {
	log.Println("Python inference client connected to gRPC stream!")

	for {
		res, err := stream.Recv()
		if err == io.EOF {
			log.Println("Python client cleanly closed the gRPC stream.")
			return stream.SendAndClose(&pb.Ack{Received: true})
		}
		if err != nil {
			log.Printf("gRPC stream error (Python likely disconnected): %v", err)
			return err
		}

		log.Printf("Received %d bounding boxes, frame_id=%s, inference_latency=%.2fms",
			len(res.Boxes), res.FrameId, res.InferenceLatencyMs)

		// Convert YoloBoundingBox to pb.BoundingBox
		var boxes []*pb.BoundingBox
		for _, box := range res.Boxes {
			boxes = append(boxes, &pb.BoundingBox{
				X:          uint64(box.X),
				Y:          uint64(box.Y),
				Dx:         uint64(box.W),
				Dy:         uint64(box.H),
				Label:      box.ClassLabel,
				Confidence: box.Confidence,
			})
		}

		// -- ROUTE result to the correct stream by frame_id --
		pendingResultsMu.RLock()
		ch, ok := pendingResults[res.FrameId]
		pendingResultsMu.RUnlock()

		if ok {
			select {
			case ch <- streamResult{
				frameID:            res.FrameId,
				boxes:              boxes,
				pythonReceiveMs:    res.Timestamp, // Repurposed: was capture time, now = python receive
				yoloStartMs:        res.YoloStartMs,
				yoloEndMs:          res.YoloEndMs,
				inferenceLatencyMs: res.InferenceLatencyMs,
			}:
			case <-time.After(5 * time.Second):
				log.Printf("Timeout delivering result for frame_id=%s", res.FrameId)
			}
		} else {
			log.Printf("No pending stream for frame_id=%s (stream may have closed)", res.FrameId)
		}
	}
}

// Persistent Python TCP connection manager
var (
	pyConn   net.Conn
	pyConnMu sync.Mutex
)

func getPythonConn() (net.Conn, error) {
	pyConnMu.Lock()
	defer pyConnMu.Unlock()

	if pyConn != nil {
		return pyConn, nil
	}

	for attempts := 0; attempts < 30; attempts++ {
		conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", *udpPort))
		if err == nil {
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				tcpConn.SetNoDelay(true)
			}
			pyConn = conn
			log.Printf("Persistent TCP connection established to localhost:%d (TCP_NODELAY enabled)", *udpPort)
			return pyConn, nil
		}
		log.Printf("Waiting for Python TCP server on port %d... (attempt %d/30)", *udpPort, attempts+1)
		time.Sleep(1 * time.Second)
	}
	return nil, fmt.Errorf("python not available")
}

func invalidatePythonConn() {
	pyConnMu.Lock()
	defer pyConnMu.Unlock()
	if pyConn != nil {
		pyConn.Close()
		pyConn = nil
	}
}

// --- Scheduler gRPC (receives frames from scheduler) ----------------
type computeStreamServer struct {
	pb.UnimplementedComputeStreamServer
}

func (*computeStreamServer) StreamVideo(stream grpc.BidiStreamingServer[pb.RTPPacket, pb.InferenceResult]) error {
	log.Println("========== StreamVideo ENTERED ==========")
	return runSession(stream.Context(),
		func(context.Context) (*pb.RTPPacket, error) { return stream.Recv() },
		stream.Send)
}

// runSession forwards frames from recv to the Python worker and sends each result
// back with send. Used by both the gRPC stream and the MQTT subscription.
func runSession(parent context.Context,
	recv func(context.Context) (*pb.RTPPacket, error),
	send func(*pb.InferenceResult) error) error {

	// Use persistent connection to Python TCP server
	conn, err := getPythonConn()
	if err != nil {
		log.Printf("Failed to obtain persistent Python TCP connection: %v", err)
		return fmt.Errorf("python not available: %w", err)
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	errChan := make(chan error, 2)
	var wg sync.WaitGroup

	streamID := fmt.Sprintf("stream-%d", time.Now().UnixNano())
	recvTimes := newFrameRecvTime() // frame_id -> time.Time
	resultCh := make(chan streamResult, 32)

	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				recvTimes.Cleanup(30 * time.Second)
			}
		}
	}()

	// -- Receiver: gets JPEG from scheduler -> forwards to Python --
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			frame, err := recv(ctx)
			if err == io.EOF {
				log.Println("Scheduler closed stream")
				errChan <- nil
				return
			}
			if err != nil {
				log.Printf("Recv error: %v", err)
				errChan <- err
				return
			}

			// log.Printf("Received frame from scheduler: %d bytes, frame_id=%s, stream_id=%s",
			// 	len(frame.Data), frame.FrameId, frame.StreamId)

			// Register this frame_id to route results back to THIS stream
			pendingResultsMu.Lock()
			pendingResults[frame.FrameId] = resultCh
			pendingResultsMu.Unlock()

			// Build combined packet: [frame_id_len:4][frame_id:N][jpeg_size:4][jpeg_data:M]
			frameIDBytes := []byte(frame.FrameId)
			frameIDLen := uint32(len(frameIDBytes))

			packet := make([]byte, 8+len(frameIDBytes)+len(frame.Data))
			binary.BigEndian.PutUint32(packet[0:4], frameIDLen)
			copy(packet[4:4+len(frameIDBytes)], frameIDBytes)
			binary.BigEndian.PutUint32(packet[4+len(frameIDBytes):8+len(frameIDBytes)], uint32(len(frame.Data)))
			copy(packet[8+len(frameIDBytes):], frame.Data)

			_, err = conn.Write(packet)
			if err != nil {
				log.Printf("TCP write failed: %v", err)
				invalidatePythonConn()
				errChan <- err
				return
			}

			// log.Printf("Forwarded JPEG frame: %d bytes, frame_id=%s", len(frame.Data), frame.FrameId)

			// Store receive time keyed by frame_id (NOT timestamp) and capture TCP send time
			recvTimes.Store(frame.FrameId, frameRecvInfo{
				Time:      time.Now(),
				StageTs:   frame.StageTs,
				UdpSendMs: time.Now().UnixMilli(),
				StreamId:  frame.StreamId,
			})
		}
	}()

	// -- Sender: receives results from Python -> sends back to scheduler --
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()

		log.Println("=== SENDER GOROUTINE STARTED ===")

		for {
			select {
			case <-ctx.Done():
				errChan <- ctx.Err()
				return
			case res, ok := <-resultCh:
				if !ok {
					errChan <- nil
					return
				}

				// Compute latency using frame_id lookup (NOT timestamp)
				var originalStageTS *pb.StageTimestamps
				var udpSendMs int64
				var streamID string
				computeRecvResultMs := time.Now().UnixMilli()
				if recvInfo, ok := recvTimes.LoadAndDelete(res.frameID); ok {
					originalStageTS = recvInfo.StageTs
					if originalStageTS != nil {
						originalStageTS.ComputeReceiveMs = recvInfo.Time.UnixMilli()
					}
					udpSendMs = recvInfo.UdpSendMs
					streamID = recvInfo.StreamId
				} else {
					log.Printf("Warning: No receive info found for frame_id=%s", res.frameID)
				}

				// Estimate python_grpc_send_ms as yolo_end_ms + 2ms (post-processing)
				pythonGrpcSendMs := res.yoloEndMs + 2

				// Build StageTimestamps for return journey propagating all original timestamps
				var returnStageTS *pb.StageTimestamps
				if originalStageTS != nil {
					returnStageTS = originalStageTS
				} else {
					returnStageTS = &pb.StageTimestamps{}
				}
				returnStageTS.UdpSendMs = udpSendMs
				returnStageTS.PythonReceiveMs = res.pythonReceiveMs
				returnStageTS.YoloInferenceStartMs = res.yoloStartMs
				returnStageTS.YoloInferenceEndMs = res.yoloEndMs
				returnStageTS.PythonGrpcSendMs = pythonGrpcSendMs
				returnStageTS.ComputeReceiveResultMs = computeRecvResultMs

				// Build result with per-stage timestamps propagated back
				err := send(&pb.InferenceResult{
					Timestamp:          uint64(time.Now().UnixMilli()),
					ProcessingStatus:   0,
					Detections:         res.boxes,
					FrameId:            res.frameID,
					StageTs:            returnStageTS,
					InferenceLatencyMs: res.inferenceLatencyMs,
					StreamId:           streamID,
				})

				if err != nil {
					log.Printf("Error sending inference data to scheduler: %v", err)
					errChan <- err
					return
				}
			}
		}
	}()

	err = <-errChan
	cancel()

	// Clean up all pending results belonging to this stream
	pendingResultsMu.Lock()
	for k, ch := range pendingResults {
		if ch == resultCh {
			delete(pendingResults, k)
		}
	}
	pendingResultsMu.Unlock()

	close(resultCh)
	wg.Wait()
	log.Printf("Stream %s closed cleanly", streamID)
	return err
}

// startMQTT subscribes to this node's frame topic and publishes results, using the
// same session logic as the gRPC path. Runs alongside the gRPC server.
func startMQTT() {
	frameTopic := fmt.Sprintf("aset/node/%s/frames", *nodeID)
	resultTopic := fmt.Sprintf("aset/results/%s", *nodeID)
	frames := make(chan *pb.RTPPacket, 256)

	opts := mqtt.NewClientOptions()
	opts.AddBroker(*mqttBroker)
	opts.SetClientID(fmt.Sprintf("aset-compute-%s-%d", *nodeID, time.Now().UnixNano()))
	opts.SetAutoReconnect(true)
	opts.SetCleanSession(true)
	opts.SetOrderMatters(false)
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		t := c.Subscribe(frameTopic, byte(*mqttQoS), func(_ mqtt.Client, m mqtt.Message) {
			pkt := &pb.RTPPacket{}
			if err := proto.Unmarshal(m.Payload(), pkt); err != nil {
				log.Printf("MQTT: bad frame payload: %v", err)
				return
			}
			frames <- pkt
		})
		t.Wait()
		if t.Error() != nil {
			log.Printf("MQTT: subscribe to %s failed: %v", frameTopic, t.Error())
			return
		}
		log.Printf("MQTT: subscribed to %s, publishing results to %s", frameTopic, resultTopic)
	})
	client := mqtt.NewClient(opts)
	for {
		t := client.Connect()
		t.Wait()
		if t.Error() == nil {
			break
		}
		log.Printf("MQTT: broker %s not reachable (%v), retrying", *mqttBroker, t.Error())
		time.Sleep(2 * time.Second)
	}

	recv := func(ctx context.Context) (*pb.RTPPacket, error) {
		select {
		case p := <-frames:
			return p, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	send := func(r *pb.InferenceResult) error {
		data, err := proto.Marshal(r)
		if err != nil {
			return err
		}
		t := client.Publish(resultTopic, byte(*mqttQoS), false, data)
		if !t.WaitTimeout(5 * time.Second) {
			return fmt.Errorf("publish timeout")
		}
		return t.Error()
	}
	for {
		err := runSession(context.Background(), recv, send)
		log.Printf("MQTT session ended (%v), restarting", err)
		time.Sleep(time.Second)
	}
}

func startComputeGRPCServer() {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *trackerPort))
	if err != nil {
		log.Fatalf("Failed to listen on gRPC port %d: %v", *trackerPort, err)
	}

	s := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	pb.RegisterInferenceTrackerServer(s, &inferenceServer{})

	log.Printf("Go compute gRPC server listening on :%d", *trackerPort)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Failed to serve gRPC: %v", err)
	}
}

func startSchedulerGRPCServer() {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	pb.RegisterComputeStreamServer(s, &computeStreamServer{})

	log.Printf("server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

// registerWithEngine tells the central engine which host:port this compute
// process is listening on. The experiment script reads that list back and
// passes it to the scheduler. No-op when CENTRAL_NATS_URL is unset.
// waitForPythonWorker blocks until the YOLO process accepts the local TCP connection.
// The engine is told about this node only after that, so a client waiting on
// /api/v1/ready does not start the benchmark while the container is still loading.
func waitForPythonWorker() {
	addr := fmt.Sprintf("127.0.0.1:%d", *udpPort)
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
			log.Printf("Python worker is accepting connections on %s", addr)
			return
		}
		log.Printf("waiting for Python worker on %s", addr)
		time.Sleep(time.Second)
	}
}

func firstCSVEntry(raw string) string {
	for _, part := range strings.Split(raw, ",") {
		if v := strings.TrimSpace(part); v != "" {
			return v
		}
	}
	return ""
}

func applyEnvDefaults() {
	set := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if !set["node-id"] {
		if v := os.Getenv("FW_SLOT_NAME"); v != "" {
			*nodeID = v
		} else if v := os.Getenv("COMPUTE_NODE_ID"); v != "" {
			*nodeID = v
		}
	}
	if !set["mqtt-broker"] {
		if v := strings.TrimSpace(os.Getenv("MQTT_BROKER")); v != "" {
			*mqttBroker = v
		} else if strings.EqualFold(strings.TrimSpace(os.Getenv("TRANSPORT")), "mqtt") {
			host := firstCSVEntry(os.Getenv("FW_ADDR_MOSQUITTO"))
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
			*mqttBroker = fmt.Sprintf("tcp://%s:%s", host, mport)
		}
	}
	if !set["mqtt-qos"] {
		if v := strings.TrimSpace(os.Getenv("MQTT_QOS")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*mqttQoS = n
			}
		}
	}
}

func registerWithEngine() {
	natsURL := os.Getenv("CENTRAL_NATS_URL")
	if natsURL == "" {
		return
	}
	waitForPythonWorker()
	advertise := os.Getenv("ADVERTISE_ADDR")
	if advertise == "" {
		log.Printf("CENTRAL_NATS_URL is set but ADVERTISE_ADDR is empty; compute will not register")
		return
	}
	appID := os.Getenv("APP_ID")
	if appID == "" {
		appID = "video_inference_dqn"
	}
	componentID := os.Getenv("COMPONENT_ID")
	if componentID == "" {
		componentID = "compute"
	}
	id := os.Getenv("NODE_ID")
	if id == "" {
		id, _ = os.Hostname()
	}
	endpoint := fmt.Sprintf("%s:%d", advertise, *port)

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
		log.Printf("engine registration: nats connect: %v", err)
		time.Sleep(2 * time.Second)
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
			log.Printf("engine registration: %v", err)
			logged = false
			time.Sleep(2 * time.Second)
			continue
		}
		var resp epb.AppRegistrationResponse
		if err := proto.Unmarshal(msg.Data, &resp); err != nil || !resp.Success {
			log.Printf("engine registration rejected: %v", err)
			logged = false
			time.Sleep(2 * time.Second)
			continue
		}
		if !logged {
			log.Printf("registered with engine as %s at %s", id, endpoint)
			logged = true
		}
		time.Sleep(10 * time.Second)
	}
}

func main() {
	flag.Parse()
	applyEnvDefaults()

	go startComputeGRPCServer()
	go startSchedulerGRPCServer()
	go registerWithEngine()
	if *mqttBroker != "" {
		if *nodeID == "" {
			log.Fatalf("-node-id is required with -mqtt-broker")
		}
		go startMQTT()
	}

	select {}
}
