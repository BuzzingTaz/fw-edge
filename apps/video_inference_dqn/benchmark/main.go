package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/apps/video_inference_dqn/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type StreamConfig struct {
	StreamID     string `json:"stream_id"`
	VideoPath    string `json:"video_path"`
	AssignedNode string `json:"assigned_node"`
}

type Config struct {
	SchedulerAddr string         `json:"scheduler_addr"`
	Streams       []StreamConfig `json:"streams"`
}

var (
	configPath    = flag.String("config", "benchmark_config.json", "Path to benchmark config file")
	schedulerAddr = flag.String("scheduler-addr", "", "Scheduler gRPC address override (or FW_ENDPOINTS_SCHEDULER / SCHEDULER_ADDR env)")
	duration      = flag.Int("duration", 60, "Benchmark duration in seconds")
	fps           = flag.Float64("fps", 30.0, "Target FPS per stream (e.g. 4.0 for 80 FPS total across 20 streams)")
	numStreams    = flag.Int("streams", 0, "Number of concurrent streams (0 = all streams in config; >len(config) clones entries)")
	warmup        = flag.Int("warmup", 10, "Seconds at start excluded from percentile statistics")
	perFrameCSV   = flag.String("out", "", "Optional per-frame CSV path (stream_id,send_ms,recv_ms,e2e_ms,in_window)")
	summaryPath   = flag.String("summary", "", "Optional JSON summary path (p50/p95/p99, fps, drops)")
	runIDFlag     = flag.String("run-id", "", "Run identifier (or RUN_ID env) for output paths and edge_ingest resource export")
	edgeIngestURL = flag.String("edge-ingest-url", "", "Optional edge_ingest base URL (or EDGE_INGEST_URL / FW_MAIN_ADDR env) to dump resource_telemetry.csv")
	resourceCSV   = flag.String("resource-out", "", "Optional local output path for resource_telemetry.csv copied from edge_ingest")
	jitterStart   = flag.Bool("phase-jitter", true, "Start each stream at a random phase within one frame interval (avoids synchronized bursts)")
	jpegDir       = flag.String("jpeg-dir", "", "Optional directory of real .jpg frames to cycle through instead of the synthetic frame")
	readyTimeout  = flag.Duration("ready-timeout", 1*time.Minute, "How long to wait for scheduler connection before giving up")
)

// Per-frame latency samples (only frames sent after warmup)
type sample struct {
	streamID string
	sendMs   int64
	recvMs   int64
	e2e      int64
	inWindow bool
}

var (
	samplesMu  sync.Mutex
	samples    []sample
	runStartMs int64
	sentInWin  int64
)

// Statistics tracking
var (
	totalSent    int64
	totalRecv    int64
	totalDropped int64
	latencySumMs int64
	latencyCount int64
	maxLatencyMs int64
)

func generateMockJPEG() []byte {
	img := image.NewRGBA(image.Rect(0, 0, 640, 480))
	// Draw a solid dark background with a random colored circle to simulate movement
	bgColor := color.RGBA{30, 30, 30, 255}
	for x := 0; x < 640; x++ {
		for y := 0; y < 480; y++ {
			img.Set(x, y, bgColor)
		}
	}

	// Draw simulated object
	circleColor := color.RGBA{
		uint8(100 + rand.Intn(155)),
		uint8(100 + rand.Intn(155)),
		uint8(100 + rand.Intn(155)),
		255,
	}
	cx, cy, r := 320+rand.Intn(100)-50, 240+rand.Intn(100)-50, 40
	for x := cx - r; x <= cx+r; x++ {
		for y := cy - r; y <= cy+r; y++ {
			if (x-cx)*(x-cx)+(y-cy)*(y-cy) <= r*r {
				img.Set(x, y, circleColor)
			}
		}
	}

	var buf bytes.Buffer
	jpeg.Encode(&buf, img, &jpeg.Options{Quality: 75})
	return buf.Bytes()
}

func runStream(ctx context.Context, client pb.SchedulerStreamClient, streamConf StreamConfig, frames [][]byte, wg *sync.WaitGroup) {
	defer wg.Done()

	stream, err := client.StreamFrames(ctx)
	if err != nil {
		log.Printf("[%s] Failed to establish gRPC stream: %v", streamConf.StreamID, err)
		return
	}
	defer stream.CloseSend()

	log.Printf("[%s] Started streaming (pinned to %s)...", streamConf.StreamID, streamConf.AssignedNode)

	// Receiver loop
	go func() {
		for {
			res, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				// Don't log read errors if context is cancelled
				if ctx.Err() == nil {
					log.Printf("[%s] Stream recv error: %v", streamConf.StreamID, err)
				}
				return
			}

			atomic.AddInt64(&totalRecv, 1)
			if res.StageTs != nil && res.StageTs.ClientCaptureMs > 0 {
				nowMs := time.Now().UnixMilli()
				e2e := nowMs - res.StageTs.ClientCaptureMs
				inWin := res.StageTs.ClientCaptureMs >= runStartMs+int64(*warmup)*1000
				samplesMu.Lock()
				samples = append(samples, sample{streamConf.StreamID, res.StageTs.ClientCaptureMs, nowMs, e2e, inWin})
				samplesMu.Unlock()
				atomic.AddInt64(&latencySumMs, e2e)
				atomic.AddInt64(&latencyCount, 1)

				for {
					currMax := atomic.LoadInt64(&maxLatencyMs)
					if e2e <= currMax || atomic.CompareAndSwapInt64(&maxLatencyMs, currMax, e2e) {
						break
					}
				}
			}
		}
	}()

	// Sender loop (configurable target FPS per stream)
	targetFPS := *fps
	if targetFPS <= 0 {
		targetFPS = 30.0
	}
	interval := time.Duration(float64(time.Second) / targetFPS)
	// Random phase offset so independent cameras do not all fire on the same tick
	if *jitterStart {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(rand.Int63n(int64(interval)))):
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	frameCounter := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			frameCounter++
			frameID := fmt.Sprintf("%s-frame-%d-%d", streamConf.StreamID, frameCounter, time.Now().UnixNano())
			captureTime := time.Now().UnixMilli()

			jpegData := frames[(frameCounter-1)%len(frames)]
			frame := &pb.ClientFrame{
				JpegData:           jpegData,
				StreamId:           streamConf.StreamID,
				FrameId:            frameID,
				CaptureTimestampMs: captureTime,
				StageTs: &pb.StageTimestamps{
					ClientCaptureMs: captureTime,
				},
			}

			if err := stream.Send(frame); err != nil {
				log.Printf("[%s] Send failed: %v", streamConf.StreamID, err)
				atomic.AddInt64(&totalDropped, 1)
				return
			}
			atomic.AddInt64(&totalSent, 1)
			if captureTime >= runStartMs+int64(*warmup)*1000 {
				atomic.AddInt64(&sentInWin, 1)
			}
		}
	}
}

func firstEndpoint(raw string) string {
	for _, part := range strings.Split(raw, ",") {
		if ep := strings.TrimSpace(part); ep != "" {
			return ep
		}
	}
	return ""
}

func applyBenchmarkEnvDefaults() {
	set := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if !set["scheduler-addr"] {
		if ep := firstEndpoint(os.Getenv("FW_ENDPOINTS_SCHEDULER")); ep != "" {
			*schedulerAddr = ep
		} else if ep := strings.TrimSpace(os.Getenv("SCHEDULER_ADDR")); ep != "" {
			*schedulerAddr = ep
		}
	}
	if !set["streams"] {
		if v := strings.TrimSpace(os.Getenv("STREAMS")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*numStreams = n
			}
		}
	}
	if !set["fps"] {
		if v := strings.TrimSpace(os.Getenv("FPS")); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				*fps = f
			}
		}
	}
	if !set["duration"] {
		if v := strings.TrimSpace(os.Getenv("DURATION")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*duration = n
			}
		}
	}
	if !set["warmup"] {
		if v := strings.TrimSpace(os.Getenv("WARMUP")); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				*warmup = n
			}
		}
	}
	if !set["jpeg-dir"] {
		if v := strings.TrimSpace(os.Getenv("JPEG_DIR")); v != "" {
			*jpegDir = v
		}
	}
	if !set["run-id"] {
		if v := strings.TrimSpace(os.Getenv("RUN_ID")); v != "" {
			*runIDFlag = v
		}
	}
	if !set["edge-ingest-url"] {
		if v := strings.TrimSpace(os.Getenv("EDGE_INGEST_URL")); v != "" {
			*edgeIngestURL = v
		} else if mainAddr := strings.TrimSpace(os.Getenv("FW_MAIN_ADDR")); mainAddr != "" {
			*edgeIngestURL = fmt.Sprintf("http://%s:8888", mainAddr)
		}
	}
	if runID := strings.TrimSpace(*runIDFlag); runID != "" {
		outDir := filepath.Join("results", runID)
		if !set["out"] && *perFrameCSV == "" {
			*perFrameCSV = filepath.Join(outDir, "frames.csv")
		}
		if !set["summary"] && *summaryPath == "" {
			*summaryPath = filepath.Join(outDir, "summary.json")
		}
		if !set["resource-out"] && *resourceCSV == "" {
			*resourceCSV = filepath.Join(outDir, "resource_telemetry.csv")
		}
	}
}

func dialScheduler(addr string, timeout time.Duration) (*grpc.ClientConn, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := grpc.DialContext(ctx, addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		cancel()
		if err == nil {
			return conn, nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("failed to connect to scheduler %s after %s: %w", addr, timeout, lastErr)
		}
		log.Printf("waiting for scheduler at %s: %v", addr, err)
		time.Sleep(1 * time.Second)
	}
}

func main() {
	flag.Parse()
	applyBenchmarkEnvDefaults()

	// Load configuration (optional when scheduler address and stream count are provided via flags/env).
	var conf Config
	if data, err := os.ReadFile(*configPath); err == nil {
		if err := json.Unmarshal(data, &conf); err != nil {
			log.Fatalf("Failed to parse config JSON: %v", err)
		}
	} else if *schedulerAddr == "" || *numStreams <= 0 {
		log.Fatalf("Failed to read config file: %v", err)
	}

	if *schedulerAddr != "" {
		conf.SchedulerAddr = *schedulerAddr
	}
	if conf.SchedulerAddr == "" {
		log.Fatalf("scheduler address is empty (set benchmark_config.json, -scheduler-addr, or FW_ENDPOINTS_SCHEDULER)")
	}

	// Frames: real JPEGs from -jpeg-dir if given, else one pre-generated synthetic frame.
	// If -jpeg-dir contains sub-folders (one per video), stream k plays sub-folder k (mod count),
	// like independent cameras; otherwise every stream cycles through the same *.jpg files.
	loadDir := func(dir string) [][]byte {
		files, _ := filepath.Glob(filepath.Join(dir, "*.jpg"))
		sort.Strings(files)
		var out [][]byte
		for _, f := range files {
			if b, err := os.ReadFile(f); err == nil {
				out = append(out, b)
			}
		}
		return out
	}
	var frameSets [][][]byte
	if *jpegDir != "" {
		entries, _ := os.ReadDir(*jpegDir)
		var subs []string
		for _, e := range entries {
			if e.IsDir() {
				subs = append(subs, filepath.Join(*jpegDir, e.Name()))
			}
		}
		sort.Strings(subs)
		for _, d := range subs {
			if fs := loadDir(d); len(fs) > 0 {
				frameSets = append(frameSets, fs)
				log.Printf("Video %d: %d frames from %s", len(frameSets), len(fs), d)
			}
		}
		if len(frameSets) == 0 {
			if fs := loadDir(*jpegDir); len(fs) > 0 {
				frameSets = append(frameSets, fs)
				log.Printf("Loaded %d real JPEG frames from %s", len(fs), *jpegDir)
			}
		}
	}
	if len(frameSets) == 0 {
		mockJPEG := generateMockJPEG()
		frameSets = [][][]byte{{mockJPEG}}
		log.Printf("Using synthetic mock JPEG payload size: %d bytes", len(mockJPEG))
	}

	// Select N streams (clone config entries if N exceeds config length, or synthesize when config had none).
	streams := conf.Streams
	if *numStreams > 0 {
		streams = make([]StreamConfig, 0, *numStreams)
		for i := 0; i < *numStreams; i++ {
			if len(conf.Streams) > 0 {
				sc := conf.Streams[i%len(conf.Streams)]
				if i >= len(conf.Streams) {
					sc.StreamID = fmt.Sprintf("%s-c%d", sc.StreamID, i)
				}
				streams = append(streams, sc)
			} else {
				streams = append(streams, StreamConfig{
					StreamID:     fmt.Sprintf("stream-%02d", i+1),
					VideoPath:    "mock",
					AssignedNode: "dqn",
				})
			}
		}
	}

	log.Printf("Connecting benchmark to scheduler at %s with %d streams...", conf.SchedulerAddr, len(streams))
	conn, err := dialScheduler(conf.SchedulerAddr, *readyTimeout)
	if err != nil {
		log.Fatalf("%v", err)
	}
	defer conn.Close()

	client := pb.NewSchedulerStreamClient(conn)

	log.Printf("Running %d streams at %.1f fps each for %ds (warmup %ds excluded from stats)", len(streams), *fps, *duration, *warmup)
	runStartMs = time.Now().UnixMilli()

	runCtx, runCancel := context.WithTimeout(context.Background(), time.Duration(*duration)*time.Second)
	defer runCancel()

	var wg sync.WaitGroup
	for i, streamConf := range streams {
		wg.Add(1)
		go runStream(runCtx, client, streamConf, frameSets[i%len(frameSets)], &wg)
	}

	// Statistics reporter
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		var lastSent int64
		var lastRecv int64
		lastTime := time.Now()

		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				now := time.Now()
				elapsed := now.Sub(lastTime).Seconds()
				lastTime = now

				sent := atomic.LoadInt64(&totalSent)
				recv := atomic.LoadInt64(&totalRecv)
				dropped := atomic.LoadInt64(&totalDropped)
				latSum := atomic.LoadInt64(&latencySumMs)
				latCount := atomic.LoadInt64(&latencyCount)
				maxLat := atomic.SwapInt64(&maxLatencyMs, 0) // Reset max latency window

				sendFPS := float64(sent-lastSent) / elapsed
				recvFPS := float64(recv-lastRecv) / elapsed
				lastSent = sent
				lastRecv = recv

				avgLat := 0.0
				if latCount > 0 {
					avgLat = float64(latSum) / float64(latCount)
				}

				fmt.Printf("[BENCHMARK] Elapsed: %.1fs | Sent: %d (%.1f fps) | Recv: %d (%.1f fps) | Dropped: %d | Avg Latency: %.1fms | Max Window Latency: %dms\n",
					elapsed, sent, sendFPS, recv, recvFPS, dropped, avgLat, maxLat)
			}
		}
	}()

	wg.Wait()
	runEndMs := time.Now().UnixMilli()
	// Allow in-flight results (and final 1 Hz resource_monitor samples) to drain briefly
	time.Sleep(2 * time.Second)
	writeResults(len(streams))
	if err := exportResourceTelemetry(*edgeIngestURL, *runIDFlag, runStartMs, runEndMs, *resourceCSV); err != nil {
		log.Printf("WARNING: failed to export resource telemetry: %v", err)
	}
	log.Println("Benchmark run completed successfully.")
}

func exportResourceTelemetry(baseURL, runID string, fromMs, toMs int64, destPath string) error {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	runID = strings.TrimSpace(runID)
	if baseURL == "" || runID == "" {
		return nil
	}
	if toMs < fromMs {
		toMs = fromMs
	}

	payload, err := json.Marshal(struct {
		UserID        string `json:"userId"`
		FromUnixMs    int64  `json:"from_unix_ms"`
		ToUnixMs      int64  `json:"to_unix_ms"`
		ResourcesOnly bool   `json:"resources_only"`
	}{
		UserID:        runID,
		FromUnixMs:    fromMs,
		ToUnixMs:      toMs,
		ResourcesOnly: true,
	})
	if err != nil {
		return err
	}

	client := &http.Client{Timeout: 10 * time.Second}
	saveResp, err := client.Post(baseURL+"/api/benchmarks/edge/save", "application/json", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("POST edge/save: %w", err)
	}
	saveBody, _ := io.ReadAll(saveResp.Body)
	saveResp.Body.Close()
	if saveResp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST edge/save status %d: %s", saveResp.StatusCode, strings.TrimSpace(string(saveBody)))
	}

	resourceName := "resource_telemetry.csv"
	var saveOut struct {
		ResourceFilename string `json:"resource_filename"`
	}
	if err := json.Unmarshal(saveBody, &saveOut); err == nil && saveOut.ResourceFilename != "" {
		resourceName = saveOut.ResourceFilename
	}

	if strings.TrimSpace(destPath) == "" {
		log.Printf("Saved %s on edge_ingest (%s)", resourceName, baseURL)
		return nil
	}

	dlURL := fmt.Sprintf("%s/api/benchmarks/%s/download/%s", baseURL, url.PathEscape(runID), url.PathEscape(resourceName))
	dlResp, err := client.Get(dlURL)
	if err != nil {
		return fmt.Errorf("GET %s: %w", dlURL, err)
	}
	csvBytes, readErr := io.ReadAll(dlResp.Body)
	dlResp.Body.Close()
	if dlResp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s status %d: %s", dlURL, dlResp.StatusCode, strings.TrimSpace(string(csvBytes)))
	}
	if readErr != nil {
		return fmt.Errorf("read %s: %w", dlURL, readErr)
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0755); err != nil {
		return fmt.Errorf("create dir for %s: %w", destPath, err)
	}
	if err := os.WriteFile(destPath, csvBytes, 0644); err != nil {
		return fmt.Errorf("write %s: %w", destPath, err)
	}

	rows := countCSVDataRows(csvBytes)
	if rows == 0 {
		log.Printf("WARNING: saved %s with 0 resource rows (check that edge_ingest is rebuilt and resource_monitor is running)", destPath)
	} else {
		log.Printf("Saved resource telemetry to %s (%d samples)", destPath, rows)
	}
	return nil
}

func countCSVDataRows(data []byte) int {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return 0
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= 1 {
		return 0
	}
	return len(lines) - 1
}

func percentile(sorted []int64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p/100.0*float64(len(sorted)-1) + 0.5)
	return float64(sorted[idx])
}

func writeResults(nStreams int) {
	samplesMu.Lock()
	defer samplesMu.Unlock()

	if *perFrameCSV != "" {
		if err := os.MkdirAll(filepath.Dir(*perFrameCSV), 0755); err != nil {
			log.Printf("could not create dir for %s: %v", *perFrameCSV, err)
		}
		if f, err := os.Create(*perFrameCSV); err == nil {
			var b strings.Builder
			b.WriteString("stream_id,send_ms,recv_ms,e2e_ms,in_window\n")
			for _, x := range samples {
				fmt.Fprintf(&b, "%s,%d,%d,%d,%t\n", x.streamID, x.sendMs, x.recvMs, x.e2e, x.inWindow)
			}
			f.WriteString(b.String())
			f.Close()
		} else {
			log.Printf("could not write %s: %v", *perFrameCSV, err)
		}
	}

	var lat []int64
	for _, x := range samples {
		if x.inWindow {
			lat = append(lat, x.e2e)
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	win := float64(*duration - *warmup)
	if win <= 0 {
		win = float64(*duration)
	}
	sent := atomic.LoadInt64(&sentInWin)
	recv := int64(len(lat))
	lossPct := 0.0
	if sent > 0 {
		lossPct = 100.0 * float64(sent-recv) / float64(sent)
		if lossPct < 0 {
			lossPct = 0
		}
	}
	sum := map[string]interface{}{
		"streams":        nStreams,
		"fps_per_stream": *fps,
		"duration_s":     *duration,
		"warmup_s":       *warmup,
		"sent_in_window": sent,
		"recv_in_window": recv,
		"loss_pct":       lossPct,
		"goodput_fps":    float64(recv) / win,
		"p50_ms":         percentile(lat, 50),
		"p95_ms":         percentile(lat, 95),
		"p99_ms":         percentile(lat, 99),
	}
	if len(lat) > 0 {
		sum["max_ms"] = lat[len(lat)-1]
	}
	js, _ := json.MarshalIndent(sum, "", "  ")
	fmt.Printf("[SUMMARY] %s\n", string(js))
	if *summaryPath != "" {
		if err := os.MkdirAll(filepath.Dir(*summaryPath), 0755); err != nil {
			log.Printf("could not create dir for %s: %v", *summaryPath, err)
		}
		os.WriteFile(*summaryPath, js, 0644)
	}
}
