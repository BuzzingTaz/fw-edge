package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
	"github.com/joho/godotenv"
	"github.com/nats-io/nats.go"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/mem"
	"google.golang.org/protobuf/proto"
)

var (
	natsURL  *string
	nodeID   *string
	interval *time.Duration
)

func defaultInterval() time.Duration {
	if raw := os.Getenv("MONITOR_INTERVAL"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return 1 * time.Second
}

func init() {
	godotenv.Load()
	natsURL = flag.String("nats-url", "nats://localhost:4222", "Edge Nats server URL")
	nodeID = flag.String("node-id", os.Getenv("NODE_ID"), "Unique ID of this edge node")
	interval = flag.Duration("interval", defaultInterval(), "Interval to publish metrics")

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
}

func main() {
	flag.Parse()

	if *nodeID == "" {
		hostname, _ := os.Hostname()
		if hostname == "" {
			hostname = "unknown-node"
		}
		*nodeID = hostname
	}

	useHostProcSys()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(*natsURL, nats.Name("Edge Resource Monitor"), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	if err != nil {
		slog.Error("Failed to connect to NATS", "err", err)
		os.Exit(1)
	}
	defer nc.Close()

	board := &boardReader{}
	go board.runTegrastats(ctx, *interval)

	slog.Info("Resource Monitor started", "node_id", *nodeID, "interval", *interval)

	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	// Initial CPU times so the next percent is a delta.
	cpu.Percent(0, false)

	var published int
	for {
		select {
		case <-ticker.C:
			metrics := collectMetrics(board)
			publishMetrics(nc, metrics)
			published++
			if published%60 == 0 {
				slog.Info("Resource sample",
					"node_id", metrics.NodeId,
					"source", metrics.StatsSource,
					"jetson", metrics.JetsonStatsOk,
					"cpu_percent", metrics.CpuPercent,
					"memory_percent", metrics.MemoryPercent,
					"gpu_percent", metrics.GetGpuPercent(),
					"temp_c", metrics.GetTemperatureC(),
					"power_mw", metrics.GetPowerMw(),
					"cpu_mhz", metrics.GetCpuClockMhz(),
					"gpu_mhz", metrics.GetGpuClockMhz(),
				)
			}
		case <-ctx.Done():
			slog.Info("Shutting down Resource Monitor...")
			return
		}
	}
}

func collectMetrics(board *boardReader) *pb.ResourceMetrics {
	metrics := &pb.ResourceMetrics{
		NodeId:       *nodeID,
		SampleUnixMs: time.Now().UnixMilli(),
	}

	if cpuPercents, err := cpu.Percent(0, false); err == nil && len(cpuPercents) > 0 {
		metrics.CpuPercent = float32(cpuPercents[0])
	}
	if v, err := mem.VirtualMemory(); err == nil {
		metrics.MemoryPercent = float32(v.UsedPercent)
	}

	sample, source, at := board.latest()
	fresh := !at.IsZero() && time.Since(at) < 5*time.Second
	if !fresh || !sample.Jetson {
		if sysSample, ok := readSysfs(); ok {
			sample = sysSample
			source = "sysfs"
		}
	}
	applyJetson(metrics, sample, source)
	return metrics
}

func applyJetson(metrics *pb.ResourceMetrics, sample jetsonSample, source string) {
	if !sample.Jetson {
		return
	}
	metrics.JetsonStatsOk = true
	metrics.StatsSource = source
	setF32(&metrics.GpuPercent, sample.HasGPU, sample.GPUPercent)
	setF32(&metrics.RamUsedMb, sample.HasRAM, sample.RAMUsedMB)
	setF32(&metrics.RamTotalMb, sample.HasRAM, sample.RAMTotalMB)
	setF32(&metrics.TemperatureC, sample.HasTemp, sample.TempC)
	setF32(&metrics.GpuTemperatureC, sample.HasGPUTemp, sample.GPUTempC)
	setF32(&metrics.PowerMw, sample.HasPower, sample.PowerMW)
	setF32(&metrics.CpuClockMhz, sample.HasCPUClock, sample.CPUClockMHz)
	setF32(&metrics.GpuClockMhz, sample.HasGPUClock, sample.GPUClockMHz)
	setF32(&metrics.EmcClockMhz, sample.HasEMC, sample.EMCClockMHz)
	if sample.HasRAM && sample.RAMTotalMB > 0 {
		metrics.MemoryPercent = float32(sample.RAMUsedMB / sample.RAMTotalMB * 100)
	}
}

func setF32(dst **float32, ok bool, v float64) {
	if !ok {
		return
	}
	x := float32(v)
	*dst = &x
}

func publishMetrics(nc *nats.Conn, metrics *pb.ResourceMetrics) {
	data, err := proto.Marshal(metrics)
	if err != nil {
		slog.Error("Failed to marshal metrics", "err", err)
		return
	}

	// edge_ingest stores the sample and bridges this payload to c2.engine.metrics.
	topic := fmt.Sprintf("edge.metrics.resource.%s", *nodeID)
	if err := nc.Publish(topic, data); err != nil {
		slog.Error("Failed to publish metrics", "err", err)
	}
}
