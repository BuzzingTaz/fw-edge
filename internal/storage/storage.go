package storage

import (
	"context"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
)

// ResourceSample is one board reading. Nil floats were not reported.
type ResourceSample struct {
	MeasTime        time.Time
	NodeID          string
	CPUPercent      float32
	MemoryPercent   float32
	GPUPercent      *float32
	RAMUsedMB       *float32
	RAMTotalMB      *float32
	TemperatureC    *float32
	GPUTemperatureC *float32
	PowerMW         *float32
	CPUClockMHz     *float32
	GPUClockMHz     *float32
	EMCClockMHz     *float32
	JetsonStatsOK   bool
	StatsSource     string
}

// TelemetryStorage defines the interface for storing benchmarking telemetry locally on the edge.
type TelemetryStorage interface {
	InsertMeasureEvents(ctx context.Context, events []*pb.MeasureEvent) error
	InsertResourceSample(ctx context.Context, sample ResourceSample) error
	DumpEventsCSV(ctx context.Context, userID string, w func([]string) error) error
	DumpResourceCSVForRun(ctx context.Context, userID string, w func([]string) error) error
	DumpResourceCSVForRange(ctx context.Context, from, to time.Time, w func([]string) error) error
	ClearEvents(ctx context.Context) error
	Close() error
}
