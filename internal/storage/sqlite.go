package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	pb "github.com/BuzzingTaz/fw-edge-apps/proto"
	"github.com/mattn/go-sqlite3"
)

type SQLiteStorage struct {
	db *sql.DB
}

func NewSQLiteStorage(dbPath string) (*SQLiteStorage, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite database: %w", err)
	}

	// Create table if not exists
	createTableQuery := `
	CREATE TABLE IF NOT EXISTS measurement_events (
		meas_time DATETIME NOT NULL,
		user_id TEXT NOT NULL,
		task_id TEXT NOT NULL,
		event_type TEXT NOT NULL,
		service_name TEXT NOT NULL,
		payload TEXT,
		PRIMARY KEY (task_id, event_type, meas_time)
	);
	`
	if _, err := db.Exec(createTableQuery); err != nil {
		return nil, fmt.Errorf("failed to create table: %w", err)
	}

	createResourceQuery := `
	CREATE TABLE IF NOT EXISTS resource_samples (
		meas_time DATETIME NOT NULL,
		node_id TEXT NOT NULL,
		cpu_percent REAL NOT NULL,
		memory_percent REAL NOT NULL,
		gpu_percent REAL,
		ram_used_mb REAL,
		ram_total_mb REAL,
		temperature_c REAL,
		gpu_temperature_c REAL,
		power_mw REAL,
		cpu_clock_mhz REAL,
		gpu_clock_mhz REAL,
		emc_clock_mhz REAL,
		jetson_stats_ok INTEGER NOT NULL,
		stats_source TEXT,
		PRIMARY KEY (node_id, meas_time)
	);
	`
	if _, err := db.Exec(createResourceQuery); err != nil {
		return nil, fmt.Errorf("failed to create resource_samples table: %w", err)
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_resource_samples_time ON resource_samples(meas_time)`); err != nil {
		return nil, fmt.Errorf("failed to index resource_samples: %w", err)
	}

	return &SQLiteStorage{db: db}, nil
}

func (s *SQLiteStorage) InsertResourceSample(ctx context.Context, sample ResourceSample) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO resource_samples (
			meas_time, node_id, cpu_percent, memory_percent,
			gpu_percent, ram_used_mb, ram_total_mb, temperature_c, gpu_temperature_c,
			power_mw, cpu_clock_mhz, gpu_clock_mhz, emc_clock_mhz,
			jetson_stats_ok, stats_source
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, sample.MeasTime.UTC(), sample.NodeID, sample.CPUPercent, sample.MemoryPercent,
		floatOrNil(sample.GPUPercent), floatOrNil(sample.RAMUsedMB), floatOrNil(sample.RAMTotalMB),
		floatOrNil(sample.TemperatureC), floatOrNil(sample.GPUTemperatureC), floatOrNil(sample.PowerMW),
		floatOrNil(sample.CPUClockMHz), floatOrNil(sample.GPUClockMHz), floatOrNil(sample.EMCClockMHz),
		boolToInt(sample.JetsonStatsOK), sample.StatsSource)
	if err != nil {
		return fmt.Errorf("failed to insert resource sample: %w", err)
	}
	return nil
}

func floatOrNil(v *float32) any {
	if v == nil {
		return nil
	}
	return *v
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (s *SQLiteStorage) InsertMeasureEvents(ctx context.Context, events []*pb.MeasureEvent) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	stmt, err := tx.PrepareContext(ctx, `
		INSERT OR IGNORE INTO measurement_events (meas_time, user_id, task_id, event_type, service_name, payload)
		VALUES (?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	for _, e := range events {
		var payloadStr string
		if len(e.Payload) > 0 {
			encoded, err := json.Marshal(e.Payload)
			if err != nil {
				tx.Rollback()
				return fmt.Errorf("failed to encode payload: %w", err)
			}
			payloadStr = string(encoded)
		}

		_, err := stmt.ExecContext(ctx, e.MeasTime.AsTime().UTC(), e.UserId, e.TaskId, e.EventType, e.ServiceName, payloadStr)
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("failed to insert event: %w", err)
		}
	}

	return tx.Commit()
}

func (s *SQLiteStorage) DumpEventsCSV(ctx context.Context, userID string, w func([]string) error) error {
	query := `
		SELECT meas_time, task_id, event_type, service_name, payload
		FROM measurement_events
		WHERE task_id IN (
			SELECT task_id FROM measurement_events WHERE user_id = ?
		)
		ORDER BY task_id, meas_time
	`
	rows, err := s.db.QueryContext(ctx, query, userID)
	if err != nil {
		return fmt.Errorf("failed to query events: %w", err)
	}
	defer rows.Close()

	// Write CSV Header
	if err := w([]string{"meas_time", "task_id", "event_type", "service_name", "payload"}); err != nil {
		return err
	}

	for rows.Next() {
		var measTime time.Time
		var taskID, eventType, serviceName, payload string

		if err := rows.Scan(&measTime, &taskID, &eventType, &serviceName, &payload); err != nil {
			return fmt.Errorf("failed to scan row: %w", err)
		}

		record := []string{
			measTime.Format(time.RFC3339Nano),
			taskID,
			eventType,
			serviceName,
			payload,
		}
		if err := w(record); err != nil {
			return err
		}
	}

	return rows.Err()
}

var resourceCSVHeader = []string{
	"meas_time", "node_id", "cpu_percent", "memory_percent", "gpu_percent",
	"ram_used_mb", "ram_total_mb", "temperature_c", "gpu_temperature_c", "power_mw",
	"cpu_clock_mhz", "gpu_clock_mhz", "emc_clock_mhz", "jetson_stats_ok", "stats_source",
}

func (s *SQLiteStorage) DumpResourceCSVForRun(ctx context.Context, userID string, w func([]string) error) error {
	// MIN/MAX drop the column's datetime type, so the driver returns text.
	var fromRaw, toRaw sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT MIN(meas_time), MAX(meas_time)
		FROM measurement_events
		WHERE task_id IN (
			SELECT task_id FROM measurement_events WHERE user_id = ?
		)
	`, userID).Scan(&fromRaw, &toRaw)
	if err != nil {
		return fmt.Errorf("failed to query run time span: %w", err)
	}
	if !fromRaw.Valid || !toRaw.Valid || fromRaw.String == "" || toRaw.String == "" {
		return w(resourceCSVHeader)
	}
	from, err := parseSQLiteTime(fromRaw.String)
	if err != nil {
		return fmt.Errorf("failed to parse run start %q: %w", fromRaw.String, err)
	}
	to, err := parseSQLiteTime(toRaw.String)
	if err != nil {
		return fmt.Errorf("failed to parse run end %q: %w", toRaw.String, err)
	}

	return s.DumpResourceCSVForRange(ctx, from.Add(-2*time.Second), to.Add(2*time.Second), w)
}

func (s *SQLiteStorage) DumpResourceCSVForRange(ctx context.Context, from, to time.Time, w func([]string) error) error {
	fromUTC := from.UTC()
	toUTC := to.UTC()
	if toUTC.Before(fromUTC) {
		return fmt.Errorf("invalid resource time range: end %s before start %s", toUTC.Format(time.RFC3339Nano), fromUTC.Format(time.RFC3339Nano))
	}
	if err := w(resourceCSVHeader); err != nil {
		return err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT meas_time, node_id, cpu_percent, memory_percent, gpu_percent,
			ram_used_mb, ram_total_mb, temperature_c, gpu_temperature_c, power_mw,
			cpu_clock_mhz, gpu_clock_mhz, emc_clock_mhz, jetson_stats_ok, stats_source
		FROM resource_samples
		WHERE meas_time >= ? AND meas_time <= ?
		ORDER BY meas_time, node_id
	`, fromUTC, toUTC)
	if err != nil {
		return fmt.Errorf("failed to query resource samples: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var measTime time.Time
		var nodeID, source string
		var cpu, memory float64
		var gpu, ramUsed, ramTotal, temp, gpuTemp, power, cpuMHz, gpuMHz, emcMHz sql.NullFloat64
		var jetsonOK int
		if err := rows.Scan(&measTime, &nodeID, &cpu, &memory, &gpu, &ramUsed, &ramTotal, &temp, &gpuTemp, &power, &cpuMHz, &gpuMHz, &emcMHz, &jetsonOK, &source); err != nil {
			return fmt.Errorf("failed to scan resource sample: %w", err)
		}
		record := []string{
			measTime.Format(time.RFC3339Nano),
			nodeID,
			formatFloat(cpu),
			formatFloat(memory),
			formatNullFloat(gpu),
			formatNullFloat(ramUsed),
			formatNullFloat(ramTotal),
			formatNullFloat(temp),
			formatNullFloat(gpuTemp),
			formatNullFloat(power),
			formatNullFloat(cpuMHz),
			formatNullFloat(gpuMHz),
			formatNullFloat(emcMHz),
			strconvBool(jetsonOK == 1),
			source,
		}
		if err := w(record); err != nil {
			return err
		}
	}
	return rows.Err()
}

func parseSQLiteTime(value string) (time.Time, error) {
	value = strings.TrimSuffix(value, "Z")
	var last error
	for _, format := range sqlite3.SQLiteTimestampFormats {
		parsed, err := time.ParseInLocation(format, value, time.UTC)
		if err == nil {
			return parsed, nil
		}
		last = err
	}
	if last == nil {
		last = fmt.Errorf("no timestamp formats configured")
	}
	return time.Time{}, last
}

func formatFloat(v float64) string {
	return strconvFormat(v)
}

func formatNullFloat(v sql.NullFloat64) string {
	if !v.Valid {
		return ""
	}
	return strconvFormat(v.Float64)
}

func strconvFormat(v float64) string {
	return fmt.Sprintf("%.3f", v)
}

func strconvBool(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

func (s *SQLiteStorage) ClearEvents(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "DELETE FROM measurement_events"); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM resource_samples")
	return err
}

func (s *SQLiteStorage) Close() error {
	return s.db.Close()
}
