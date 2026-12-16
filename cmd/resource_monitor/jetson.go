package main

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// jetsonSample is one reading of the board. Pointers are not used here;
// the Has* flags distinguish a real zero from a field the source did not report.
type jetsonSample struct {
	RAMUsedMB   float64
	RAMTotalMB  float64
	HasRAM      bool
	GPUPercent  float64
	HasGPU      bool
	GPUClockMHz float64
	HasGPUClock bool
	CPUClockMHz float64
	HasCPUClock bool
	EMCClockMHz float64
	HasEMC      bool
	TempC       float64
	HasTemp     bool
	GPUTempC    float64
	HasGPUTemp  bool
	PowerMW     float64
	HasPower    bool
	Jetson      bool
}

type boardReader struct {
	mu     sync.RWMutex
	sample jetsonSample
	source string
	at     time.Time
}

func (b *boardReader) store(sample jetsonSample, source string) {
	b.mu.Lock()
	b.sample = sample
	b.source = source
	b.at = time.Now()
	b.mu.Unlock()
}

func (b *boardReader) latest() (jetsonSample, string, time.Time) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.sample, b.source, b.at
}

func useHostProcSys() {
	if os.Getenv("HOST_PROC") == "" {
		if st, err := os.Stat("/host/proc"); err == nil && st.IsDir() {
			os.Setenv("HOST_PROC", "/host/proc")
		}
	}
	if os.Getenv("HOST_SYS") == "" {
		if st, err := os.Stat("/host/sys"); err == nil && st.IsDir() {
			os.Setenv("HOST_SYS", "/host/sys")
		}
	}
}

func sysRoot() string {
	if s := os.Getenv("HOST_SYS"); s != "" {
		return s
	}
	return "/sys"
}

func procRoot() string {
	if s := os.Getenv("HOST_PROC"); s != "" {
		return s
	}
	return "/proc"
}

// tegrastatsCmd returns a command that prints tegrastats, or nil when the
// binary is not reachable. Inside the monitor container the host binary is
// started through nsenter so it keeps the host dynamic linker.
func tegrastatsCmd(ctx context.Context, interval time.Duration) *exec.Cmd {
	ms := interval.Milliseconds()
	if ms < 100 {
		ms = 100
	}
	intervalArg := strconv.FormatInt(ms, 10)
	if _, err := exec.LookPath("tegrastats"); err == nil {
		return exec.CommandContext(ctx, "tegrastats", "--interval", intervalArg)
	}
	if _, err := os.Stat("/proc/1/root/usr/bin/tegrastats"); err != nil {
		return nil
	}
	if _, err := exec.LookPath("nsenter"); err != nil {
		return nil
	}
	return exec.CommandContext(ctx, "nsenter", "-t", "1", "-m", "--", "tegrastats", "--interval", intervalArg)
}

func (b *boardReader) runTegrastats(ctx context.Context, interval time.Duration) {
	for {
		if ctx.Err() != nil {
			return
		}
		cmd := tegrastatsCmd(ctx, interval)
		if cmd == nil {
			slog.Warn("tegrastats is not available; Jetson stats will be read from sysfs")
			return
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			slog.Warn("tegrastats stdout pipe failed", "err", err)
			if !sleep(ctx, 10*time.Second) {
				return
			}
			continue
		}
		cmd.Stderr = io.Discard
		if err := cmd.Start(); err != nil {
			slog.Warn("tegrastats failed to start", "err", err)
			if !sleep(ctx, 10*time.Second) {
				return
			}
			continue
		}
		slog.Info("Reading tegrastats", "path", cmd.Path)
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			sample, ok := parseTegrastats(sc.Text())
			if !ok {
				continue
			}
			b.store(sample, "tegrastats")
		}
		if err := sc.Err(); err != nil && ctx.Err() == nil {
			slog.Warn("tegrastats read failed", "err", err)
		}
		_ = cmd.Wait()
		if ctx.Err() != nil {
			return
		}
		slog.Warn("tegrastats exited; restarting")
		if !sleep(ctx, 2*time.Second) {
			return
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

var (
	ramRe       = regexp.MustCompile(`RAM\s+(\d+)/(\d+)MB`)
	cpuRe       = regexp.MustCompile(`CPU\s+\[([^\]]+)\]`)
	coreRe      = regexp.MustCompile(`(\d+)%@(\d+)`)
	emcRe       = regexp.MustCompile(`EMC_FREQ\s+(\d+)%(?:@(\d+))?`)
	gr3dRe      = regexp.MustCompile(`GR3D_FREQ\s+(\d+)%(?:@(\d+)|@\[(\d+)\])?`)
	tempRe      = regexp.MustCompile(`(?i)(?:^|\s)(tj|thermal|gpu|cpu)@([0-9]+(?:\.[0-9]+)?)C`)
	powerRe     = regexp.MustCompile(`(?:^|\s)(VDD_IN|POM_5V_IN)\s+(\d+)mW/(\d+)mW`)
	powerBareRe = regexp.MustCompile(`(?:^|\s)(VDD_IN|POM_5V_IN)\s+(\d+)/(\d+)(?:\s|$)`)
)

func parseTegrastats(line string) (jetsonSample, bool) {
	var s jetsonSample
	if m := ramRe.FindStringSubmatch(line); m != nil {
		used, usedOK := strconv.ParseFloat(m[1], 64)
		total, totalOK := strconv.ParseFloat(m[2], 64)
		if usedOK == nil && totalOK == nil && total > 0 {
			s.RAMUsedMB = used
			s.RAMTotalMB = total
			s.HasRAM = true
		}
	}
	if m := cpuRe.FindStringSubmatch(line); m != nil {
		var sum float64
		var n float64
		for _, core := range coreRe.FindAllStringSubmatch(m[1], -1) {
			mhz, err := strconv.ParseFloat(core[2], 64)
			if err != nil {
				continue
			}
			sum += mhz
			n++
		}
		if n > 0 {
			s.CPUClockMHz = sum / n
			s.HasCPUClock = true
		}
	}
	if m := emcRe.FindStringSubmatch(line); m != nil && m[2] != "" {
		if mhz, err := strconv.ParseFloat(m[2], 64); err == nil {
			s.EMCClockMHz = mhz
			s.HasEMC = true
		}
	}
	if m := gr3dRe.FindStringSubmatch(line); m != nil {
		if pct, err := strconv.ParseFloat(m[1], 64); err == nil {
			s.GPUPercent = pct
			s.HasGPU = true
		}
		clock := m[2]
		if clock == "" {
			clock = m[3]
		}
		if clock != "" {
			if mhz, err := strconv.ParseFloat(clock, 64); err == nil {
				s.GPUClockMHz = mhz
				s.HasGPUClock = true
			}
		}
	}

	var tj, thermal, gpu, cpu float64
	var hasTJ, hasThermal, hasGPUTemp, hasCPUTemp bool
	for _, m := range tempRe.FindAllStringSubmatch(line, -1) {
		val, err := strconv.ParseFloat(m[2], 64)
		if err != nil {
			continue
		}
		switch strings.ToLower(m[1]) {
		case "tj":
			tj, hasTJ = val, true
		case "thermal":
			thermal, hasThermal = val, true
		case "gpu":
			gpu, hasGPUTemp = val, true
		case "cpu":
			cpu, hasCPUTemp = val, true
		}
	}
	switch {
	case hasTJ:
		s.TempC, s.HasTemp = tj, true
	case hasThermal:
		s.TempC, s.HasTemp = thermal, true
	case hasGPUTemp && hasCPUTemp:
		s.TempC, s.HasTemp = gpu, true
		if cpu > gpu {
			s.TempC = cpu
		}
	case hasGPUTemp:
		s.TempC, s.HasTemp = gpu, true
	case hasCPUTemp:
		s.TempC, s.HasTemp = cpu, true
	}
	if hasGPUTemp {
		s.GPUTempC, s.HasGPUTemp = gpu, true
	}

	if m := powerRe.FindStringSubmatch(line); m != nil {
		if mw, err := strconv.ParseFloat(m[2], 64); err == nil {
			s.PowerMW = mw
			s.HasPower = true
		}
	} else if m := powerBareRe.FindStringSubmatch(line); m != nil {
		if mw, err := strconv.ParseFloat(m[2], 64); err == nil {
			s.PowerMW = mw
			s.HasPower = true
		}
	}

	s.Jetson = s.HasRAM || s.HasGPU || s.HasTemp || s.HasPower || s.HasGPUClock || s.HasEMC
	return s, s.Jetson
}

func readSysfs() (jetsonSample, bool) {
	return readSysfsRoots(sysRoot(), procRoot())
}

func readSysfsRoots(sys, proc string) (jetsonSample, bool) {
	var s jetsonSample
	s.HasGPU, s.GPUPercent = readGPULoad(sys)
	s.HasGPUClock, s.GPUClockMHz = readFirstMHz(sys,
		"devices/platform/gpu.0/devfreq/*/cur_freq",
		"devices/gpu.0/devfreq/*/cur_freq",
		"devices/platform/17000000.gpu/devfreq/*/cur_freq",
		"devices/17000000.gpu/devfreq/*/cur_freq",
		"class/devfreq/*gpu*/cur_freq",
	)
	s.HasEMC, s.EMCClockMHz = readFirstMHz(sys,
		"class/devfreq/*emc*/cur_freq",
		"kernel/debug/bpmp/debug/clk/emc/rate",
	)
	s.HasCPUClock, s.CPUClockMHz = readCPUClock(sys)
	s.HasPower, s.PowerMW = readInputPower(sys)
	readThermal(sys, &s)
	s.Jetson = s.HasGPU || s.HasPower || s.HasGPUClock || s.HasEMC || hasTJZone(sys)
	if !s.Jetson {
		return jetsonSample{}, false
	}
	s.HasRAM, s.RAMUsedMB, s.RAMTotalMB = readRAM(proc)
	return s, true
}

func readGPULoad(sys string) (bool, float64) {
	for _, rel := range []string{
		"devices/platform/gpu.0/load",
		"devices/gpu.0/load",
		"devices/platform/17000000.gpu/load",
	} {
		v, ok := readFloatFile(filepath.Join(sys, rel))
		if ok {
			return true, v / 10
		}
	}
	return false, 0
}

func readFirstMHz(sys string, patterns ...string) (bool, float64) {
	for _, pattern := range patterns {
		matches, err := filepath.Glob(filepath.Join(sys, pattern))
		if err != nil {
			continue
		}
		for _, match := range matches {
			hz, ok := readFloatFile(match)
			if ok && hz > 0 {
				return true, hz / 1e6
			}
		}
	}
	return false, 0
}

func readCPUClock(sys string) (bool, float64) {
	matches, err := filepath.Glob(filepath.Join(sys, "devices/system/cpu/cpu[0-9]*/cpufreq/scaling_cur_freq"))
	if err != nil || len(matches) == 0 {
		return false, 0
	}
	var sum, n float64
	for _, match := range matches {
		khz, ok := readFloatFile(match)
		if !ok || khz <= 0 {
			continue
		}
		sum += khz / 1000
		n++
	}
	if n == 0 {
		return false, 0
	}
	return true, sum / n
}

func readInputPower(sys string) (bool, float64) {
	hwmons, err := filepath.Glob(filepath.Join(sys, "class/hwmon/hwmon*"))
	if err != nil {
		return false, 0
	}
	for _, base := range hwmons {
		name, ok := readTrimmed(filepath.Join(base, "name"))
		if !ok || !strings.Contains(strings.ToLower(name), "ina3221") {
			continue
		}
		for ch := 1; ch <= 8; ch++ {
			label, _ := readTrimmed(filepath.Join(base, "in"+strconv.Itoa(ch)+"_label"))
			if label == "" {
				label, _ = readTrimmed(filepath.Join(base, "power"+strconv.Itoa(ch)+"_label"))
			}
			if !isInputRail(label) {
				continue
			}
			if uw, ok := readFloatFile(filepath.Join(base, "power"+strconv.Itoa(ch)+"_input")); ok {
				return true, uw / 1000
			}
			mv, vok := readFloatFile(filepath.Join(base, "in"+strconv.Itoa(ch)+"_input"))
			ma, iok := readFloatFile(filepath.Join(base, "curr"+strconv.Itoa(ch)+"_input"))
			if vok && iok {
				return true, (mv * ma) / 1000
			}
		}
	}
	return false, 0
}

func isInputRail(label string) bool {
	switch strings.ToUpper(strings.TrimSpace(label)) {
	case "VDD_IN", "POM_5V_IN":
		return true
	default:
		return false
	}
}

func readThermal(sys string, s *jetsonSample) {
	zones, err := filepath.Glob(filepath.Join(sys, "class/thermal/thermal_zone*"))
	if err != nil {
		return
	}
	var tj, gpu, cpu float64
	var hasTJ, hasGPU, hasCPU bool
	for _, zone := range zones {
		typ, ok := readTrimmed(filepath.Join(zone, "type"))
		if !ok || !usefulThermal(typ) {
			continue
		}
		milli, ok := readFloatFile(filepath.Join(zone, "temp"))
		if !ok {
			continue
		}
		c := milli / 1000
		lower := strings.ToLower(typ)
		switch {
		case strings.Contains(lower, "tj"):
			tj, hasTJ = c, true
		case strings.Contains(lower, "gpu"):
			gpu, hasGPU = c, true
		case strings.Contains(lower, "cpu"):
			cpu, hasCPU = c, true
		}
	}
	if hasGPU {
		s.GPUTempC, s.HasGPUTemp = gpu, true
	}
	switch {
	case hasTJ:
		s.TempC, s.HasTemp = tj, true
	case hasGPU && hasCPU:
		s.TempC, s.HasTemp = gpu, true
		if cpu > gpu {
			s.TempC = cpu
		}
	case hasGPU:
		s.TempC, s.HasTemp = gpu, true
	case hasCPU:
		s.TempC, s.HasTemp = cpu, true
	}
}

// usefulThermal is the zones whose temperature we record.
// Orin CV zones (cv0-thermal and its siblings) block forever on a read of
// temp while that block is clock-gated. Opening one of them stalled the
// monitor before it could publish a single sample.
func usefulThermal(typ string) bool {
	switch strings.ToLower(strings.TrimSpace(typ)) {
	case "tj", "tj-thermal", "gpu", "gpu-thermal", "cpu", "cpu-thermal", "thermal":
		return true
	default:
		lower := strings.ToLower(typ)
		if strings.Contains(lower, "cv") {
			return false
		}
		return strings.Contains(lower, "tj") || strings.Contains(lower, "gpu") || strings.Contains(lower, "cpu")
	}
}

func hasTJZone(sys string) bool {
	zones, err := filepath.Glob(filepath.Join(sys, "class/thermal/thermal_zone*"))
	if err != nil {
		return false
	}
	for _, zone := range zones {
		typ, ok := readTrimmed(filepath.Join(zone, "type"))
		if ok && strings.Contains(strings.ToLower(typ), "tj") {
			return true
		}
	}
	return false
}

func readRAM(proc string) (bool, float64, float64) {
	data, err := os.ReadFile(filepath.Join(proc, "meminfo"))
	if err != nil {
		return false, 0, 0
	}
	var totalKB, availKB float64
	var hasTotal, hasAvail bool
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			totalKB, hasTotal = val, true
		case "MemAvailable:":
			availKB, hasAvail = val, true
		}
	}
	if !hasTotal || !hasAvail || totalKB <= 0 {
		return false, 0, 0
	}
	const kbPerMB = 1024
	return true, (totalKB - availKB) / kbPerMB, totalKB / kbPerMB
}

func readFloatFile(path string) (float64, bool) {
	text, ok := readTrimmed(path)
	if !ok {
		return 0, false
	}
	val, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, false
	}
	return val, true
}

func readTrimmed(path string) (string, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return "", false
	}
	return text, true
}
