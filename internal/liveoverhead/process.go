package liveoverhead

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/measure"
)

type osProcessSnapshotReader struct {
	cpu      linuxproc.CPUReader
	self     *linuxproc.SelfMetricsReader
	pageSize uint64
}

func newOSProcessSnapshotReader() *osProcessSnapshotReader {
	pageSize := os.Getpagesize()
	if pageSize < 0 {
		pageSize = 0
	}
	return &osProcessSnapshotReader{
		cpu:      linuxproc.NewCPUReader(),
		self:     linuxproc.NewSelfMetricsReader(),
		pageSize: uint64(pageSize),
	}
}

func (r *osProcessSnapshotReader) Read(
	_ context.Context,
	targetPID int,
) measure.ProcessSnapshot {
	snapshot := measure.ProcessSnapshot{Missing: []string{}}
	if observation, err := r.cpu.ReadCPU(targetPID); err == nil {
		snapshot.ClockTicksPerSecond = cloneUint64Pointer(
			observation.Host.ClockTicksPerSecond,
		)
		snapshot.MysqldCPUTicks = cloneUint64Pointer(
			observation.Target.CPUTicks,
		)
	} else {
		snapshot.Missing = append(
			snapshot.Missing,
			"mysqld_cpu_unavailable",
		)
	}

	self := r.self.Read()
	if snapshot.ClockTicksPerSecond == nil {
		snapshot.ClockTicksPerSecond = cloneUint64Pointer(
			self.ClockTicksPerSecond,
		)
	}
	snapshot.AgentCPUTicks = cloneUint64Pointer(self.CPUTicks)
	snapshot.AgentRSSBytes = cloneUint64Pointer(self.RSSBytes)

	targetRSS, ok := readResidentSetBytes(
		filepath.Join(procRoot(), strconv.Itoa(targetPID), "statm"),
		r.pageSize,
	)
	if ok {
		snapshot.MysqldRSSBytes = &targetRSS
	} else {
		snapshot.Missing = append(
			snapshot.Missing,
			"mysqld_rss_unavailable",
		)
	}

	targetRead, targetWrite, targetIO := readProcessIO(
		filepath.Join(procRoot(), strconv.Itoa(targetPID), "io"),
	)
	selfRead, selfWrite, selfIO := readProcessIO(
		filepath.Join(procRoot(), "self", "io"),
	)
	if targetIO && selfIO {
		readBytes := targetRead + selfRead
		writeBytes := targetWrite + selfWrite
		snapshot.ReadBytes = &readBytes
		snapshot.WriteBytes = &writeBytes
	} else {
		snapshot.Missing = append(
			snapshot.Missing,
			"process_io_unavailable",
		)
	}
	return snapshot
}

func procRoot() string {
	return "/proc"
}

func readResidentSetBytes(path string, pageSize uint64) (uint64, bool) {
	if pageSize == 0 {
		return 0, false
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil || pages > math.MaxUint64/pageSize {
		return 0, false
	}
	return pages * pageSize, true
}

func cloneUint64Pointer(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func readProcessIO(path string) (uint64, uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, false
	}
	return parseProcessIO(data)
}

func parseProcessIO(data []byte) (uint64, uint64, bool) {
	var readBytes, writeBytes uint64
	var foundRead, foundWrite bool
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		switch strings.TrimSuffix(fields[0], ":") {
		case "read_bytes":
			readBytes = value
			foundRead = true
		case "write_bytes":
			writeBytes = value
			foundWrite = true
		}
	}
	return readBytes, writeBytes, foundRead && foundWrite
}
