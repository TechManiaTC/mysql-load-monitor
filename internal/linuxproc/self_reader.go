package linuxproc

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

type SelfMetricsReader struct {
	fs        CPUProcFS
	pageSize  uint64
	supported bool
}

func NewSelfMetricsReader() *SelfMetricsReader {
	if runtime.GOOS != "linux" {
		return &SelfMetricsReader{}
	}
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		return &SelfMetricsReader{}
	}
	return &SelfMetricsReader{
		fs:        OSProcFS{},
		pageSize:  uint64(pageSize),
		supported: true,
	}
}

func NewSelfMetricsReaderWithFS(proc CPUProcFS, pageSize uint64) *SelfMetricsReader {
	return &SelfMetricsReader{
		fs:        proc,
		pageSize:  pageSize,
		supported: proc != nil && pageSize > 0,
	}
}

func (r *SelfMetricsReader) Read() model.BudgetAgentOverhead {
	result := model.BudgetAgentOverhead{Missing: []string{}}
	if r == nil || !r.supported {
		result.Missing = []string{
			model.BudgetAgentCPUUnavailable,
			model.BudgetAgentClockTicksUnavailable,
			model.BudgetAgentMemoryUnavailable,
			model.BudgetAgentRSSUnavailable,
		}
		return result
	}

	statData, err := r.fs.ReadFile("/proc/self/stat")
	if err != nil {
		result.Missing = append(result.Missing, model.BudgetAgentCPUUnavailable)
	} else if _, cpuTicks, ok := parseProcessStat(statData); ok {
		result.CPUTicks = &cpuTicks
	} else {
		result.Missing = append(result.Missing, model.BudgetAgentCPUInvalid)
	}

	auxv, err := r.fs.ReadFile("/proc/self/auxv")
	if err != nil {
		result.Missing = append(result.Missing, model.BudgetAgentClockTicksUnavailable)
	} else if clockTicks, ok := parseCLKTCK(auxv); ok {
		result.ClockTicksPerSecond = &clockTicks
	} else {
		result.Missing = append(result.Missing, model.BudgetAgentClockTicksInvalid)
	}

	statm, err := r.fs.ReadFile("/proc/self/statm")
	if err != nil {
		result.Missing = append(
			result.Missing,
			model.BudgetAgentMemoryUnavailable,
			model.BudgetAgentRSSUnavailable,
		)
		return result
	}
	fields := strings.Fields(string(statm))
	if len(fields) < 2 {
		result.Missing = append(
			result.Missing,
			model.BudgetAgentMemoryInvalid,
			model.BudgetAgentRSSInvalid,
		)
		return result
	}
	virtualPages, virtualOK := parsePages(fields[0])
	residentPages, residentOK := parsePages(fields[1])
	if !virtualOK || virtualPages > math.MaxUint64/r.pageSize {
		result.Missing = append(result.Missing, model.BudgetAgentMemoryInvalid)
	} else {
		memoryBytes := virtualPages * r.pageSize
		result.MemoryBytes = &memoryBytes
	}
	if !residentOK || residentPages > math.MaxUint64/r.pageSize {
		result.Missing = append(result.Missing, model.BudgetAgentRSSInvalid)
	} else {
		rssBytes := residentPages * r.pageSize
		result.RSSBytes = &rssBytes
	}
	return result
}

func parsePages(value string) (uint64, bool) {
	pages, err := strconv.ParseUint(value, 10, 64)
	return pages, err == nil
}
