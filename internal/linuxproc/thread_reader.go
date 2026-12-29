package linuxproc

import (
	"io/fs"
	"os"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

type ThreadProcFS interface {
	ReadFile(name string) ([]byte, error)
	ReadDir(name string) ([]fs.DirEntry, error)
}

type ThreadReader struct {
	fs        ThreadProcFS
	supported bool
}

func NewThreadReader() ThreadReader {
	if runtime.GOOS != "linux" {
		return ThreadReader{}
	}
	return ThreadReader{fs: osThreadProcFS{}, supported: true}
}

func NewThreadReaderWithFS(proc ThreadProcFS) ThreadReader {
	return ThreadReader{fs: proc, supported: proc != nil}
}

type osThreadProcFS struct{}

func (osThreadProcFS) ReadFile(name string) ([]byte, error) {
	return os.ReadFile(name)
}

func (osThreadProcFS) ReadDir(name string) ([]fs.DirEntry, error) {
	return os.ReadDir(name)
}

func (r ThreadReader) ReadThreads(pid int) (model.ThreadSnapshot, error) {
	if !r.supported {
		return model.ThreadSnapshot{}, ErrUnsupportedPlatform
	}
	if pid <= 0 {
		return model.ThreadSnapshot{}, ErrInvalidPID
	}

	snapshot := model.ThreadSnapshot{
		PID:     pid,
		Threads: []model.ThreadCPUSnapshot{},
		Quality: model.AttributionQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
	}

	auxv, err := r.fs.ReadFile("/proc/self/auxv")
	if err != nil {
		snapshot.Quality.Missing = appendUnique(
			snapshot.Quality.Missing,
			readFailureReason(
				err,
				model.ReasonClockTicksUnavailable,
				model.ReasonClockTicksPermissionDenied,
			),
		)
	} else if clockTicks, ok := parseCLKTCK(auxv); ok {
		snapshot.ClockTicksPerSecond = &clockTicks
	} else {
		snapshot.Quality.Missing = appendUnique(
			snapshot.Quality.Missing,
			model.ReasonClockTicksInvalid,
		)
	}

	processStat, err := r.fs.ReadFile(path.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		snapshot.Quality.Missing = appendUnique(
			snapshot.Quality.Missing,
			readFailureReason(
				err,
				model.ReasonTargetProcessUnavailable,
				model.ReasonTargetProcessPermissionDenied,
			),
		)
	} else if startTicks, cpuTicks, ok := parseProcessStat(processStat); ok {
		snapshot.ProcessStartTimeTicks = &startTicks
		snapshot.ProcessCPUTicks = &cpuTicks
	} else {
		snapshot.Quality.Missing = appendUnique(
			snapshot.Quality.Missing,
			model.ReasonTargetProcessInvalid,
		)
	}

	taskDir := path.Join("/proc", strconv.Itoa(pid), "task")
	entries, err := r.fs.ReadDir(taskDir)
	if err != nil {
		snapshot.Quality.Missing = appendUnique(
			snapshot.Quality.Missing,
			readFailureReason(
				err,
				model.ReasonThreadDirectoryUnavailable,
				model.ReasonThreadDirectoryPermissionDenied,
			),
		)
		markAttributionPartial(&snapshot.Quality)
		return snapshot, nil
	}

	tids := make([]int, 0, len(entries))
	for _, entry := range entries {
		tid, err := strconv.Atoi(entry.Name())
		if err == nil && tid > 0 {
			tids = append(tids, tid)
		}
	}
	sort.Ints(tids)

	for _, tid := range tids {
		thread := model.ThreadCPUSnapshot{
			TID:           tid,
			CounterSource: model.ThreadCounterUnavailable,
			Missing:       []string{},
		}
		threadBase := path.Join(taskDir, strconv.Itoa(tid))
		statData, statErr := r.fs.ReadFile(path.Join(threadBase, "stat"))
		var statCPUTicks uint64
		statAvailable := false
		if statErr != nil {
			thread.Missing = appendUnique(
				thread.Missing,
				readFailureReason(
					statErr,
					model.ReasonThreadStatUnavailable,
					model.ReasonThreadStatPermissionDenied,
				),
			)
		} else if startTicks, cpuTicks, ok := parseProcessStat(statData); ok {
			thread.StartTimeTicks = &startTicks
			statCPUTicks = cpuTicks
			statAvailable = true
		} else {
			thread.Missing = appendUnique(thread.Missing, model.ReasonThreadStatInvalid)
		}

		schedstat, schedstatErr := r.fs.ReadFile(path.Join(threadBase, "schedstat"))
		if schedstatErr != nil {
			thread.Missing = appendUnique(
				thread.Missing,
				readFailureReason(
					schedstatErr,
					model.ReasonSchedstatUnavailable,
					model.ReasonSchedstatPermissionDenied,
				),
			)
		} else if runNS, waitNS, ok := parseThreadSchedstat(schedstat); ok {
			thread.CPUTimeNS = &runNS
			thread.RunQueueWaitNS = &waitNS
			thread.CounterSource = model.ThreadCounterSchedstat
		} else {
			thread.Missing = appendUnique(thread.Missing, model.ReasonSchedstatInvalid)
		}

		if thread.CPUTimeNS == nil && statAvailable && snapshot.ClockTicksPerSecond != nil {
			if cpuNS, ok := ticksToNanos(statCPUTicks, *snapshot.ClockTicksPerSecond); ok {
				quantizationNS := uint64(1_000_000_000) / *snapshot.ClockTicksPerSecond
				thread.CPUTimeNS = &cpuNS
				thread.QuantizationNS = &quantizationNS
				thread.CounterSource = model.ThreadCounterStat
				snapshot.Quality.Flags = appendUnique(
					snapshot.Quality.Flags,
					model.AttributionFlagThreadStatFallback,
				)
			}
		}

		if len(thread.Missing) > 0 {
			snapshot.Quality.Missing = appendUniqueReasons(snapshot.Quality.Missing, thread.Missing...)
		}
		snapshot.Threads = append(snapshot.Threads, thread)
	}

	if len(snapshot.Quality.Missing) > 0 {
		markAttributionPartial(&snapshot.Quality)
	}
	sort.Strings(snapshot.Quality.Missing)
	return snapshot, nil
}

func parseThreadSchedstat(data []byte) (uint64, uint64, bool) {
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, 0, false
	}
	runNS, err := strconv.ParseUint(fields[0], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	waitNS, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return runNS, waitNS, true
}

func ticksToNanos(ticks, clockTicks uint64) (uint64, bool) {
	if clockTicks == 0 {
		return 0, false
	}
	seconds := ticks / clockTicks
	remainder := ticks % clockTicks
	if seconds > ^uint64(0)/1_000_000_000 {
		return 0, false
	}
	return seconds*1_000_000_000 + (remainder*1_000_000_000)/clockTicks, true
}

func markAttributionPartial(quality *model.AttributionQuality) {
	quality.Status = model.QualityPartial
}

func appendUniqueReasons(values []string, reasons ...string) []string {
	for _, reason := range reasons {
		values = appendUnique(values, reason)
	}
	return values
}
