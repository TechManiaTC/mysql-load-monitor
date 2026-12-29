package linuxproc

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

const atClkTck = 17

var (
	ErrUnsupportedPlatform = errors.New("linux /proc capture is unsupported on this platform")
	ErrInvalidPID          = errors.New("pid must be positive")
)

type CPUProcFS interface {
	ReadFile(name string) ([]byte, error)
	Readlink(name string) (string, error)
}

type CPUReader struct {
	fs        CPUProcFS
	supported bool
}

func NewCPUReader() CPUReader {
	if runtime.GOOS != "linux" {
		return CPUReader{}
	}
	return CPUReader{fs: OSProcFS{}, supported: true}
}

func NewCPUReaderWithFS(proc CPUProcFS) CPUReader {
	return CPUReader{fs: proc, supported: proc != nil}
}

func (r CPUReader) ReadCPU(pid int) (model.CPUObservation, error) {
	if !r.supported {
		return model.CPUObservation{}, ErrUnsupportedPlatform
	}
	if pid <= 0 {
		return model.CPUObservation{}, ErrInvalidPID
	}

	observation := model.CPUObservation{
		Target:   model.TargetProcessSnapshot{PID: pid},
		Capacity: model.CapacitySnapshot{Missing: []string{}},
		Missing:  []string{},
	}

	bootID, err := r.fs.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		observation.Missing = append(observation.Missing, readFailureReason(
			err,
			model.ReasonBootIDUnavailable,
			model.ReasonBootIDPermissionDenied,
		))
	} else if value := strings.TrimSpace(string(bootID)); record.ValidIdentifier(value) {
		observation.Host.BootID = &value
	} else {
		observation.Missing = append(observation.Missing, model.ReasonBootIDInvalid)
	}

	auxv, err := r.fs.ReadFile("/proc/self/auxv")
	if err != nil {
		observation.Missing = append(observation.Missing, readFailureReason(
			err,
			model.ReasonClockTicksUnavailable,
			model.ReasonClockTicksPermissionDenied,
		))
	} else if clockTicks, ok := parseCLKTCK(auxv); ok {
		observation.Host.ClockTicksPerSecond = &clockTicks
	} else {
		observation.Missing = append(observation.Missing, model.ReasonClockTicksInvalid)
	}

	statData, err := r.fs.ReadFile("/proc/stat")
	if err != nil {
		observation.Missing = append(observation.Missing, readFailureReason(
			err,
			model.ReasonHostStatUnavailable,
			model.ReasonHostStatPermissionDenied,
		))
	} else if busyTicks, logicalCPUs, ok := parseHostStat(statData); ok {
		observation.Host.BusyTicks = &busyTicks
		observation.Host.LogicalCPUs = &logicalCPUs
	} else {
		observation.Missing = append(observation.Missing, model.ReasonHostStatInvalid)
	}

	processStatPath := path.Join("/proc", strconv.Itoa(pid), "stat")
	processStat, err := r.fs.ReadFile(processStatPath)
	if err != nil {
		observation.Missing = append(observation.Missing, readFailureReason(
			err,
			model.ReasonTargetProcessUnavailable,
			model.ReasonTargetProcessPermissionDenied,
		))
	} else if startTicks, cpuTicks, ok := parseProcessStat(processStat); ok {
		observation.Target.StartTimeTicks = &startTicks
		observation.Target.CPUTicks = &cpuTicks
	} else {
		observation.Missing = append(observation.Missing, model.ReasonTargetProcessInvalid)
	}

	statusPath := path.Join("/proc", strconv.Itoa(pid), "status")
	status, err := r.fs.ReadFile(statusPath)
	if err != nil {
		observation.Capacity.Missing = append(observation.Capacity.Missing, readFailureReason(
			err,
			model.ReasonAffinityUnavailable,
			model.ReasonAffinityPermissionDenied,
		))
	} else if affinityCPUs, ok := parseCPUListField(status, "Cpus_allowed_list:"); ok {
		observation.Capacity.AffinityCPUs = &affinityCPUs
	} else {
		observation.Capacity.Missing = append(observation.Capacity.Missing, model.ReasonAffinityInvalid)
	}

	cgroupPath := path.Join("/proc", strconv.Itoa(pid), "cgroup")
	cgroupData, err := r.fs.ReadFile(cgroupPath)
	if err != nil {
		observation.Capacity.Missing = append(observation.Capacity.Missing, readFailureReason(
			err,
			model.ReasonCgroupUnavailable,
			model.ReasonCgroupPermissionDenied,
		))
	} else {
		entries, ok := parseProcCgroup(cgroupData)
		if !ok {
			observation.Capacity.Missing = append(observation.Capacity.Missing, model.ReasonCgroupUnavailable)
		} else {
			r.readCgroupCapacity(&observation, pid, entries)
		}
	}

	return observation, nil
}

func readFailureReason(err error, unavailable, permissionDenied string) string {
	if errors.Is(err, fs.ErrPermission) {
		return permissionDenied
	}
	return unavailable
}

func parseCLKTCK(data []byte) (uint64, bool) {
	wordSize := strconv.IntSize / 8
	if len(data)%(wordSize*2) != 0 {
		if len(data)%16 == 0 {
			wordSize = 8
		} else if len(data)%8 == 0 {
			wordSize = 4
		} else {
			return 0, false
		}
	}
	for offset := 0; offset+wordSize*2 <= len(data); offset += wordSize * 2 {
		var key, value uint64
		if wordSize == 8 {
			key = binary.NativeEndian.Uint64(data[offset : offset+8])
			value = binary.NativeEndian.Uint64(data[offset+8 : offset+16])
		} else {
			key = uint64(binary.NativeEndian.Uint32(data[offset : offset+4]))
			value = uint64(binary.NativeEndian.Uint32(data[offset+4 : offset+8]))
		}
		if key == 0 {
			break
		}
		if key == atClkTck {
			return value, value > 0
		}
	}
	return 0, false
}

func parseHostStat(data []byte) (uint64, int, bool) {
	lines := strings.Split(string(data), "\n")
	if len(lines) == 0 {
		return 0, 0, false
	}
	fields := strings.Fields(lines[0])
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, false
	}
	values := make([]uint64, 0, len(fields)-1)
	for _, field := range fields[1:] {
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		values = append(values, value)
	}
	busy := values[0] + values[1] + values[2]
	if len(values) > 5 {
		busy += values[5]
	}
	if len(values) > 6 {
		busy += values[6]
	}
	if len(values) > 7 {
		busy += values[7]
	}

	logicalCPUs := 0
	for _, line := range lines[1:] {
		name := strings.Fields(line)
		if len(name) == 0 || !strings.HasPrefix(name[0], "cpu") || len(name[0]) == 3 {
			continue
		}
		if _, err := strconv.Atoi(name[0][3:]); err == nil {
			logicalCPUs++
		}
	}
	if logicalCPUs == 0 {
		return 0, 0, false
	}
	return busy, logicalCPUs, true
}

func parseProcessStat(data []byte) (uint64, uint64, bool) {
	line := strings.TrimSpace(string(data))
	closeParen := strings.LastIndex(line, ")")
	if closeParen < 0 || closeParen+1 >= len(line) {
		return 0, 0, false
	}
	fields := strings.Fields(line[closeParen+1:])
	if len(fields) < 20 {
		return 0, 0, false
	}
	utime, err := strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	stime, err := strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	startTicks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return startTicks, utime + stime, true
}

func parseCPUListField(data []byte, fieldName string) (uint64, bool) {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, fieldName) {
			continue
		}
		value := strings.TrimSpace(strings.TrimPrefix(line, fieldName))
		return parseCPUList(value)
	}
	return 0, false
}

func parseCPUList(value string) (uint64, bool) {
	if value == "" {
		return 0, false
	}
	var total uint64
	for _, part := range strings.Split(value, ",") {
		bounds := strings.Split(part, "-")
		if len(bounds) > 2 {
			return 0, false
		}
		first, err := strconv.ParseUint(bounds[0], 10, 64)
		if err != nil {
			return 0, false
		}
		last := first
		if len(bounds) == 2 {
			last, err = strconv.ParseUint(bounds[1], 10, 64)
			if err != nil || last < first {
				return 0, false
			}
		}
		total += last - first + 1
	}
	return total, total > 0
}

type procCgroupEntry struct {
	hierarchy   string
	controllers []string
	path        string
}

func parseProcCgroup(data []byte) ([]procCgroupEntry, bool) {
	var entries []procCgroupEntry
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 || parts[0] == "" || !strings.HasPrefix(parts[2], "/") {
			return nil, false
		}
		var controllers []string
		if parts[1] != "" {
			controllers = strings.Split(parts[1], ",")
		}
		entries = append(entries, procCgroupEntry{
			hierarchy:   parts[0],
			controllers: controllers,
			path:        parts[2],
		})
	}
	return entries, len(entries) > 0
}

func (r CPUReader) readCgroupCapacity(observation *model.CPUObservation, pid int, entries []procCgroupEntry) {
	var cpuV1 *procCgroupEntry
	var cpuset *procCgroupEntry
	for _, entry := range entries {
		if entry.hierarchy == "0" && len(entry.controllers) == 0 {
			if r.readCgroupV2Capacity(observation, pid, entry.path) {
				return
			}
		}
		if containsController(entry.controllers, "cpu") && cpuV1 == nil {
			copyEntry := entry
			cpuV1 = &copyEntry
		}
		if containsController(entry.controllers, "cpuset") && cpuset == nil {
			copyEntry := entry
			cpuset = &copyEntry
		}
	}
	if cpuV1 != nil && r.readCgroupV1Capacity(observation, pid, cpuV1.path) {
		if cpuset != nil {
			r.readCgroupV1CPUSet(observation, pid, cpuset.path)
		} else {
			observation.Capacity.Missing = appendUnique(
				observation.Capacity.Missing,
				model.ReasonCPUSetUnavailable,
			)
		}
		return
	}
	observation.Capacity.Missing = appendUnique(
		observation.Capacity.Missing,
		model.ReasonCgroupQuotaUnavailable,
	)
}

func containsController(controllers []string, wanted string) bool {
	for _, controller := range controllers {
		if controller == wanted {
			return true
		}
	}
	return false
}

func (r CPUReader) readCgroupV2Capacity(observation *model.CPUObservation, pid int, rawPath string) bool {
	locations := r.cgroupVisibleLocations(
		pid,
		rawPath,
		"cgroup2",
		"",
		[]cgroupMount{{root: "/", mountPoint: "/sys/fs/cgroup"}},
	)
	if len(locations) == 0 {
		return false
	}
	location := locations[0]
	foundQuota := false
	complete := true
	var minimumQuota *float64
	var missing []string

	for _, layer := range location.layers {
		quotaPath := path.Join(location.root, layer, "cpu.max")
		data, err := r.fs.ReadFile(quotaPath)
		if err != nil {
			complete = false
			missing = appendUnique(
				missing,
				readFailureReason(
					err,
					model.ReasonCgroupQuotaIncomplete,
					model.ReasonCgroupQuotaPermissionDenied,
				),
			)
			continue
		}
		foundQuota = true
		finite, cores, ok := parseCPUv2Max(data)
		if !ok {
			complete = false
			missing = appendUnique(
				missing,
				model.ReasonCgroupQuotaInvalid,
			)
			continue
		}
		if finite && (minimumQuota == nil || cores < *minimumQuota) {
			value := cores
			minimumQuota = &value
		}
	}
	if !foundQuota {
		return false
	}

	observation.Capacity.CgroupVersion = "2"
	observation.Capacity.QuotaCores = minimumQuota
	observation.Capacity.QuotaComplete = complete
	for _, reason := range missing {
		observation.Capacity.Missing = appendUnique(observation.Capacity.Missing, reason)
	}

	r.readCgroupV2Throttling(observation, path.Join(location.target, "cpu.stat"))
	r.readCPUSet(observation, path.Join(location.target, "cpuset.cpus.effective"))
	return true
}

func parseCPUv2Max(data []byte) (bool, float64, bool) {
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return false, 0, false
	}
	period, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil || period == 0 {
		return false, 0, false
	}
	if fields[0] == "max" {
		return false, 0, true
	}
	quota, err := strconv.ParseUint(fields[0], 10, 64)
	if err != nil || quota == 0 {
		return false, 0, false
	}
	return true, float64(quota) / float64(period), true
}

func (r CPUReader) readCgroupV1Capacity(observation *model.CPUObservation, pid int, rawPath string) bool {
	fallback := []cgroupMount{
		{root: "/", mountPoint: "/sys/fs/cgroup/cpu,cpuacct"},
		{root: "/", mountPoint: "/sys/fs/cgroup/cpu"},
		{root: "/", mountPoint: "/sys/fs/cgroup/cpuacct,cpu"},
		{root: "/", mountPoint: "/sys/fs/cgroup/cpuset,cpu,cpuacct"},
	}
	locations := r.cgroupVisibleLocations(pid, rawPath, "cgroup", "cpu", fallback)

	for _, location := range locations {
		foundQuota := false
		complete := true
		var minimumQuota *float64
		var missing []string
		for _, layer := range location.layers {
			quotaData, quotaErr := r.fs.ReadFile(path.Join(location.root, layer, "cpu.cfs_quota_us"))
			periodData, periodErr := r.fs.ReadFile(path.Join(location.root, layer, "cpu.cfs_period_us"))
			if quotaErr != nil {
				complete = false
				missing = appendUnique(
					missing,
					readFailureReason(
						quotaErr,
						model.ReasonCgroupQuotaIncomplete,
						model.ReasonCgroupQuotaPermissionDenied,
					),
				)
				continue
			}
			foundQuota = true
			if periodErr != nil {
				complete = false
				missing = appendUnique(
					missing,
					readFailureReason(
						periodErr,
						model.ReasonCgroupQuotaIncomplete,
						model.ReasonCgroupQuotaPermissionDenied,
					),
				)
				continue
			}
			finite, cores, ok := parseCPUv1Quota(quotaData, periodData)
			if !ok {
				complete = false
				missing = appendUnique(missing, model.ReasonCgroupQuotaInvalid)
				continue
			}
			if finite && (minimumQuota == nil || cores < *minimumQuota) {
				value := cores
				minimumQuota = &value
			}
		}
		if !foundQuota {
			continue
		}

		observation.Capacity.CgroupVersion = "1"
		observation.Capacity.QuotaCores = minimumQuota
		observation.Capacity.QuotaComplete = complete
		for _, reason := range missing {
			observation.Capacity.Missing = appendUnique(observation.Capacity.Missing, reason)
		}
		r.readCgroupV1Throttling(observation, path.Join(location.target, "cpu.stat"))
		return true
	}
	return false
}

func parseCPUv1Quota(quotaData, periodData []byte) (bool, float64, bool) {
	quota, err := strconv.ParseInt(strings.TrimSpace(string(quotaData)), 10, 64)
	if err != nil {
		return false, 0, false
	}
	period, err := strconv.ParseUint(strings.TrimSpace(string(periodData)), 10, 64)
	if err != nil || period == 0 {
		return false, 0, false
	}
	if quota == -1 {
		return false, 0, true
	}
	if quota <= 0 {
		return false, 0, false
	}
	return true, float64(quota) / float64(period), true
}

func (r CPUReader) readCgroupV1Throttling(observation *model.CPUObservation, statPath string) {
	data, err := r.fs.ReadFile(statPath)
	if err != nil {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			readFailureReason(
				err,
				model.ReasonCgroupThrottlingUnavailable,
				model.ReasonCgroupThrottlingPermissionDenied,
			),
		)
		return
	}
	values, ok := parseKeyValueUint(data)
	if !ok {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			model.ReasonCgroupThrottlingInvalid,
		)
		return
	}
	periods, hasPeriods := values["nr_throttled"]
	throttledTimeNS, hasTime := values["throttled_time"]
	if !hasPeriods || !hasTime {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			model.ReasonCgroupThrottlingInvalid,
		)
		return
	}
	observation.Capacity.ThrottledPeriods = &periods
	observation.Capacity.ThrottledTimeNS = &throttledTimeNS
}

func (r CPUReader) readCgroupV1CPUSet(observation *model.CPUObservation, pid int, rawPath string) {
	fallback := []cgroupMount{
		{root: "/", mountPoint: "/sys/fs/cgroup/cpuset,cpu,cpuacct"},
		{root: "/", mountPoint: "/sys/fs/cgroup/cpuset,cpuacct"},
		{root: "/", mountPoint: "/sys/fs/cgroup/cpuset"},
	}
	locations := r.cgroupVisibleLocations(pid, rawPath, "cgroup", "cpuset", fallback)
	var lastReason string
	for _, location := range locations {
		for _, filename := range []string{"cpuset.effective_cpus", "cpuset.cpus"} {
			data, err := r.fs.ReadFile(path.Join(location.target, filename))
			if err != nil {
				lastReason = readFailureReason(
					err,
					model.ReasonCPUSetUnavailable,
					model.ReasonCPUSetPermissionDenied,
				)
				continue
			}
			count, ok := parseCPUList(strings.TrimSpace(string(data)))
			if !ok {
				lastReason = model.ReasonCPUSetInvalid
				continue
			}
			observation.Capacity.CPUSetCPUs = &count
			return
		}
	}
	if lastReason == "" {
		lastReason = model.ReasonCPUSetUnavailable
	}
	observation.Capacity.Missing = appendUnique(observation.Capacity.Missing, lastReason)
}

type cgroupMount struct {
	root       string
	mountPoint string
}

type cgroupLocation struct {
	root   string
	target string
	layers []string
}

func (r CPUReader) targetCgroupMounts(pid int, fsType, controller string) ([]cgroupMount, bool) {
	data, err := r.fs.ReadFile(path.Join("/proc", strconv.Itoa(pid), "mountinfo"))
	if err != nil {
		return nil, false
	}
	var mounts []cgroupMount
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		separator := -1
		for i, field := range fields {
			if field == "-" {
				separator = i
				break
			}
		}
		if separator < 5 || len(fields) < separator+4 || fields[separator+1] != fsType {
			continue
		}
		if controller != "" && !containsController(strings.Split(fields[separator+3], ","), controller) {
			continue
		}
		root, ok := normalizeMountPath(unescapeMountInfo(fields[3]))
		if !ok {
			continue
		}
		mountPoint, ok := normalizeMountPath(unescapeMountInfo(fields[4]))
		if !ok {
			continue
		}
		mounts = append(mounts, cgroupMount{root: root, mountPoint: mountPoint})
	}
	return mounts, true
}

func (r CPUReader) cgroupVisibleLocations(
	pid int,
	rawPath string,
	fsType string,
	controller string,
	fallback []cgroupMount,
) []cgroupLocation {
	cgroupPath, ok := normalizeCgroupPath(rawPath)
	if !ok {
		return nil
	}
	mounts, mountInfoAvailable := r.targetCgroupMounts(pid, fsType, controller)
	if !mountInfoAvailable {
		mounts = fallback
	} else {
		sort.SliceStable(mounts, func(i, j int) bool {
			return len(mounts[i].root) > len(mounts[j].root)
		})
	}
	var locations []cgroupLocation
	for _, mount := range mounts {
		relative, ok := cgroupPathRelativeToMountRoot(cgroupPath, mount.root)
		if !ok {
			continue
		}
		cleanedMountPoint := strings.TrimPrefix(mount.mountPoint, "/")
		root := path.Join("/proc", strconv.Itoa(pid), "root", cleanedMountPoint)
		locations = append(locations, cgroupLocation{
			root:   root,
			target: path.Join(root, relative),
			layers: cgroupRelativeLayers(relative),
		})
	}
	return locations
}

func normalizeMountPath(value string) (string, bool) {
	if value == "" {
		return "", false
	}
	if !strings.HasPrefix(value, "/") {
		value = "/" + value
	}
	return path.Clean(value), true
}

func normalizeCgroupPath(value string) (string, bool) {
	if value == "" {
		return "", false
	}
	return path.Clean("/" + strings.TrimPrefix(value, "/")), true
}

func cgroupPathRelativeToMountRoot(cgroupPath, mountRoot string) (string, bool) {
	mountRoot = path.Clean(mountRoot)
	cgroupPath = path.Clean(cgroupPath)
	if cgroupPath == mountRoot {
		return ".", true
	}
	if mountRoot == "/" {
		return strings.TrimPrefix(cgroupPath, "/"), true
	}
	prefix := mountRoot + "/"
	if !strings.HasPrefix(cgroupPath, prefix) {
		return "", false
	}
	return strings.TrimPrefix(cgroupPath, prefix), true
}

func cgroupRelativeLayers(relative string) []string {
	cleaned := strings.Trim(relative, "/")
	if cleaned == "" || cleaned == "." {
		return []string{""}
	}
	parts := strings.Split(cleaned, "/")
	layers := []string{""}
	for i := range parts {
		layers = append(layers, strings.Join(parts[:i+1], "/"))
	}
	return layers
}

func unescapeMountInfo(value string) string {
	replacer := strings.NewReplacer(
		`\040`, " ",
		`\011`, "\t",
		`\012`, "\n",
		`\134`, `\`,
	)
	return replacer.Replace(value)
}

func (r CPUReader) readCgroupV2Throttling(observation *model.CPUObservation, statPath string) {
	data, err := r.fs.ReadFile(statPath)
	if err != nil {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			readFailureReason(
				err,
				model.ReasonCgroupThrottlingUnavailable,
				model.ReasonCgroupThrottlingPermissionDenied,
			),
		)
		return
	}
	values, ok := parseKeyValueUint(data)
	if !ok {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			model.ReasonCgroupThrottlingInvalid,
		)
		return
	}
	periods, hasPeriods := values["nr_throttled"]
	throttledUsec, hasTime := values["throttled_usec"]
	if !hasPeriods || !hasTime {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			model.ReasonCgroupThrottlingInvalid,
		)
		return
	}
	throttledTimeNS := throttledUsec * 1000
	observation.Capacity.ThrottledPeriods = &periods
	observation.Capacity.ThrottledTimeNS = &throttledTimeNS
}

func parseKeyValueUint(data []byte) (map[string]uint64, bool) {
	values := make(map[string]uint64)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			return nil, false
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return nil, false
		}
		values[fields[0]] = value
	}
	return values, len(values) > 0
}

func (r CPUReader) readCPUSet(observation *model.CPUObservation, cpusetPath string) {
	data, err := r.fs.ReadFile(cpusetPath)
	if err != nil {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			readFailureReason(
				err,
				model.ReasonCPUSetUnavailable,
				model.ReasonCPUSetPermissionDenied,
			),
		)
		return
	}
	count, ok := parseCPUList(strings.TrimSpace(string(data)))
	if !ok {
		observation.Capacity.Missing = appendUnique(
			observation.Capacity.Missing,
			model.ReasonCPUSetInvalid,
		)
		return
	}
	observation.Capacity.CPUSetCPUs = &count
}

func appendUnique(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
