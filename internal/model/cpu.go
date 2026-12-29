package model

import "time"

const (
	CPUSchemaVersion = "1"
	CPURuleVersion   = "cpu-v1"
)

const (
	FlagAccountingMismatch          = "accounting_mismatch"
	FlagProcessRestarted            = "process_restarted"
	FlagBootGenerationChanged       = "boot_generation_changed"
	FlagProcessCounterRegression    = "process_counter_regression"
	FlagHostCounterRegression       = "host_counter_regression"
	FlagThrottlingCounterRegression = "throttling_counter_regression"
	FlagMonotonicRegression         = "monotonic_regression"
	FlagSamplingGap                 = "sampling_gap"
	FlagCapacityChanged             = "capacity_changed"
	FlagClockTickChanged            = "clock_tick_changed"
)

const (
	ReasonBootIDUnavailable                = "boot_id_unavailable"
	ReasonBootIDPermissionDenied           = "boot_id_permission_denied"
	ReasonBootIDInvalid                    = "boot_id_invalid"
	ReasonClockTicksUnavailable            = "clock_ticks_unavailable"
	ReasonClockTicksPermissionDenied       = "clock_ticks_permission_denied"
	ReasonClockTicksInvalid                = "clock_ticks_invalid"
	ReasonHostStatUnavailable              = "host_stat_unavailable"
	ReasonHostStatPermissionDenied         = "host_stat_permission_denied"
	ReasonHostStatInvalid                  = "host_stat_invalid"
	ReasonTargetProcessUnavailable         = "target_process_unavailable"
	ReasonTargetProcessPermissionDenied    = "target_process_permission_denied"
	ReasonTargetProcessInvalid             = "target_process_invalid"
	ReasonAffinityUnavailable              = "affinity_unavailable"
	ReasonAffinityPermissionDenied         = "affinity_permission_denied"
	ReasonAffinityInvalid                  = "affinity_invalid"
	ReasonCgroupUnavailable                = "cgroup_unavailable"
	ReasonCgroupPermissionDenied           = "cgroup_permission_denied"
	ReasonCgroupQuotaUnavailable           = "cgroup_quota_unavailable"
	ReasonCgroupQuotaPermissionDenied      = "cgroup_quota_permission_denied"
	ReasonCgroupQuotaIncomplete            = "cgroup_quota_incomplete"
	ReasonCgroupQuotaInvalid               = "cgroup_quota_invalid"
	ReasonCgroupThrottlingUnavailable      = "cgroup_throttling_unavailable"
	ReasonCgroupThrottlingPermissionDenied = "cgroup_throttling_permission_denied"
	ReasonCgroupThrottlingInvalid          = "cgroup_throttling_invalid"
	ReasonCPUSetUnavailable                = "cpuset_unavailable"
	ReasonCPUSetPermissionDenied           = "cpuset_permission_denied"
	ReasonCPUSetInvalid                    = "cpuset_invalid"
)

type QualityStatus string

const (
	QualityOK          QualityStatus = "ok"
	QualityPartial     QualityStatus = "partial"
	QualityUnavailable QualityStatus = "unavailable"
	QualityInvalid     QualityStatus = "invalid"
)

type CapacityConfidence string

const (
	CapacityHigh    CapacityConfidence = "high"
	CapacityMedium  CapacityConfidence = "medium"
	CapacityLow     CapacityConfidence = "low"
	CapacityUnknown CapacityConfidence = "unknown"
)

type CPUQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
	GapNS   *int64        `json:"gap_ns"`
}

type HostCPUSnapshot struct {
	BootID              *string `json:"boot_id"`
	ClockTicksPerSecond *uint64 `json:"clock_ticks_per_second"`
	LogicalCPUs         *int    `json:"logical_cpus"`
	BusyTicks           *uint64 `json:"busy_ticks"`
}

type TargetProcessSnapshot struct {
	PID            int     `json:"pid"`
	StartTimeTicks *uint64 `json:"start_time_ticks"`
	CPUTicks       *uint64 `json:"cpu_ticks"`
}

type CapacitySnapshot struct {
	CgroupVersion    string   `json:"cgroup_version"`
	AffinityCPUs     *uint64  `json:"affinity_cpus"`
	CPUSetCPUs       *uint64  `json:"cpuset_cpus"`
	QuotaCores       *float64 `json:"quota_cores"`
	QuotaComplete    bool     `json:"quota_complete"`
	ThrottledPeriods *uint64  `json:"throttled_periods"`
	ThrottledTimeNS  *uint64  `json:"throttled_time_ns"`
	Missing          []string `json:"missing"`
}

type CPUSample struct {
	Sequence         uint64                `json:"sequence"`
	CapturedAt       time.Time             `json:"captured_at"`
	MonotonicNS      int64                 `json:"monotonic_ns"`
	ActualIntervalNS *int64                `json:"actual_interval_ns"`
	Quality          CPUQuality            `json:"quality"`
	Host             HostCPUSnapshot       `json:"host"`
	Target           TargetProcessSnapshot `json:"target_process"`
	Capacity         CapacitySnapshot      `json:"capacity"`
}

type CPUReplayRecord struct {
	SchemaVersion       string      `json:"schema_version"`
	RuleVersion         string      `json:"rule_version"`
	InstanceID          string      `json:"instance_id"`
	CaptureGeneration   string      `json:"capture_generation"`
	RequestedIntervalNS int64       `json:"requested_interval_ns"`
	Samples             []CPUSample `json:"samples"`
}

type CPUReplayReport struct {
	SchemaVersion       string              `json:"schema_version"`
	RuleVersion         string              `json:"rule_version"`
	InstanceID          string              `json:"instance_id"`
	CaptureGeneration   string              `json:"capture_generation"`
	RequestedIntervalNS int64               `json:"requested_interval_ns"`
	Intervals           []CPUIntervalReport `json:"intervals"`
}

type CPUIntervalReport struct {
	Sequence         uint64           `json:"sequence"`
	StartAt          time.Time        `json:"start_at"`
	EndAt            time.Time        `json:"end_at"`
	ActualIntervalNS *int64           `json:"actual_interval_ns"`
	Host             HostCPUResult    `json:"host"`
	MySQL            MySQLCPUResult   `json:"mysql"`
	Capacity         CapacityResult   `json:"capacity"`
	Throttling       ThrottlingResult `json:"throttling"`
	Quality          CPUQuality       `json:"quality"`
}

type HostCPUResult struct {
	LogicalCPUs       *int     `json:"logical_cpus"`
	BusyCores         *float64 `json:"busy_cores"`
	OtherProcessCores *float64 `json:"other_process_cores"`
}

type MySQLCPUResult struct {
	PID            int      `json:"pid"`
	StartTimeTicks *uint64  `json:"start_time_ticks"`
	Cores          *float64 `json:"cores"`
}

type CapacityResult struct {
	EffectiveCores   *float64           `json:"effective_cores"`
	Confidence       CapacityConfidence `json:"confidence"`
	Trusted          bool               `json:"trusted"`
	AffinityCPUs     *uint64            `json:"affinity_cpus"`
	CPUSetCPUs       *uint64            `json:"cpuset_cpus"`
	QuotaCores       *float64           `json:"quota_cores"`
	MySQLUtilization *float64           `json:"mysql_utilization"`
	Missing          []string           `json:"missing"`
}

type ThrottlingResult struct {
	ThrottledPeriodsDelta *uint64 `json:"throttled_periods_delta"`
	ThrottledTimeNSDelta  *uint64 `json:"throttled_time_ns_delta"`
}

type CPUObservation struct {
	Host     HostCPUSnapshot
	Target   TargetProcessSnapshot
	Capacity CapacitySnapshot
	Missing  []string
}
