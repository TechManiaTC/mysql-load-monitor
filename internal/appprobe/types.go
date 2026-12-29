package appprobe

import "time"

type GroupStatus string

const (
	GroupAvailable   GroupStatus = "available"
	GroupPartial     GroupStatus = "partial"
	GroupMissing     GroupStatus = "missing"
	GroupUnavailable GroupStatus = "unavailable"
	GroupDisabled    GroupStatus = "disabled"
)

type PoolMappingStatus string

const (
	PoolMatched   PoolMappingStatus = "matched"
	PoolUnmatched PoolMappingStatus = "unmatched"
	PoolAmbiguous PoolMappingStatus = "ambiguous"
)

const (
	MetricScopeBusiness = "business"
	MetricScopeUnknown  = "unknown"
)

type GroupSummary struct {
	Status        GroupStatus `json:"status"`
	Freshness     Freshness   `json:"freshness"`
	LastSuccessAt *time.Time  `json:"last_success_at,omitempty"`
}

type Groups struct {
	HikariCP GroupSummary `json:"hikaricp"`
	Tomcat   GroupSummary `json:"tomcat"`
	JVM      GroupSummary `json:"jvm"`
	HTTP     GroupSummary `json:"http"`
}

type PoolSummary struct {
	Alias          string            `json:"alias"`
	TargetDatabase string            `json:"target_database"`
	Mapping        PoolMappingStatus `json:"mapping"`
	Status         GroupStatus       `json:"status"`
	Active         *float64          `json:"active,omitempty"`
	Idle           *float64          `json:"idle,omitempty"`
	Max            *float64          `json:"max,omitempty"`
	Pending        *float64          `json:"pending,omitempty"`
	TimeoutTotal   *float64          `json:"timeout_total,omitempty"`
	AcquireCount   *float64          `json:"acquire_count,omitempty"`
	AcquireSeconds *float64          `json:"acquire_seconds,omitempty"`
	UsageCount     *float64          `json:"usage_count,omitempty"`
	UsageSeconds   *float64          `json:"usage_seconds,omitempty"`
}

type TomcatMetrics struct {
	BusyThreads *float64 `json:"busy_threads,omitempty"`
	MaxThreads  *float64 `json:"max_threads,omitempty"`
	Scope       string   `json:"scope"`
}

type JVMMetrics struct {
	StartTimeSeconds *float64 `json:"start_time_seconds,omitempty"`
	CPUUsage         *float64 `json:"cpu_usage,omitempty"`
	HeapUsedBytes    *float64 `json:"heap_used_bytes,omitempty"`
	GCPauseCount     *float64 `json:"gc_pause_count,omitempty"`
	GCPauseSeconds   *float64 `json:"gc_pause_seconds,omitempty"`
}

type HTTPMetrics struct {
	CompletedCount  *float64 `json:"completed_count,omitempty"`
	DurationSeconds *float64 `json:"duration_seconds,omitempty"`
	Error5xxCount   *float64 `json:"error_5xx_count,omitempty"`
	Scope           string   `json:"scope"`
}
