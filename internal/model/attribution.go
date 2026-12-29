package model

import "time"

const (
	AttributionSchemaVersion = "1"
	AttributionRuleVersion   = "attribution-v1"
)

type AttributionQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
	GapNS   *int64        `json:"gap_ns"`
}

type ThreadCounterSource string

const (
	ThreadCounterSchedstat   ThreadCounterSource = "schedstat"
	ThreadCounterStat        ThreadCounterSource = "stat"
	ThreadCounterUnavailable ThreadCounterSource = "unavailable"
)

const (
	ReasonThreadDirectoryUnavailable      = "thread_directory_unavailable"
	ReasonThreadDirectoryPermissionDenied = "thread_directory_permission_denied"
	ReasonThreadStatUnavailable           = "thread_stat_unavailable"
	ReasonThreadStatPermissionDenied      = "thread_stat_permission_denied"
	ReasonThreadStatInvalid               = "thread_stat_invalid"
	ReasonSchedstatUnavailable            = "schedstat_unavailable"
	ReasonSchedstatPermissionDenied       = "schedstat_permission_denied"
	ReasonSchedstatInvalid                = "schedstat_invalid"
)

const (
	AttributionFlagThreadStatFallback      = "thread_stat_fallback"
	AttributionFlagWaitSnapshotMissing     = "wait_snapshot_missing"
	AttributionFlagWaitAmbiguity           = "wait_ambiguity"
	AttributionFlagEventChanged            = "event_changed"
	AttributionFlagThreadIdentityChanged   = "thread_identity_changed"
	AttributionFlagNoOSTID                 = "no_os_tid"
	AttributionFlagActivitySnapshotMissing = "activity_snapshot_missing"
	AttributionFlagNestedAmbiguity         = "nested_ambiguity"
	AttributionFlagThreadCounterRegression = "thread_counter_regression"
	AttributionFlagMappingDrift            = "mapping_drift"
)

type MappingStatus string

const (
	MappingStatusConfirmed  MappingStatus = "confirmed"
	MappingStatusNoTID      MappingStatus = "no_tid"
	MappingStatusIncomplete MappingStatus = "incomplete"
	MappingStatusDrift      MappingStatus = "drift"
)

type ExecutionStatus string

const (
	ExecutionStatusActive         ExecutionStatus = "active"
	ExecutionStatusCompleted      ExecutionStatus = "completed"
	ExecutionStatusEndedOrChanged ExecutionStatus = "ended_or_changed"
	ExecutionStatusInterrupted    ExecutionStatus = "interrupted"
	ExecutionStatusUnconfirmed    ExecutionStatus = "unconfirmed"
)

const (
	ActivityThreadForeground = "foreground"
	ActivityThreadBackground = "background"
	ActivityThreadUnknown    = "unknown"
)

const (
	WaitStateWaiting    = "waiting"
	WaitStateNotWaiting = "not_waiting"
	WaitStateUnknown    = "unknown"
)

const (
	ReasonActivityUnavailable      = "activity_unavailable"
	ReasonActivityPermissionDenied = "activity_permission_denied"
	ReasonActivityInvalid          = "activity_invalid"
	ReasonWaitUnavailable          = "wait_unavailable"
	ReasonWaitPermissionDenied     = "wait_permission_denied"
	ReasonWaitInvalid              = "wait_invalid"
)

type ThreadCPUSnapshot struct {
	TID            int                 `json:"tid"`
	StartTimeTicks *uint64             `json:"start_time_ticks"`
	CPUTimeNS      *uint64             `json:"cpu_time_ns"`
	RunQueueWaitNS *uint64             `json:"run_queue_wait_ns"`
	CounterSource  ThreadCounterSource `json:"counter_source"`
	QuantizationNS *uint64             `json:"quantization_ns"`
	Missing        []string            `json:"missing"`
}

type ThreadSnapshot struct {
	CapturedAt            time.Time           `json:"captured_at"`
	MonotonicNS           int64               `json:"monotonic_ns"`
	PID                   int                 `json:"pid"`
	ProcessStartTimeTicks *uint64             `json:"process_start_time_ticks"`
	ProcessCPUTicks       *uint64             `json:"process_cpu_ticks"`
	ClockTicksPerSecond   *uint64             `json:"clock_ticks_per_second"`
	Threads               []ThreadCPUSnapshot `json:"threads"`
	Quality               AttributionQuality  `json:"quality"`
}

type StatementActivity struct {
	EventID    uint64  `json:"event_id"`
	EndEventID *uint64 `json:"end_event_id"`
	TemplateID string  `json:"template_id"`
	Nested     bool    `json:"nested"`
	LockWaitNS *uint64 `json:"lock_wait_ns"`
	ElapsedNS  *int64  `json:"elapsed_ns,omitempty"`
}

type WaitActivity struct {
	State         string `json:"state"`
	EventTemplate string `json:"event_template,omitempty"`
}

type ActivityThread struct {
	ThreadID      uint64              `json:"thread_id"`
	ProcessListID *uint64             `json:"process_list_id"`
	OSTID         *int                `json:"os_tid"`
	Type          string              `json:"type"`
	Collector     bool                `json:"collector"`
	Statements    []StatementActivity `json:"statements"`
	History       []StatementActivity `json:"history,omitempty"`
	Wait          WaitActivity        `json:"wait"`
}

type ActivitySnapshot struct {
	CapturedAt  time.Time          `json:"captured_at"`
	MonotonicNS int64              `json:"monotonic_ns"`
	Access      AccessState        `json:"access"`
	WaitAccess  AccessState        `json:"wait_access"`
	Complete    bool               `json:"complete"`
	Threads     []ActivityThread   `json:"threads"`
	Quality     AttributionQuality `json:"quality"`
}

type AttributionRound struct {
	Sequence uint64           `json:"sequence"`
	Pre      ThreadSnapshot   `json:"pre"`
	Activity ActivitySnapshot `json:"activity"`
	Post     ThreadSnapshot   `json:"post"`
}

type AttributionReplayRecord struct {
	SchemaVersion       string             `json:"schema_version"`
	RuleVersion         string             `json:"rule_version"`
	InstanceID          string             `json:"instance_id"`
	CaptureGeneration   string             `json:"capture_generation"`
	RequestedIntervalNS int64              `json:"requested_interval_ns"`
	Rounds              []AttributionRound `json:"rounds"`
}

type AttributionReplayReport struct {
	SchemaVersion       string                       `json:"schema_version"`
	RuleVersion         string                       `json:"rule_version"`
	InstanceID          string                       `json:"instance_id"`
	CaptureGeneration   string                       `json:"capture_generation"`
	RequestedIntervalNS int64                        `json:"requested_interval_ns"`
	Rounds              []AttributionRoundReport     `json:"rounds"`
	Intervals           []AttributionIntervalReport  `json:"intervals"`
	Executions          []ExecutionAttributionReport `json:"executions"`
}

type AttributionRoundReport struct {
	Sequence         uint64                       `json:"sequence"`
	CapturedAt       time.Time                    `json:"captured_at"`
	MonotonicNS      int64                        `json:"monotonic_ns"`
	Access           AccessState                  `json:"access"`
	WaitAccess       AccessState                  `json:"wait_access"`
	Complete         bool                         `json:"complete"`
	ActiveExecutions []ActiveExecutionObservation `json:"active_executions"`
	Quality          AttributionQuality           `json:"quality"`
}

type ActiveExecutionObservation struct {
	ExecutionID       string        `json:"execution_id"`
	ThreadID          uint64        `json:"thread_id"`
	EventID           uint64        `json:"event_id"`
	TemplateID        string        `json:"template_id"`
	ObservedElapsedNS *int64        `json:"observed_elapsed_ns"`
	MappingStatus     MappingStatus `json:"mapping_status"`
	WaitState         string        `json:"wait_state"`
	WaitEventTemplate string        `json:"wait_event_template,omitempty"`
	LockWaitNS        *uint64       `json:"lock_wait_ns"`
}

type AttributionIntervalReport struct {
	Sequence                   uint64                    `json:"sequence"`
	StartAt                    time.Time                 `json:"start_at"`
	EndAt                      time.Time                 `json:"end_at"`
	ActualIntervalNS           *int64                    `json:"actual_interval_ns"`
	ProcessTotalCPUTimeNS      *uint64                   `json:"process_total_cpu_time_ns"`
	ProcessTotalCores          *float64                  `json:"process_total_cores"`
	SustainedCPUTimeNS         *uint64                   `json:"sustained_cpu_time_ns"`
	SustainedCores             *float64                  `json:"sustained_cores"`
	BackgroundCPUTimeNS        *uint64                   `json:"background_cpu_time_ns"`
	BackgroundCores            *float64                  `json:"background_cores"`
	CollectorCPUTimeNS         *uint64                   `json:"collector_cpu_time_ns"`
	CollectorCores             *float64                  `json:"collector_cores"`
	UnattributedCPUTimeNS      *uint64                   `json:"unattributed_cpu_time_ns"`
	UnattributedCores          *float64                  `json:"unattributed_cores"`
	ReconciliationErrorNS      *uint64                   `json:"reconciliation_error_ns"`
	ReconciliationErrorCores   *float64                  `json:"reconciliation_error_cores"`
	ExplainedRatio             *float64                  `json:"explained_ratio"`
	ProcessTotalQuantizationNS *uint64                   `json:"process_total_quantization_ns"`
	ThreadQuantizationNS       *uint64                   `json:"thread_quantization_ns"`
	Attributions               []ExecutionCPUAttribution `json:"attributions"`
	Quality                    AttributionQuality        `json:"quality"`
}

type ExecutionCPUAttribution struct {
	ExecutionID string  `json:"execution_id"`
	ThreadID    uint64  `json:"thread_id"`
	EventID     uint64  `json:"event_id"`
	TemplateID  string  `json:"template_id"`
	CPUTimeNS   uint64  `json:"cpu_time_ns"`
	Cores       float64 `json:"cores"`
}

type ExecutionAttributionReport struct {
	ExecutionID           string             `json:"execution_id"`
	ThreadID              uint64             `json:"thread_id"`
	EventID               uint64             `json:"event_id"`
	TemplateID            string             `json:"template_id"`
	Status                ExecutionStatus    `json:"status"`
	MappingStatus         MappingStatus      `json:"mapping_status"`
	FirstObservedAt       time.Time          `json:"first_observed_at"`
	LastObservedAt        time.Time          `json:"last_observed_at"`
	ObservedElapsedNS     *int64             `json:"observed_elapsed_ns"`
	AttributedCPUTimeNS   *uint64            `json:"attributed_cpu_time_ns"`
	AttributionIntervals  uint64             `json:"attribution_intervals"`
	LatestAttributedCores *float64           `json:"latest_attributed_cores"`
	WaitState             string             `json:"wait_state"`
	WaitEventTemplate     string             `json:"wait_event_template,omitempty"`
	LockWaitNS            *uint64            `json:"lock_wait_ns"`
	Quality               AttributionQuality `json:"quality"`
}
