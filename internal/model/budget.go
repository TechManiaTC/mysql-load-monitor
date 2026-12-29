package model

import (
	"encoding/json"
	"time"
)

const (
	BudgetSchemaVersion = "1"
	BudgetRuleVersion   = "budget-v1"
)

const (
	BudgetReplayEventTrigger  = "trigger"
	BudgetReplayEventSymptoms = "symptoms"
	BudgetReplayEventAdvance  = "advance"
	BudgetReplayEventComplete = "complete"
)

const (
	BudgetTaskProcess  = "process"
	BudgetTaskActivity = "activity"
	BudgetTaskGlobal   = "global"
	BudgetTaskDigest   = "digest"
	BudgetTaskHistory  = "history"
	BudgetTaskLock     = "lock"
)

const (
	BudgetEvidenceCPU        = "cpu"
	BudgetEvidenceLock       = "lock"
	BudgetEvidenceIO         = "io"
	BudgetEvidenceConnection = "connection"
	BudgetEvidenceWorkload   = "workload"
	BudgetEvidenceApp        = "app"
)

const (
	BudgetReasonInFlight         = "in_flight"
	BudgetReasonAfterTimeout     = "after_timeout"
	BudgetReasonTaskTimeout      = "task_timeout"
	BudgetReasonTaskError        = "task_error"
	BudgetReasonMetricsMissing   = "task_metrics_missing"
	BudgetReasonSlowPair         = "slow_pair"
	BudgetReasonBudgetRecovered  = "budget_recovered"
	BudgetReasonTriggerEntered   = "trigger_entered"
	BudgetReasonTriggerCleared   = "trigger_cleared"
	BudgetReasonDenseExpired     = "dense_window_expired"
	BudgetReasonHistorySuspended = "history_text_suspended"
	BudgetReasonSummarySlowed    = "summary_slowed"
	BudgetReasonActivitySlowed   = "activity_slowed"
	BudgetReasonLockSlowed       = "lock_slowed"
)

const (
	BudgetProtectionNormal      = "normal"
	BudgetProtectionHistoryOff  = "history_off"
	BudgetProtectionSummarySlow = "summary_slow"
)

type BudgetConfidence string

const (
	BudgetConfidenceHigh    BudgetConfidence = "high"
	BudgetConfidenceMedium  BudgetConfidence = "medium"
	BudgetConfidenceLow     BudgetConfidence = "low"
	BudgetConfidenceUnknown BudgetConfidence = "unknown"
)

type BudgetEvidenceClass string

const (
	BudgetEvidenceClassProcess    BudgetEvidenceClass = "process"
	BudgetEvidenceClassActivity   BudgetEvidenceClass = "activity"
	BudgetEvidenceClassDigest     BudgetEvidenceClass = "digest"
	BudgetEvidenceClassLock       BudgetEvidenceClass = "lock"
	BudgetEvidenceClassSourceText BudgetEvidenceClass = "source_text"
	BudgetEvidenceClassStatement  BudgetEvidenceClass = "statement"
)

type BudgetEvidenceLimits struct {
	Process    BudgetConfidence `json:"process"`
	Activity   BudgetConfidence `json:"activity"`
	Digest     BudgetConfidence `json:"digest"`
	Lock       BudgetConfidence `json:"lock"`
	SourceText BudgetConfidence `json:"source_text"`
	Statement  BudgetConfidence `json:"statement"`
	Missing    []string         `json:"missing"`
	Reasons    []string         `json:"reasons"`
}

const (
	BudgetAgentCPUUnavailable        = "agent_cpu_unavailable"
	BudgetAgentCPUInvalid            = "agent_cpu_invalid"
	BudgetAgentClockTicksUnavailable = "agent_clock_ticks_unavailable"
	BudgetAgentClockTicksInvalid     = "agent_clock_ticks_invalid"
	BudgetAgentMemoryUnavailable     = "agent_memory_unavailable"
	BudgetAgentMemoryInvalid         = "agent_memory_invalid"
	BudgetAgentRSSUnavailable        = "agent_rss_unavailable"
	BudgetAgentRSSInvalid            = "agent_rss_invalid"
	BudgetAgentMetricsUnavailable    = "agent_metrics_unavailable"
)

const (
	BudgetQueueTypeEventSummary = "event_summary"
	BudgetQueueTypeOther        = "other"
)

const (
	BudgetQueueRecordEventSummary = "event_summary"
	BudgetQueueRecordSampling     = "sampling"
	BudgetQueueRecordBudget       = "budget"
)

const (
	BudgetQueueReasonAge      = "queue_max_age"
	BudgetQueueReasonCapacity = "queue_max_bytes"
	BudgetQueueReasonDisk     = "queue_disk_unavailable"
	BudgetQueueReasonBlocked  = "queue_blocked"
)

type BudgetQueueItem struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	CapturedAt  time.Time       `json:"captured_at"`
	MonotonicNS int64           `json:"monotonic_ns"`
	Payload     json.RawMessage `json:"payload"`
}

type BudgetQueuePayload struct {
	EventID       *string    `json:"event_id,omitempty"`
	RecordType    *string    `json:"record_type,omitempty"`
	Tier          *string    `json:"tier,omitempty"`
	Reason        *string    `json:"reason,omitempty"`
	TaskKind      *string    `json:"task_kind,omitempty"`
	Sequence      *uint64    `json:"sequence,omitempty"`
	Rows          *uint64    `json:"rows,omitempty"`
	Bytes         *uint64    `json:"bytes,omitempty"`
	DurationNS    *int64     `json:"duration_ns,omitempty"`
	TimeoutNS     *int64     `json:"timeout_ns,omitempty"`
	IntervalNS    *int64     `json:"interval_ns,omitempty"`
	Count         *uint64    `json:"count,omitempty"`
	SkippedCount  *uint64    `json:"skipped_count,omitempty"`
	TimedOutCount *uint64    `json:"timed_out_count,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
}

type BudgetQueueGap struct {
	At       time.Time `json:"at"`
	Reason   string    `json:"reason"`
	ItemType string    `json:"item_type"`
	Count    uint64    `json:"count"`
	Bytes    int64     `json:"bytes"`
}

type BudgetQueueReport struct {
	MaxAgeNS     int64             `json:"max_age_ns"`
	MaxBytes     int64             `json:"max_bytes"`
	CurrentCount int               `json:"current_count"`
	CurrentBytes int64             `json:"current_bytes"`
	Blocked      bool              `json:"blocked"`
	Items        []BudgetQueueItem `json:"items"`
	Gaps         []BudgetQueueGap  `json:"gaps"`
}

type BudgetAgentOverhead struct {
	CPUTicks            *uint64  `json:"cpu_ticks"`
	ClockTicksPerSecond *uint64  `json:"clock_ticks_per_second"`
	CPUCores            *float64 `json:"cpu_cores"`
	MemoryBytes         *uint64  `json:"memory_bytes"`
	RSSBytes            *uint64  `json:"rss_bytes"`
	Missing             []string `json:"missing"`
}

type BudgetTransition struct {
	Sequence            uint64    `json:"sequence"`
	At                  time.Time `json:"at"`
	MonotonicNS         int64     `json:"monotonic_ns"`
	FromTier            string    `json:"from_tier"`
	ToTier              string    `json:"to_tier"`
	FromProtectionStage string    `json:"from_protection_stage"`
	ToProtectionStage   string    `json:"to_protection_stage"`
	Reason              string    `json:"reason"`
}

type BudgetAttempt struct {
	Sequence           uint64              `json:"sequence"`
	TaskKind           string              `json:"task_kind"`
	Executed           bool                `json:"executed"`
	Skipped            bool                `json:"skipped"`
	TimedOut           bool                `json:"timed_out"`
	SkipReason         string              `json:"skip_reason,omitempty"`
	At                 time.Time           `json:"at"`
	MonotonicNS        int64               `json:"monotonic_ns"`
	StartedAt          *time.Time          `json:"started_at"`
	StartedMonotonicNS *int64              `json:"started_monotonic_ns"`
	DurationNS         *int64              `json:"duration_ns"`
	Rows               *uint64             `json:"rows,omitempty"`
	Bytes              *uint64             `json:"bytes,omitempty"`
	IntervalNS         int64               `json:"interval_ns"`
	Tier               string              `json:"tier"`
	ProtectionStage    string              `json:"protection_stage"`
	Reasons            []string            `json:"reasons"`
	Agent              BudgetAgentOverhead `json:"agent"`
}

type BudgetSummary struct {
	AttemptCount    uint64   `json:"attempt_count"`
	ExecutedCount   uint64   `json:"executed_count"`
	SkippedCount    uint64   `json:"skipped_count"`
	TimedOutCount   uint64   `json:"timed_out_count"`
	SkipRate        *float64 `json:"skip_rate"`
	TotalDurationNS int64    `json:"total_duration_ns"`
	TotalRows       uint64   `json:"total_rows"`
	TotalBytes      uint64   `json:"total_bytes"`
}

type BudgetFirstTriggerScene struct {
	At          time.Time `json:"at"`
	MonotonicNS int64     `json:"monotonic_ns"`
	Tier        string    `json:"tier"`
	Evidence    []string  `json:"evidence"`
}

type BudgetReport struct {
	SchemaVersion     string                   `json:"schema_version"`
	RuleVersion       string                   `json:"rule_version"`
	InstanceID        string                   `json:"instance_id"`
	CaptureGeneration string                   `json:"capture_generation"`
	SamplingTier      string                   `json:"sampling_tier"`
	ProtectionStage   string                   `json:"protection_stage"`
	DegradeReasons    []string                 `json:"degrade_reasons"`
	FirstTriggerScene *BudgetFirstTriggerScene `json:"first_trigger_scene,omitempty"`
	EvidenceLimits    BudgetEvidenceLimits     `json:"evidence_limits"`
	Transitions       []BudgetTransition       `json:"transitions"`
	Attempts          []BudgetAttempt          `json:"attempts"`
	Summary           BudgetSummary            `json:"summary"`
}

type BudgetReplayConfig struct {
	Seed               uint64 `json:"seed"`
	DenseDurationNS    int64  `json:"dense_duration_ns"`
	RecoveryDurationNS int64  `json:"recovery_duration_ns"`
}

type BudgetReplayTrigger struct {
	Active   bool     `json:"active"`
	Evidence []string `json:"evidence"`
}

type BudgetReplaySymptoms struct {
	History bool `json:"history"`
	Lock    bool `json:"lock"`
}

type BudgetReplayEvent struct {
	Sequence     uint64                `json:"sequence"`
	At           time.Time             `json:"at"`
	MonotonicNS  int64                 `json:"monotonic_ns"`
	Kind         string                `json:"kind"`
	Trigger      *BudgetReplayTrigger  `json:"trigger,omitempty"`
	Symptoms     *BudgetReplaySymptoms `json:"symptoms,omitempty"`
	TaskKind     string                `json:"task_kind,omitempty"`
	Rows         uint64                `json:"rows,omitempty"`
	Bytes        uint64                `json:"bytes,omitempty"`
	TaskError    bool                  `json:"task_error,omitempty"`
	RowsPresent  bool                  `json:"-"`
	BytesPresent bool                  `json:"-"`
}

type budgetReplayEventJSON struct {
	Sequence    uint64                `json:"sequence"`
	At          time.Time             `json:"at"`
	MonotonicNS int64                 `json:"monotonic_ns"`
	Kind        string                `json:"kind"`
	Trigger     *BudgetReplayTrigger  `json:"trigger,omitempty"`
	Symptoms    *BudgetReplaySymptoms `json:"symptoms,omitempty"`
	TaskKind    string                `json:"task_kind,omitempty"`
	Rows        *uint64               `json:"rows,omitempty"`
	Bytes       *uint64               `json:"bytes,omitempty"`
	TaskError   bool                  `json:"task_error,omitempty"`
}

func (event BudgetReplayEvent) MarshalJSON() ([]byte, error) {
	wire := budgetReplayEventJSON{
		Sequence:    event.Sequence,
		At:          event.At,
		MonotonicNS: event.MonotonicNS,
		Kind:        event.Kind,
		Trigger:     event.Trigger,
		Symptoms:    event.Symptoms,
		TaskKind:    event.TaskKind,
		TaskError:   event.TaskError,
	}
	if event.RowsPresent || event.Rows != 0 {
		rows := event.Rows
		wire.Rows = &rows
	}
	if event.BytesPresent || event.Bytes != 0 {
		bytes := event.Bytes
		wire.Bytes = &bytes
	}
	return json.Marshal(wire)
}

func (event *BudgetReplayEvent) UnmarshalJSON(data []byte) error {
	var wire budgetReplayEventJSON
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	decoded := BudgetReplayEvent{
		Sequence:    wire.Sequence,
		At:          wire.At,
		MonotonicNS: wire.MonotonicNS,
		Kind:        wire.Kind,
		Trigger:     wire.Trigger,
		Symptoms:    wire.Symptoms,
		TaskKind:    wire.TaskKind,
		TaskError:   wire.TaskError,
	}
	if wire.Rows != nil {
		decoded.Rows = *wire.Rows
		decoded.RowsPresent = true
	}
	if wire.Bytes != nil {
		decoded.Bytes = *wire.Bytes
		decoded.BytesPresent = true
	}
	*event = decoded
	return nil
}

type BudgetReplayRecord struct {
	SchemaVersion     string              `json:"schema_version"`
	RuleVersion       string              `json:"rule_version"`
	InstanceID        string              `json:"instance_id"`
	CaptureGeneration string              `json:"capture_generation"`
	Config            BudgetReplayConfig  `json:"config"`
	Events            []BudgetReplayEvent `json:"events"`
}

type BudgetReplayAction struct {
	Kind                 string `json:"kind"`
	TaskKind             string `json:"task_kind"`
	ExecutionID          uint64 `json:"execution_id"`
	ScheduledMonotonicNS int64  `json:"scheduled_monotonic_ns"`
	StartedMonotonicNS   int64  `json:"started_monotonic_ns"`
	IntervalNS           int64  `json:"interval_ns"`
	TimeoutNS            int64  `json:"timeout_ns"`
}

type BudgetReplayReport struct {
	SchemaVersion     string               `json:"schema_version"`
	RuleVersion       string               `json:"rule_version"`
	InstanceID        string               `json:"instance_id"`
	CaptureGeneration string               `json:"capture_generation"`
	Config            BudgetReplayConfig   `json:"config"`
	Actions           []BudgetReplayAction `json:"actions"`
	Result            BudgetReport         `json:"result"`
}
