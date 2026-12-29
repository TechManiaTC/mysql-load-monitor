package model

import "time"

const (
	BaselineSchemaVersion = "1"
	BaselineRuleVersion   = "baseline-v1"
)

const (
	BaselineBranchCPU        = "cpu"
	BaselineBranchLock       = "lock"
	BaselineBranchConnection = "connection"
	BaselineBranchIO         = "io"
	BaselineBranchWorkload   = "workload"
	BaselineBranchAppPool    = "app_pool"
	BaselineBranchAppThreads = "app_threads"
)

const (
	BaselineBranchPending   = "pending"
	BaselineBranchConfirmed = "confirmed"
	BaselineBranchRecovered = "recovered"
	BaselineBranchShortPeak = "short_peak"
)

const (
	BaselineEventActive    = "active"
	BaselineEventRecovered = "recovered"
)

const (
	BaselineObservationPending   = "pending"
	BaselineObservationConfirmed = "confirmed"
	BaselineObservationRecovered = "recovered"
	BaselineObservationShortPeak = "short_peak"
)

const (
	BaselineTimelineObservationStarted  = "observation_started"
	BaselineTimelineBranchStarted       = "branch_started"
	BaselineTimelineSamplingTierChanged = "sampling_tier_changed"
	BaselineTimelineBranchConfirmed     = "branch_confirmed"
	BaselineTimelineEventConfirmed      = "event_confirmed"
	BaselineTimelineShortPeak           = "short_peak"
	BaselineTimelineRecoveryStarted     = "recovery_started"
	BaselineTimelineRecoveryInterrupted = "recovery_interrupted"
	BaselineTimelineBranchRecovered     = "branch_recovered"
	BaselineTimelineEventRecovered      = "event_recovered"
)

type BaselineReplayRecord struct {
	SchemaVersion     string                   `json:"schema_version"`
	RuleVersion       string                   `json:"rule_version"`
	InstanceID        string                   `json:"instance_id"`
	CaptureGeneration string                   `json:"capture_generation"`
	CPU               *CPUReplayRecord         `json:"cpu,omitempty"`
	Digest            *DigestReplayRecord      `json:"digest,omitempty"`
	Signal            *SignalReplayRecord      `json:"signal,omitempty"`
	Attribution       *AttributionReplayRecord `json:"attribution,omitempty"`
	SamplingChanges   []BaselineSamplingChange `json:"sampling_changes,omitempty"`
}

type BaselineSamplingChange struct {
	Sequence             uint64    `json:"sequence,omitempty"`
	EffectiveAt          time.Time `json:"effective_at"`
	EffectiveMonotonicNS *int64    `json:"effective_monotonic_ns,omitempty"`
	Tier                 string    `json:"tier"`
	ResourceIntervalNS   int64     `json:"resource_interval_ns"`
	DigestIntervalNS     int64     `json:"digest_interval_ns"`
	SignalIntervalNS     int64     `json:"signal_interval_ns"`
	Reason               string    `json:"reason"`
}

type BaselineReplayReport struct {
	SchemaVersion        string                      `json:"schema_version"`
	RuleVersion          string                      `json:"rule_version"`
	InstanceID           string                      `json:"instance_id"`
	CaptureGeneration    string                      `json:"capture_generation"`
	ComparableWindowNS   int64                       `json:"comparable_window_ns"`
	Sampling             BaselineSamplingReport      `json:"sampling"`
	CPUIntervals         []BaselineCPUInterval       `json:"cpu_intervals"`
	AttributionIntervals []AttributionIntervalReport `json:"attribution_intervals"`
	SignalSnapshots      []BaselineSignalSnapshot    `json:"signal_snapshots"`
	TemplateWindows      []BaselineTemplateWindow    `json:"template_windows"`
	Snapshots            []BaselineSnapshot          `json:"snapshots"`
	Branches             []BaselineBranch            `json:"branches"`
	Observations         []BaselineObservation       `json:"observations"`
	Events               []BaselineEvent             `json:"events"`
	ShortPeaks           []BaselineShortPeak         `json:"short_peaks"`
	Recoveries           []BaselineRecovery          `json:"recoveries"`
	Scenes               []BaselineScene             `json:"scenes"`
	Timeline             []BaselineTimelineEntry     `json:"timeline"`
}

type BaselineCPUInterval struct {
	ID                string            `json:"id"`
	CPU               CPUIntervalReport `json:"cpu"`
	BaselineReady     bool              `json:"baseline_ready"`
	RelativeEvaluated bool              `json:"relative_evaluated"`
	Triggered         bool              `json:"triggered"`
	BaselineID        *string           `json:"baseline_id"`
}

type BaselineSignalSnapshot struct {
	ID     string               `json:"id"`
	Signal SignalSnapshotReport `json:"signal"`
}

type BaselineObservation struct {
	ID          string     `json:"id"`
	StartedAt   time.Time  `json:"started_at"`
	ConfirmedAt *time.Time `json:"confirmed_at"`
	EndedAt     *time.Time `json:"ended_at"`
	State       string     `json:"state"`
	EventID     *string    `json:"event_id"`
	SceneID     string     `json:"scene_id"`
	BranchIDs   []string   `json:"branch_ids"`
}

type BaselineEvent struct {
	ID             string     `json:"id"`
	StartedAt      time.Time  `json:"started_at"`
	ConfirmedAt    time.Time  `json:"confirmed_at"`
	RecoveredAt    *time.Time `json:"recovered_at"`
	State          string     `json:"state"`
	ObservationIDs []string   `json:"observation_ids"`
	BranchIDs      []string   `json:"branch_ids"`
	SceneID        string     `json:"scene_id"`
}

type BaselineBranch struct {
	ID            string                   `json:"id"`
	Kind          string                   `json:"kind"`
	Key           string                   `json:"key"`
	ObservationID string                   `json:"observation_id"`
	EventID       *string                  `json:"event_id"`
	StartedAt     time.Time                `json:"started_at"`
	ConfirmedAt   *time.Time               `json:"confirmed_at"`
	EndedAt       *time.Time               `json:"ended_at"`
	RecoveredAt   *time.Time               `json:"recovered_at"`
	Status        string                   `json:"status"`
	Evidence      []BaselineEvidenceItem   `json:"evidence"`
	Missing       []string                 `json:"missing"`
	Recovery      BaselineRecoveryProgress `json:"recovery"`
}

type BaselineEvidenceItem struct {
	At              time.Time                 `json:"at"`
	Role            string                    `json:"role"`
	Code            string                    `json:"code"`
	Metric          string                    `json:"metric,omitempty"`
	Observed        *float64                  `json:"observed,omitempty"`
	AbsoluteMinimum *float64                  `json:"absolute_minimum,omitempty"`
	Threshold       *float64                  `json:"threshold,omitempty"`
	Baseline        *float64                  `json:"baseline,omitempty"`
	MAD             *float64                  `json:"mad,omitempty"`
	Direct          bool                      `json:"direct"`
	Template        *BaselineTemplateIdentity `json:"template,omitempty"`
	Missing         []string                  `json:"missing,omitempty"`
}

type BaselineSnapshot struct {
	ID                     string                    `json:"id"`
	FrozenAt               time.Time                 `json:"frozen_at"`
	EligibleEnd            time.Time                 `json:"eligible_end"`
	FrozenMonotonicNS      *int64                    `json:"frozen_monotonic_ns,omitempty"`
	EligibleEndMonotonicNS *int64                    `json:"eligible_end_monotonic_ns,omitempty"`
	CPUReady               bool                      `json:"cpu_ready"`
	CPUValidWindows        int                       `json:"cpu_valid_windows"`
	CPUValues              []float64                 `json:"cpu_values"`
	CPUWindowIDs           []string                  `json:"cpu_window_ids"`
	TemplateReady          bool                      `json:"template_ready"`
	TemplateValidWindows   int                       `json:"template_valid_windows"`
	TemplateWindowIDs      []string                  `json:"template_window_ids"`
	Templates              []BaselineTemplateProfile `json:"templates"`
}

type BaselineTemplateIdentity struct {
	Scope          DigestScope          `json:"scope"`
	Database       *string              `json:"database"`
	Digest         string               `json:"digest"`
	Template       *string              `json:"template"`
	TemplateStatus DigestTemplateStatus `json:"template_status"`
}

type BaselineTemplateProfile struct {
	Scope                  DigestScope            `json:"scope"`
	Database               *string                `json:"database"`
	Digest                 string                 `json:"digest"`
	Template               *string                `json:"template"`
	TemplateStatus         DigestTemplateStatus   `json:"template_status"`
	PresentWindows         int                    `json:"present_windows"`
	CompletionsPerSecond   []float64              `json:"completions_per_second"`
	RowsExaminedPerSecond  []float64              `json:"rows_examined_per_second"`
	RowsSentPerSecond      []float64              `json:"rows_sent_per_second"`
	RowsAffectedPerSecond  []float64              `json:"rows_affected_per_second"`
	SortRowsPerSecond      []float64              `json:"sort_rows_per_second"`
	TmpDiskTablesPerSecond []float64              `json:"tmp_disk_tables_per_second"`
	NoIndexUsedPerSecond   []float64              `json:"no_index_used_per_second"`
	ErrorsPerSecond        []float64              `json:"errors_per_second"`
	Totals                 BaselineTemplateTotals `json:"totals"`
}

type BaselineTemplateTotals struct {
	CountStar               uint64  `json:"count_star"`
	SumTimerWaitPS          *uint64 `json:"sum_timer_wait_ps"`
	SumRowsExamined         uint64  `json:"sum_rows_examined"`
	SumRowsSent             uint64  `json:"sum_rows_sent"`
	SumRowsAffected         uint64  `json:"sum_rows_affected"`
	SumSortRows             uint64  `json:"sum_sort_rows"`
	SumCreatedTmpDiskTables uint64  `json:"sum_created_tmp_disk_tables"`
	SumNoIndexUsed          uint64  `json:"sum_no_index_used"`
	SumErrors               uint64  `json:"sum_errors"`
	TotalDurationNS         int64   `json:"total_duration_ns"`
}

type BaselineTemplateWindow struct {
	ID                      string                `json:"id"`
	StartAt                 time.Time             `json:"start_at"`
	EndAt                   time.Time             `json:"end_at"`
	ActualDurationNS        int64                 `json:"actual_duration_ns"`
	ScaleTargetNS           int64                 `json:"scale_target_ns"`
	Comparable              bool                  `json:"comparable"`
	Healthy                 bool                  `json:"healthy"`
	BaselineReady           bool                  `json:"baseline_ready"`
	RelativeEvaluated       bool                  `json:"relative_evaluated"`
	Triggered               bool                  `json:"triggered"`
	SamplingTier            string                `json:"sampling_tier"`
	SamplingReason          string                `json:"sampling_reason"`
	SourceIntervalSequences []uint64              `json:"source_interval_sequences"`
	Quality                 DigestQuality         `json:"quality"`
	Templates               []DigestTemplateDelta `json:"templates"`
	CommonBucket            *DigestBucketDelta    `json:"common_bucket,omitempty"`
	BaselineID              *string               `json:"baseline_id,omitempty"`
}

const (
	BaselineSamplingNormal    = "normal"
	BaselineSamplingElevated  = "elevated"
	BaselineSamplingSustained = "sustained"
	BaselineSamplingDegraded  = "degraded"
)

type BaselineSamplingReport struct {
	Changes  []BaselineSamplingChange  `json:"changes"`
	Segments []BaselineSamplingSegment `json:"segments"`
}

type BaselineSamplingSegment struct {
	StartAt            time.Time  `json:"start_at"`
	EndAt              *time.Time `json:"end_at"`
	Tier               string     `json:"tier"`
	Reason             string     `json:"reason"`
	ResourceIntervalNS int64      `json:"resource_interval_ns"`
	DigestIntervalNS   int64      `json:"digest_interval_ns"`
	SignalIntervalNS   int64      `json:"signal_interval_ns"`
}

type BaselineTimelineEntry struct {
	Sequence      uint64    `json:"sequence"`
	At            time.Time `json:"at"`
	Kind          string    `json:"kind"`
	ObservationID string    `json:"observation_id,omitempty"`
	EventID       string    `json:"event_id,omitempty"`
	BranchID      string    `json:"branch_id,omitempty"`
	SceneID       string    `json:"scene_id,omitempty"`
	State         string    `json:"state,omitempty"`
	Source        string    `json:"source,omitempty"`
	Reason        string    `json:"reason,omitempty"`
}

type BaselineRecoveryProgress struct {
	State             string     `json:"state"`
	HealthySince      *time.Time `json:"healthy_since,omitempty"`
	HealthyDurationNS int64      `json:"healthy_duration_ns"`
	RequiredNS        int64      `json:"required_ns"`
	InterruptedAt     *time.Time `json:"interrupted_at,omitempty"`
	InterruptReason   string     `json:"interrupt_reason,omitempty"`
}

type BaselineRecovery struct {
	At                      time.Time `json:"at"`
	Scope                   string    `json:"scope"`
	EventID                 string    `json:"event_id,omitempty"`
	ObservationID           string    `json:"observation_id"`
	BranchID                string    `json:"branch_id,omitempty"`
	ContinuousValidHealthNS int64     `json:"continuous_valid_health_ns"`
	RequiredNS              int64     `json:"required_ns"`
}

type BaselineShortPeak struct {
	ObservationID string    `json:"observation_id"`
	BranchID      string    `json:"branch_id"`
	SceneID       string    `json:"scene_id"`
	StartedAt     time.Time `json:"started_at"`
	EndedAt       time.Time `json:"ended_at"`
	Confirmed     bool      `json:"confirmed"`
	Retained      bool      `json:"retained"`
}

type BaselineScene struct {
	ID                     string             `json:"id"`
	ObservationID          string             `json:"observation_id"`
	EventID                *string            `json:"event_id,omitempty"`
	TriggeredAt            time.Time          `json:"triggered_at"`
	TriggeredMonotonicNS   *int64             `json:"triggered_monotonic_ns,omitempty"`
	PreWindowStart         time.Time          `json:"pre_window_start"`
	PreWindowEnd           time.Time          `json:"pre_window_end"`
	PostWindowStart        time.Time          `json:"post_window_start"`
	PostWindowEnd          time.Time          `json:"post_window_end"`
	FrozenEvidenceIDs      []string           `json:"frozen_evidence_ids"`
	RetainedEvidenceIDs    []string           `json:"retained_evidence_ids"`
	AvailableEvidenceStart *time.Time         `json:"available_evidence_start,omitempty"`
	AvailableEvidenceEnd   *time.Time         `json:"available_evidence_end,omitempty"`
	Status                 string             `json:"status"`
	Gaps                   []BaselineSceneGap `json:"gaps"`
}

type BaselineSceneGap struct {
	Source  string    `json:"source"`
	StartAt time.Time `json:"start_at"`
	EndAt   time.Time `json:"end_at"`
	Reason  string    `json:"reason"`
}
