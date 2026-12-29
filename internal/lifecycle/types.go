package lifecycle

import (
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

const (
	SchemaVersion = "loadmon.lifecycle.v1"
	RuleVersion   = "lifecycle-v1"
)

const (
	NotificationIntentStarted   = "started"
	NotificationIntentRecovered = "recovered"

	DefaultNotificationMaxDelay = 2 * time.Minute
)

type Input struct {
	InstanceID             string
	TargetDatabase         string
	Batches                []Batch
	PreviousEvents         []PreviousEvent
	NotificationReceivedAt time.Time
}

type PreviousEvent struct {
	ID               string
	State            string
	StartedAt        time.Time
	ConfirmedAt      time.Time
	RecoveredAt      *time.Time
	SupportKeys      []string
	HasStartedIntent bool
}

type Batch struct {
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	Quality           protocol.Quality
	Observations      *protocol.Observations
}

type Result struct {
	SchemaVersion       string                        `json:"schema_version"`
	RuleVersion         string                        `json:"rule_version"`
	InstanceID          string                        `json:"instance_id"`
	Current             CurrentState                  `json:"current"`
	Events              []Event                       `json:"events"`
	Observations        []ObservationRecord           `json:"observations"`
	Windows             []model.EventWindow           `json:"windows"`
	Timeline            []model.BaselineTimelineEntry `json:"timeline"`
	NotificationIntents []NotificationIntent          `json:"notification_intents"`
}

type CurrentState struct {
	InstanceID               string      `json:"instance_id"`
	State                    string      `json:"state"`
	ObservedAt               *time.Time  `json:"observed_at,omitempty"`
	MonotonicNS              *int64      `json:"monotonic_ns,omitempty"`
	CPU                      CPUReading  `json:"cpu"`
	Application              *AppReading `json:"application,omitempty"`
	ActiveEventID            *string     `json:"active_event_id,omitempty"`
	LatestEventID            *string     `json:"latest_event_id,omitempty"`
	UnconfirmedObservationID *string     `json:"unconfirmed_observation_id,omitempty"`
}

type AppReading struct {
	AttemptedAt    *time.Time        `json:"attempted_at,omitempty"`
	Application    string            `json:"application,omitempty"`
	TargetDatabase string            `json:"target_database,omitempty"`
	Enabled        bool              `json:"enabled"`
	Status         string            `json:"status,omitempty"`
	Freshness      string            `json:"freshness,omitempty"`
	LastSuccessAt  *time.Time        `json:"last_success_at,omitempty"`
	Generation     string            `json:"generation,omitempty"`
	BindingStatus  string            `json:"binding_status,omitempty"`
	Groups         *AppGroupsReading `json:"groups,omitempty"`
	Pools          []AppPoolReading  `json:"pools"`
	Tomcat         *AppTomcatReading `json:"tomcat,omitempty"`
	JVM            *AppJVMReading    `json:"jvm,omitempty"`
	HTTP           *AppHTTPReading   `json:"http,omitempty"`
	Missing        []string          `json:"missing,omitempty"`
}

type AppGroupsReading struct {
	HikariCP AppGroupReading `json:"hikaricp"`
	Tomcat   AppGroupReading `json:"tomcat"`
	JVM      AppGroupReading `json:"jvm"`
	HTTP     AppGroupReading `json:"http"`
}

type AppGroupReading struct {
	Status        string     `json:"status"`
	Freshness     string     `json:"freshness"`
	LastSuccessAt *time.Time `json:"last_success_at,omitempty"`
}

type AppPoolReading struct {
	Alias                 string   `json:"alias"`
	TargetDatabase        string   `json:"target_database"`
	Mapping               string   `json:"mapping"`
	Status                string   `json:"status"`
	BindingStatus         string   `json:"binding_status"`
	Active                *float64 `json:"active,omitempty"`
	Idle                  *float64 `json:"idle,omitempty"`
	Max                   *float64 `json:"max,omitempty"`
	Pending               *float64 `json:"pending,omitempty"`
	TimeoutTotal          *float64 `json:"timeout_total,omitempty"`
	AcquireCount          *float64 `json:"acquire_count,omitempty"`
	AcquireSeconds        *float64 `json:"acquire_seconds,omitempty"`
	UsageCount            *float64 `json:"usage_count,omitempty"`
	UsageSeconds          *float64 `json:"usage_seconds,omitempty"`
	AcquireAverageSeconds *float64 `json:"acquire_average_seconds,omitempty"`
	UsageAverageSeconds   *float64 `json:"usage_average_seconds,omitempty"`
}

type AppTomcatReading struct {
	BusyThreads *float64 `json:"busy_threads,omitempty"`
	MaxThreads  *float64 `json:"max_threads,omitempty"`
	Scope       string   `json:"scope,omitempty"`
	Utilization *float64 `json:"utilization,omitempty"`
}

type AppJVMReading struct {
	StartTimeSeconds *float64 `json:"start_time_seconds,omitempty"`
	CPUUsage         *float64 `json:"cpu_usage,omitempty"`
	HeapUsedBytes    *float64 `json:"heap_used_bytes,omitempty"`
	GCPauseCount     *float64 `json:"gc_pause_count,omitempty"`
	GCPauseSeconds   *float64 `json:"gc_pause_seconds,omitempty"`
}

type AppHTTPReading struct {
	CompletedCount        *float64 `json:"completed_count,omitempty"`
	DurationSeconds       *float64 `json:"duration_seconds,omitempty"`
	Error5xxCount         *float64 `json:"error_5xx_count,omitempty"`
	Scope                 string   `json:"scope,omitempty"`
	WindowCompleted       *float64 `json:"window_completed,omitempty"`
	WindowDurationSeconds *float64 `json:"window_duration_seconds,omitempty"`
	WindowError5xx        *float64 `json:"window_error_5xx,omitempty"`
	AverageLatencySeconds *float64 `json:"average_latency_seconds,omitempty"`
	Error5xxRate          *float64 `json:"error_5xx_rate,omitempty"`
	BaselineReady         bool     `json:"baseline_ready"`
	BaselineWindows       int      `json:"baseline_windows"`
	DecisionReady         bool     `json:"decision_ready"`
	Significant           bool     `json:"significant"`
	Missing               []string `json:"missing,omitempty"`
}

type CPUReading struct {
	ObservedAt         *time.Time               `json:"observed_at,omitempty"`
	MySQLCores         *float64                 `json:"mysql_cores,omitempty"`
	LogicalCPUs        *int                     `json:"logical_cpus,omitempty"`
	EffectiveCores     *float64                 `json:"effective_cores,omitempty"`
	CapacityConfidence model.CapacityConfidence `json:"capacity_confidence"`
	CapacityTrusted    bool                     `json:"capacity_trusted"`
	MySQLUtilization   *float64                 `json:"mysql_utilization,omitempty"`
	Quality            model.CPUQuality         `json:"quality"`
	Missing            []string                 `json:"missing"`
}

type Event struct {
	ID                string                        `json:"id"`
	InstanceID        string                        `json:"instance_id"`
	State             string                        `json:"state"`
	Confirmed         bool                          `json:"confirmed"`
	Symptom           string                        `json:"symptom"`
	StartedAt         time.Time                     `json:"started_at"`
	ConfirmedAt       time.Time                     `json:"confirmed_at"`
	RecoveredAt       *time.Time                    `json:"recovered_at,omitempty"`
	CaptureGeneration string                        `json:"capture_generation"`
	ObservationID     string                        `json:"observation_id"`
	SceneID           string                        `json:"scene_id"`
	BranchIDs         []string                      `json:"branch_ids"`
	Branches          []Branch                      `json:"branches"`
	History           EventHistory                  `json:"history"`
	Timeline          []model.BaselineTimelineEntry `json:"timeline"`
	SupportKeys       []string                      `json:"-"`
}

type EventHistory struct {
	CPU         CPUHistory                 `json:"cpu"`
	CPUFocus    *model.CPUFocus            `json:"cpu_focus,omitempty"`
	Lock        *LockHistory               `json:"lock,omitempty"`
	Connection  *ConnectionHistory         `json:"connection,omitempty"`
	IO          *IOHistory                 `json:"io,omitempty"`
	Application *AppEventHistory           `json:"application,omitempty"`
	Joint       *model.JointAssessment     `json:"joint,omitempty"`
	Roles       model.ReportRoles          `json:"roles"`
	Evidence    model.DiagnosisEvidenceSet `json:"evidence"`
	Unknowns    model.ReportUnknowns       `json:"unknowns"`
	Quality     model.ReportQuality        `json:"quality"`
	SQLWorkload model.SQLWorkloadSnapshot  `json:"sql_workload"`
	Sources     *model.SourceReplayReport  `json:"sources,omitempty"`
}

type LockHistory struct {
	Selected     *model.SignalLockSnapshot `json:"selected,omitempty"`
	Trigger      *model.SignalLockSnapshot `json:"trigger,omitempty"`
	Confirmation *model.SignalLockSnapshot `json:"confirmation,omitempty"`
	Latest       *model.SignalLockSnapshot `json:"latest,omitempty"`
	Missing      []string                  `json:"missing"`
}

type ConnectionHistory struct {
	Selected     *model.SignalConnectionSnapshot `json:"selected,omitempty"`
	Trigger      *model.SignalConnectionSnapshot `json:"trigger,omitempty"`
	Confirmation *model.SignalConnectionSnapshot `json:"confirmation,omitempty"`
	Latest       *model.SignalConnectionSnapshot `json:"latest,omitempty"`
	Missing      []string                        `json:"missing"`
}

type IOHistory struct {
	Selected     *model.SignalIOSnapshot `json:"selected,omitempty"`
	Trigger      *model.SignalIOSnapshot `json:"trigger,omitempty"`
	Confirmation *model.SignalIOSnapshot `json:"confirmation,omitempty"`
	Latest       *model.SignalIOSnapshot `json:"latest,omitempty"`
	Missing      []string                `json:"missing"`
}

type AppEventHistory struct {
	Reading     *AppReading `json:"reading,omitempty"`
	Cause       string      `json:"cause"`
	ReasonCodes []string    `json:"reason_codes"`
}

type CPUHistory struct {
	Trigger      *CPUReading `json:"trigger,omitempty"`
	Confirmation *CPUReading `json:"confirmation,omitempty"`
}

type Branch struct {
	ID            string                         `json:"id"`
	Kind          string                         `json:"kind"`
	Key           string                         `json:"key"`
	Status        string                         `json:"status"`
	ObservationID string                         `json:"observation_id"`
	StartedAt     time.Time                      `json:"started_at"`
	ConfirmedAt   *time.Time                     `json:"confirmed_at,omitempty"`
	EndedAt       *time.Time                     `json:"ended_at,omitempty"`
	RecoveredAt   *time.Time                     `json:"recovered_at,omitempty"`
	Evidence      []model.BaselineEvidenceItem   `json:"evidence"`
	Missing       []string                       `json:"missing"`
	Recovery      model.BaselineRecoveryProgress `json:"recovery"`
}

type ObservationRecord struct {
	ID                     string                          `json:"id"`
	SceneID                string                          `json:"scene_id"`
	InstanceID             string                          `json:"instance_id"`
	EventID                *string                         `json:"event_id,omitempty"`
	State                  string                          `json:"state"`
	StartedAt              time.Time                       `json:"started_at"`
	ConfirmedAt            *time.Time                      `json:"confirmed_at,omitempty"`
	EndedAt                *time.Time                      `json:"ended_at,omitempty"`
	TriggeredAt            time.Time                       `json:"triggered_at"`
	TriggeredMonotonicNS   *int64                          `json:"triggered_monotonic_ns,omitempty"`
	PreWindowStart         time.Time                       `json:"pre_window_start"`
	PreWindowEnd           time.Time                       `json:"pre_window_end"`
	PostWindowStart        time.Time                       `json:"post_window_start"`
	PostWindowEnd          time.Time                       `json:"post_window_end"`
	FrozenEvidenceIDs      []string                        `json:"frozen_evidence_ids"`
	RetainedEvidenceIDs    []string                        `json:"retained_evidence_ids"`
	AvailableEvidenceStart *time.Time                      `json:"available_evidence_start,omitempty"`
	AvailableEvidenceEnd   *time.Time                      `json:"available_evidence_end,omitempty"`
	Gaps                   []model.BaselineSceneGap        `json:"gaps"`
	Timeline               []model.BaselineTimelineEntry   `json:"timeline"`
	Lock                   *model.SignalLockSnapshot       `json:"lock,omitempty"`
	Connection             *model.SignalConnectionSnapshot `json:"connection,omitempty"`
	IO                     *model.SignalIOSnapshot         `json:"io,omitempty"`
}

type NotificationIntent struct {
	EventID    string    `json:"event_id"`
	InstanceID string    `json:"instance_id"`
	Kind       string    `json:"kind"`
	ObservedAt time.Time `json:"observed_at"`
}

type EventSummary struct {
	ID                string      `json:"id"`
	InstanceID        string      `json:"instance_id"`
	State             string      `json:"state"`
	Confirmed         bool        `json:"confirmed"`
	Symptom           string      `json:"symptom"`
	StartedAt         time.Time   `json:"started_at"`
	ConfirmedAt       time.Time   `json:"confirmed_at"`
	RecoveredAt       *time.Time  `json:"recovered_at,omitempty"`
	CaptureGeneration string      `json:"capture_generation"`
	ObservationID     string      `json:"observation_id"`
	SceneID           string      `json:"scene_id"`
	ConfirmationCPU   *CPUReading `json:"confirmation_cpu,omitempty"`
	CandidateCount    int         `json:"candidate_count"`
	MissingCount      int         `json:"missing_count"`
}

func SummarizeEvent(event Event) EventSummary {
	roles := event.History.Roles
	return EventSummary{
		ID:                event.ID,
		InstanceID:        event.InstanceID,
		State:             event.State,
		Confirmed:         event.Confirmed,
		Symptom:           event.Symptom,
		StartedAt:         event.StartedAt.UTC(),
		ConfirmedAt:       event.ConfirmedAt.UTC(),
		RecoveredAt:       cloneTimePointer(event.RecoveredAt),
		CaptureGeneration: event.CaptureGeneration,
		ObservationID:     event.ObservationID,
		SceneID:           event.SceneID,
		ConfirmationCPU:   event.History.CPU.Confirmation,
		CandidateCount: len(roles.PressureSources) +
			len(roles.AffectedParties) +
			len(roles.Amplifiers) +
			len(roles.Unknown),
		MissingCount: len(event.History.Evidence.Missing),
	}
}
