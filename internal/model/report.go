package model

import "time"

const (
	ReportSchemaVersion = "1"
	ReportRuleVersion   = "report-v1"
	ReportTypeDiagnosis = "diagnosis"
)

type ReportMode string

const (
	ReportModeLive       ReportMode = "live"
	ReportModeHistorical ReportMode = "historical"
)

const (
	ReportWallClockUTC     = "utc"
	ReportMonotonicHost    = "host_monotonic"
	ReportTimestampUnitNS  = "nanosecond"
	ReportTimestampUnitVal = 1
)

const (
	ReportStreamCPU         = "cpu"
	ReportStreamAttribution = "attribution"
	ReportStreamDigest      = "digest"
	ReportStreamSource      = "source"
	ReportStreamSignal      = "signal"
)

type ReportStreamState string

const (
	ReportStreamStateRecorded    ReportStreamState = "recorded"
	ReportStreamStateNotProvided ReportStreamState = "not_provided"
)

const (
	ReportBranchCPU        = "cpu"
	ReportBranchWorkload   = "workload"
	ReportBranchLock       = "lock"
	ReportBranchConnection = "connection"
)

type DiagnosisReport struct {
	SchemaVersion     string                   `json:"schema_version"`
	RuleVersion       string                   `json:"rule_version"`
	ReportType        string                   `json:"report_type"`
	Mode              ReportMode               `json:"mode"`
	InstanceID        string                   `json:"instance_id"`
	CaptureGeneration string                   `json:"capture_generation"`
	InputRules        ReportInputRules         `json:"input_rules"`
	Time              ReportTime               `json:"time"`
	Quality           ReportQuality            `json:"quality"`
	Baseline          ReportBaseline           `json:"baseline"`
	Resources         ReportResources          `json:"resources"`
	Branches          []ReportBranch           `json:"branches"`
	Roles             ReportRoles              `json:"roles"`
	Ranking           RankingReplayReport      `json:"ranking"`
	Sources           *SourceReplayReport      `json:"sources"`
	Signals           []BaselineSignalSnapshot `json:"signals"`
	Events            ReportEvents             `json:"events"`
	Evidence          DiagnosisEvidenceSet     `json:"evidence"`
	Unknowns          ReportUnknowns           `json:"unknowns"`
}

type ReportInputRules struct {
	CPU         string `json:"cpu"`
	Attribution string `json:"attribution"`
	Digest      string `json:"digest"`
	Source      string `json:"source"`
	Signal      string `json:"signal"`
	Baseline    string `json:"baseline"`
	Ranking     string `json:"ranking"`
	Diagnosis   string `json:"diagnosis"`
}

type ReportTime struct {
	WallClock            string                 `json:"wall_clock"`
	MonotonicClock       string                 `json:"monotonic_clock"`
	TimestampUnit        string                 `json:"timestamp_unit"`
	TimestampPrecisionNS int64                  `json:"timestamp_precision_ns"`
	EarliestCapturedAt   *time.Time             `json:"earliest_captured_at,omitempty"`
	LatestCapturedAt     *time.Time             `json:"latest_captured_at,omitempty"`
	MonotonicStartNS     *int64                 `json:"monotonic_start_ns,omitempty"`
	MonotonicEndNS       *int64                 `json:"monotonic_end_ns,omitempty"`
	Streams              []ReportStreamTime     `json:"streams"`
	Windows              []ReportTimeWindow     `json:"windows"`
	MonotonicRanges      []ReportMonotonicRange `json:"monotonic_ranges"`
	BranchTimings        []ReportBranchTiming   `json:"branch_timings"`
}

type ReportStreamTime struct {
	Stream                   string            `json:"stream"`
	State                    ReportStreamState `json:"state"`
	RequestedIntervalNS      *int64            `json:"requested_interval_ns,omitempty"`
	SampleCount              int               `json:"sample_count"`
	EarliestCapturedAt       *time.Time        `json:"earliest_captured_at,omitempty"`
	LatestCapturedAt         *time.Time        `json:"latest_captured_at,omitempty"`
	FirstObservedMonotonicNS *int64            `json:"first_observed_monotonic_ns,omitempty"`
	LastObservedMonotonicNS  *int64            `json:"last_observed_monotonic_ns,omitempty"`
	ActualIntervalMinNS      *int64            `json:"actual_interval_min_ns,omitempty"`
	ActualIntervalMaxNS      *int64            `json:"actual_interval_max_ns,omitempty"`
}

type ReportTimeWindow struct {
	SceneID              string     `json:"scene_id"`
	ObservationID        string     `json:"observation_id"`
	EventID              *string    `json:"event_id,omitempty"`
	TriggeredAt          time.Time  `json:"triggered_at"`
	TriggeredMonotonicNS *int64     `json:"triggered_monotonic_ns,omitempty"`
	PreWindowStart       time.Time  `json:"pre_window_start"`
	PreWindowEnd         time.Time  `json:"pre_window_end"`
	PostWindowStart      time.Time  `json:"post_window_start"`
	PostWindowEnd        time.Time  `json:"post_window_end"`
	ObservationStartedAt *time.Time `json:"observation_started_at,omitempty"`
	ObservationEndedAt   *time.Time `json:"observation_ended_at,omitempty"`
	EventStartedAt       *time.Time `json:"event_started_at,omitempty"`
	EventConfirmedAt     *time.Time `json:"event_confirmed_at,omitempty"`
	EventRecoveredAt     *time.Time `json:"event_recovered_at,omitempty"`
}

type ReportMonotonicRange struct {
	Kind             string `json:"kind"`
	ID               string `json:"id"`
	StartMonotonicNS int64  `json:"start_monotonic_ns"`
	EndMonotonicNS   int64  `json:"end_monotonic_ns"`
}

type ReportBranchTiming struct {
	BranchID        string `json:"branch_id"`
	StartedMonoNS   *int64 `json:"started_monotonic_ns,omitempty"`
	ConfirmedMonoNS *int64 `json:"confirmed_monotonic_ns,omitempty"`
	EndedMonoNS     *int64 `json:"ended_monotonic_ns,omitempty"`
	RecoveredMonoNS *int64 `json:"recovered_monotonic_ns,omitempty"`
}

type ReportQuality struct {
	Status  QualityStatus         `json:"status"`
	Flags   []string              `json:"flags"`
	Missing []string              `json:"missing"`
	Streams []ReportStreamQuality `json:"streams"`
}

type ReportStreamQuality struct {
	Stream  string            `json:"stream"`
	State   ReportStreamState `json:"state"`
	Status  QualityStatus     `json:"status"`
	Flags   []string          `json:"flags"`
	Missing []string          `json:"missing"`
}

type ReportBaseline struct {
	ComparableWindowNS int64                    `json:"comparable_window_ns"`
	Sampling           BaselineSamplingReport   `json:"sampling"`
	Snapshots          []BaselineSnapshot       `json:"snapshots"`
	TemplateWindows    []BaselineTemplateWindow `json:"template_windows"`
	Scenes             []BaselineScene          `json:"scenes"`
}

type ReportResources struct {
	CPUIntervals         []BaselineCPUInterval        `json:"cpu_intervals"`
	AttributionIntervals []AttributionIntervalReport  `json:"attribution_intervals"`
	AttributionRounds    []AttributionRoundReport     `json:"attribution_rounds"`
	Executions           []ExecutionAttributionReport `json:"executions"`
}

type ReportBranch struct {
	Branch            string                 `json:"branch"`
	CandidateGroups   []ReportCandidateGroup `json:"candidate_groups"`
	SignalSnapshotIDs []string               `json:"signal_snapshot_ids"`
	Missing           []string               `json:"missing"`
}

type ReportCandidateGroup struct {
	ID                string             `json:"id"`
	Metric            string             `json:"metric,omitempty"`
	Candidates        []RankingCandidate `json:"candidates"`
	BoundaryTies      []RankingCandidate `json:"boundary_ties"`
	OmittedCandidates int                `json:"omitted_candidates"`
}

type ReportRoles struct {
	PressureSources []DiagnosisAssessment `json:"pressure_sources"`
	AffectedParties []DiagnosisAssessment `json:"affected_parties"`
	Amplifiers      []DiagnosisAssessment `json:"amplifiers"`
	Unknown         []DiagnosisAssessment `json:"unknown"`
}

type ReportEvents struct {
	Observations    []BaselineObservation      `json:"observations"`
	Events          []BaselineEvent            `json:"events"`
	Branches        []BaselineBranch           `json:"branches"`
	Recoveries      []BaselineRecovery         `json:"recoveries"`
	ShortPeaks      []BaselineShortPeak        `json:"short_peaks"`
	Timeline        []BaselineTimelineEntry    `json:"timeline"`
	DiagnosisEvents []DiagnosisEventAssessment `json:"diagnosis_events"`
}

type ReportUnknowns struct {
	NotProvidedStreams   []string                        `json:"not_provided_streams"`
	RankingCandidates    []ReportUnknownRankingCandidate `json:"ranking_candidates"`
	DiagnosisAssessments []DiagnosisAssessment           `json:"diagnosis_assessments"`
}

type ReportUnknownRankingCandidate struct {
	Group     string           `json:"group"`
	Metric    string           `json:"metric,omitempty"`
	Candidate RankingCandidate `json:"candidate"`
}
