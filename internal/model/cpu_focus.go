package model

import "time"

const (
	CPUFocusSchemaVersion = "loadmon.cpu_focus.v1"
	CPUFocusRuleVersion   = "cpu-focus-v1"
)

const (
	CPUFocusGroupCurrent = "current_sustained_execution_cpu"
	CPUFocusGroupEvent   = "event_sustained_execution_cpu"
)

const (
	CPUFocusReasonCPUUnavailable = "cpu_observation_missing"
	CPUFocusReasonUnavailable    = "cpu_focus_unavailable"
)

const (
	CPUFocusFactSustainedExecution = "sustained_execution_cpu_observed"
	CPUFocusFactBackgroundCPU      = "background_cpu_observed"
	CPUFocusFactCollectorCPU       = "collector_cpu_observed"
	CPUFocusFactUnattributedCPU    = "unattributed_cpu_observed"
	CPUFocusFactHostOtherProcess   = "host_other_processes_observed"
	CPUFocusFactCgroupThrottling   = "cgroup_throttling_observed"

	CPUFocusInferenceHostCompetition = "host_other_processes_may_compete"

	CPUFocusCounterAccountingMismatch = "accounting_mismatch_observed"

	CPUFocusLimitHostCompetitionUnproven = "host_competition_without_queue_evidence"
	CPUFocusLimitCgroupQuotaCeiling      = "cgroup_quota_is_ceiling_not_guarantee"
	CPUFocusLimitBackgroundNotSQL        = "background_cpu_not_foreground_sql"
	CPUFocusLimitUnattributedRetained    = "unmatched_cpu_remains_unattributed"
	CPUFocusLimitMappingGap              = "mapping_gap_prevents_execution_attribution"
	CPUFocusLimitNestedAmbiguity         = "nested_ambiguity_prevents_attribution"
	CPUFocusLimitAccountingMismatch      = "accounting_mismatch_pauses_unattributed_and_ratio"
	CPUFocusLimitCapacityUntrusted       = "capacity_untrusted_utilization_unavailable"
	CPUFocusLimitExecutionChanged        = "event_or_thread_change_prevents_attribution"
)

type CPUFocus struct {
	SchemaVersion     string                     `json:"schema_version"`
	RuleVersion       string                     `json:"rule_version"`
	InstanceID        string                     `json:"instance_id"`
	CaptureGeneration string                     `json:"capture_generation"`
	Quality           CPUFocusQuality            `json:"quality"`
	Event             *CPUFocusFrame             `json:"event,omitempty"`
	Current           *CPUFocusFrame             `json:"current,omitempty"`
	CandidateGroups   []CPUFocusCandidateGroup   `json:"candidate_groups"`
	UnknownCandidates []CPUFocusUnknownCandidate `json:"unknown_candidates"`
}

type CPUFocusQuality struct {
	Status      QualityStatus       `json:"status"`
	Flags       []string            `json:"flags"`
	Missing     []string            `json:"missing"`
	CPU         ReportStreamQuality `json:"cpu"`
	Attribution ReportStreamQuality `json:"attribution"`
}

type CPUFocusFrame struct {
	ID          string                     `json:"id,omitempty"`
	StartAt     time.Time                  `json:"start_at"`
	EndAt       time.Time                  `json:"end_at"`
	CPU         *CPUFocusEnvironment       `json:"cpu,omitempty"`
	Attribution *AttributionIntervalReport `json:"attribution,omitempty"`
	Quality     CPUFocusFrameQuality       `json:"quality"`
	Findings    CPUFocusFindings           `json:"findings"`
}

type CPUFocusFrameQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
}

type CPUFocusEnvironment struct {
	IntervalID        string           `json:"interval_id,omitempty"`
	StartAt           time.Time        `json:"start_at"`
	EndAt             time.Time        `json:"end_at"`
	Host              HostCPUResult    `json:"host"`
	MySQL             MySQLCPUResult   `json:"mysql"`
	Capacity          CapacityResult   `json:"capacity"`
	Throttling        ThrottlingResult `json:"throttling"`
	BaselineReady     bool             `json:"baseline_ready"`
	RelativeEvaluated bool             `json:"relative_evaluated"`
	Triggered         bool             `json:"triggered"`
	Quality           CPUQuality       `json:"quality"`
}

type CPUFocusFindings struct {
	Facts           []CPUFocusFinding `json:"facts"`
	Inferences      []CPUFocusFinding `json:"inferences"`
	Counterevidence []CPUFocusFinding `json:"counterevidence"`
	Limitations     []string          `json:"limitations"`
}

type CPUFocusFinding struct {
	Code       string   `json:"code"`
	Cores      *float64 `json:"cores,omitempty"`
	Count      *uint64  `json:"count,omitempty"`
	DurationNS *uint64  `json:"duration_ns,omitempty"`
	WindowID   string   `json:"window_id,omitempty"`
}

type CPUFocusCandidateGroup struct {
	ID                string              `json:"id"`
	Metric            string              `json:"metric"`
	Candidates        []CPUFocusCandidate `json:"candidates"`
	OmittedCandidates int                 `json:"omitted_candidates"`
	Missing           []string            `json:"missing"`
}

type CPUFocusCandidate struct {
	Template                RankingTemplateIdentity `json:"template"`
	Metric                  string                  `json:"metric,omitempty"`
	EvidenceLevel           string                  `json:"evidence_level"`
	Rank                    int                     `json:"rank"`
	InTopThree              bool                    `json:"in_top_three"`
	Tied                    bool                    `json:"tied"`
	TieGroup                string                  `json:"tie_group,omitempty"`
	TieSize                 int                     `json:"tie_size"`
	CrossesTopThreeBoundary bool                    `json:"crosses_top_three_boundary"`
	CurrentValue            *float64                `json:"current_value,omitempty"`
	Role                    string                  `json:"role,omitempty"`
	Confidence              string                  `json:"confidence,omitempty"`
	AssessmentID            string                  `json:"assessment_id,omitempty"`
	AssessmentMetric        string                  `json:"assessment_metric,omitempty"`
	AssessmentValue         *float64                `json:"assessment_value,omitempty"`
	Evidence                DiagnosisEvidenceSet    `json:"evidence"`
	ReasonCodes             []string                `json:"reason_codes"`
	Missing                 []string                `json:"missing"`
}

type CPUFocusUnknownCandidate struct {
	Group     string            `json:"group"`
	Metric    string            `json:"metric,omitempty"`
	Candidate CPUFocusCandidate `json:"candidate"`
}
