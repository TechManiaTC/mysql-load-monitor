package model

import "time"

const (
	DiagnosisSchemaVersion = "1"
	DiagnosisRuleVersion   = "diagnosis-v1"
)

const (
	DiagnosisFactLockEventIndependentOfCPU       = "lock_event_independent_of_cpu"
	DiagnosisFactConnectionEventIndependentOfCPU = "connection_event_independent_of_cpu"
	DiagnosisFactIOEventIndependentOfCPU         = "io_event_independent_of_cpu"
	DiagnosisFactSustainedExecutionCPU           = "sustained_execution_cpu"
	DiagnosisFactDirectExecutionCPU              = "direct_execution_cpu"
	DiagnosisFactWaitingExecutionExcluded        = "waiting_execution_excluded"
	DiagnosisFactStableWorkload                  = "stable_workload_observed"
	DiagnosisFactDurationIncreased               = "average_duration_increased"
	DiagnosisFactDurationObserved                = "average_duration_observed"
	DiagnosisFactEarlierPressureSource           = "earlier_pressure_source_observed"
	DiagnosisFactQueueEvidence                   = "queue_evidence_observed"
	DiagnosisFactWorkloadGrowth                  = "workload_growth_observed"
	DiagnosisFactRecoveryWorkloadReturned        = "recovery_workload_returned_to_baseline"
	DiagnosisCounterevidenceRecoveryWorkloadHigh = "recovery_workload_remains_high"
	DiagnosisCounterevidenceCPUWindowDisjoint    = "candidate_and_cpu_windows_disjoint"
	DiagnosisCounterevidenceCommonCoMovement     = "multiple_templates_move_together"
)

const (
	DiagnosisRolePressureSource = "pressure_source"
	DiagnosisRoleAffectedParty  = "affected_party"
	DiagnosisRoleAmplifier      = "amplifier"
	DiagnosisRoleUnknown        = "unknown"
)

const (
	DiagnosisConfidenceHigh    = "high"
	DiagnosisConfidenceMedium  = "medium"
	DiagnosisConfidenceLow     = "low"
	DiagnosisConfidenceUnknown = "unknown"
)

const (
	DiagnosisReasonWaitingExecutionExcluded   = "waiting_execution_excluded"
	DiagnosisReasonStableDuration             = "stable_workload_duration_increased"
	DiagnosisReasonEarlierPressure            = "earlier_pressure_source_observed"
	DiagnosisReasonQueueEvidence              = "queue_evidence_observed"
	DiagnosisReasonOnlyDurationIncreased      = "only_duration_increased"
	DiagnosisReasonEarlierPressureUnavailable = "earlier_pressure_source_unavailable"
	DiagnosisReasonQueueUnavailable           = "queue_evidence_unavailable"
	DiagnosisReasonTemporalOrderOverlap       = "temporal_order_overlap"
	DiagnosisReasonPriorValueUnavailable      = "prior_value_unavailable"
	DiagnosisReasonTemporalOrderUnavailable   = "temporal_order_unavailable"
	DiagnosisReasonTimeRangeUnavailable       = "monotonic_time_range_unavailable"
	DiagnosisReasonWorkloadGrowthCandidate    = "workload_growth_candidate"
	DiagnosisReasonPostOverloadAmplifier      = "post_overload_workload_growth_amplifier"
	DiagnosisReasonIndistinguishable          = "indistinguishable_candidates"
	DiagnosisReasonRecoveryWorkloadFell       = "recovery_workload_fell_with_resource"
	DiagnosisReasonRecoveryWorkloadHigh       = "recovery_workload_remained_high"
	DiagnosisReasonRecoveryAssociation        = "event_recovery_association_unavailable"
	DiagnosisReasonCPUWindowDisjoint          = "candidate_and_cpu_windows_disjoint"
	DiagnosisReasonCommonCoMovement           = "multiple_templates_common_co_movement"
)

const (
	DiagnosisMetricAverageDurationMS = "average_duration_ms"
)

const (
	DiagnosisInferenceAfterExistingOverload    = "workload_growth_after_existing_overload"
	DiagnosisInferenceRecoveryWorkloadFollowed = "workload_fell_with_resource_recovery"
)

type DiagnosisReplayRecord struct {
	SchemaVersion     string               `json:"schema_version"`
	RuleVersion       string               `json:"rule_version"`
	InstanceID        string               `json:"instance_id"`
	CaptureGeneration string               `json:"capture_generation"`
	Baseline          BaselineReplayRecord `json:"baseline"`
	Source            *SourceReplayRecord  `json:"source,omitempty"`
}

type DiagnosisReplayReport struct {
	SchemaVersion     string                     `json:"schema_version"`
	RuleVersion       string                     `json:"rule_version"`
	InstanceID        string                     `json:"instance_id"`
	CaptureGeneration string                     `json:"capture_generation"`
	Events            []DiagnosisEventAssessment `json:"events"`
	Assessments       []DiagnosisAssessment      `json:"assessments"`
}

type DiagnosisEvidenceSet struct {
	Facts           []DiagnosisEvidenceItem `json:"facts"`
	Inferences      []DiagnosisEvidenceItem `json:"inferences"`
	Counterevidence []DiagnosisEvidenceItem `json:"counterevidence"`
	Missing         []string                `json:"missing"`
}

type DiagnosisEvidenceItem struct {
	Code        string                   `json:"code"`
	Metric      string                   `json:"metric,omitempty"`
	Value       *float64                 `json:"value,omitempty"`
	WindowID    string                   `json:"window_id,omitempty"`
	EventID     string                   `json:"event_id,omitempty"`
	BranchID    string                   `json:"branch_id,omitempty"`
	ExecutionID string                   `json:"execution_id,omitempty"`
	Template    *RankingTemplateIdentity `json:"template,omitempty"`
}

type DiagnosisEventAssessment struct {
	EventID           string               `json:"event_id"`
	State             string               `json:"state"`
	StartedAt         time.Time            `json:"started_at"`
	ConfirmedAt       time.Time            `json:"confirmed_at"`
	RecoveredAt       *time.Time           `json:"recovered_at,omitempty"`
	BranchIDs         []string             `json:"branch_ids"`
	SignalSnapshotIDs []string             `json:"signal_snapshot_ids"`
	IndependentOfCPU  bool                 `json:"independent_of_cpu"`
	AssessmentIDs     []string             `json:"assessment_ids"`
	Evidence          DiagnosisEvidenceSet `json:"evidence"`
}

type DiagnosisAssessment struct {
	ID                      string                  `json:"id"`
	Template                RankingTemplateIdentity `json:"template"`
	Role                    string                  `json:"role"`
	Confidence              string                  `json:"confidence"`
	Metric                  string                  `json:"metric,omitempty"`
	Value                   *float64                `json:"value,omitempty"`
	Rank                    int                     `json:"rank,omitempty"`
	InTopThree              bool                    `json:"in_top_three"`
	Tied                    bool                    `json:"tied"`
	TieGroup                string                  `json:"tie_group,omitempty"`
	TieSize                 int                     `json:"tie_size"`
	CrossesTopThreeBoundary bool                    `json:"crosses_top_three_boundary"`
	Source                  *SourceTemplateReport   `json:"source,omitempty"`
	Evidence                DiagnosisEvidenceSet    `json:"evidence"`
	ReasonCodes             []string                `json:"reason_codes"`
}
