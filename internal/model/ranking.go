package model

import "time"

const (
	RankingSchemaVersion = "1"
	RankingRuleVersion   = "ranking-v1"
)

const (
	RankingEvidenceHigh    = "high"
	RankingEvidenceMedium  = "medium"
	RankingEvidenceLow     = "low"
	RankingEvidenceUnknown = "unknown"
)

const (
	RankingMetricCompletions  = "completion_frequency"
	RankingMetricRowsExamined = "rows_examined_per_second"
	RankingMetricRowsSent     = "rows_sent_per_second"
	RankingMetricRowsAffected = "rows_affected_per_second"
	RankingMetricSortRows     = "sort_rows_per_second"
	RankingMetricTmpDisk      = "tmp_disk_tables_per_second"
	RankingMetricNoIndex      = "no_index_used_per_second"
	RankingMetricErrors       = "errors_per_second"
	RankingMetricCPUCores     = "attributed_execution_cpu_cores"
)

const (
	RankingReasonMissingBaseline         = "healthy_baseline_unavailable"
	RankingReasonRelativeUnavailable     = "relative_share_unavailable"
	RankingReasonDenominatorTruncated    = "workload_denominator_incomplete"
	RankingReasonDigestUnavailable       = "digest_template_window_unavailable"
	RankingReasonAttributionUnavailable  = "attribution_interval_unavailable"
	RankingReasonBusySupportUnavailable  = "busy_thread_evidence_unavailable"
	RankingReasonBusySupportInsufficient = "busy_thread_support_insufficient"
	RankingReasonCommonQueryColdThreads  = "common_query_on_cold_threads"
	RankingReasonAttributionGap          = "attribution_mapping_or_time_gap"
	RankingReasonDigestGap               = "digest_time_gap"
	RankingReasonIndistinguishable       = "indistinguishable_candidates"
)

type RankingReplayRecord struct {
	SchemaVersion     string               `json:"schema_version"`
	RuleVersion       string               `json:"rule_version"`
	InstanceID        string               `json:"instance_id"`
	CaptureGeneration string               `json:"capture_generation"`
	Baseline          BaselineReplayRecord `json:"baseline"`
}

type RankingReplayReport struct {
	SchemaVersion     string                    `json:"schema_version"`
	RuleVersion       string                    `json:"rule_version"`
	InstanceID        string                    `json:"instance_id"`
	CaptureGeneration string                    `json:"capture_generation"`
	Incomplete        bool                      `json:"incomplete"`
	Quality           RankingQuality            `json:"quality"`
	Current           RankingCurrentConsumption `json:"current_consumption"`
	NewWork           RankingNewWork            `json:"new_work"`
}

type RankingQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
}

type RankingCurrentConsumption struct {
	SustainedExecutionCPU RankingCandidateList  `json:"sustained_execution_cpu"`
	CompletedWorkload     []RankingWorkloadList `json:"completed_workload"`
}

type RankingCandidateList struct {
	Metric     string             `json:"metric"`
	Candidates []RankingCandidate `json:"candidates"`
}

type RankingWorkloadList struct {
	Metric     string             `json:"metric"`
	Candidates []RankingCandidate `json:"candidates"`
}

type RankingNewWork struct {
	Candidates             []RankingCandidate `json:"candidates"`
	ZeroDenominatorMetrics []string           `json:"zero_denominator_metrics"`
}

type RankingTemplateIdentity struct {
	Scope                 DigestScope          `json:"scope,omitempty"`
	Database              *string              `json:"database,omitempty"`
	Digest                *string              `json:"digest,omitempty"`
	Template              *string              `json:"template,omitempty"`
	TemplateStatus        DigestTemplateStatus `json:"template_status,omitempty"`
	AttributionTemplateID *string              `json:"attribution_template_id,omitempty"`
}

type RankingWindowReference struct {
	ID       string    `json:"id"`
	Sequence uint64    `json:"sequence"`
	EndAt    time.Time `json:"end_at"`
}

type RankingCandidate struct {
	Template                  RankingTemplateIdentity    `json:"template"`
	Metric                    string                     `json:"metric,omitempty"`
	EvidenceLevel             string                     `json:"evidence_level"`
	Rank                      int                        `json:"rank"`
	InTopThree                bool                       `json:"in_top_three"`
	Tied                      bool                       `json:"tied"`
	TieGroup                  string                     `json:"tie_group,omitempty"`
	TieSize                   int                        `json:"tie_size"`
	CrossesTopThreeBoundary   bool                       `json:"crosses_top_three_boundary"`
	CurrentValue              *float64                   `json:"current_value,omitempty"`
	BaselineValue             *float64                   `json:"baseline_value,omitempty"`
	PositiveIncrement         *float64                   `json:"positive_increment,omitempty"`
	MaxPositiveIncrementShare *float64                   `json:"max_positive_increment_share,omitempty"`
	BusyThreadSeconds         *uint64                    `json:"busy_thread_seconds,omitempty"`
	BusyThreadSupport         *RankingBusyThreadSupport  `json:"busy_thread_support,omitempty"`
	FirstAnomalyWindow        *RankingWindowReference    `json:"first_anomaly_window,omitempty"`
	Dimensions                []RankingWorkloadDimension `json:"dimensions,omitempty"`
	Evidence                  RankingEvidenceSet         `json:"evidence"`
	ReasonCodes               []string                   `json:"reason_codes"`
}

type RankingBusyThreadSupport struct {
	HitCells                       uint64 `json:"hit_cells"`
	RecognizableStatementCells     uint64 `json:"recognizable_statement_cells"`
	TotalBusyMixedCells            uint64 `json:"total_busy_mixed_cells"`
	ColdHitCells                   uint64 `json:"cold_hit_cells"`
	ColdIndependentSeconds         uint64 `json:"cold_independent_seconds"`
	ColdRecognizableStatementCells uint64 `json:"cold_recognizable_statement_cells"`
	TotalColdMixedCells            uint64 `json:"total_cold_mixed_cells"`
}

type RankingWorkloadDimension struct {
	Metric                    string                           `json:"metric"`
	CurrentRate               float64                          `json:"current_rate"`
	BaselineRate              *float64                         `json:"baseline_rate,omitempty"`
	PositiveIncrement         *float64                         `json:"positive_increment,omitempty"`
	Significant               bool                             `json:"significant"`
	PositiveIncrementShare    *float64                         `json:"positive_increment_share,omitempty"`
	RowsExaminedDecomposition *DigestRowsExaminedDecomposition `json:"rows_examined_decomposition,omitempty"`
}

type RankingEvidenceSet struct {
	Facts           []RankingEvidenceItem `json:"facts"`
	Inferences      []RankingEvidenceItem `json:"inferences"`
	Counterevidence []RankingEvidenceItem `json:"counterevidence"`
	Missing         []string              `json:"missing"`
}

type RankingEvidenceItem struct {
	Code     string   `json:"code"`
	Metric   string   `json:"metric,omitempty"`
	Value    *float64 `json:"value,omitempty"`
	WindowID string   `json:"window_id,omitempty"`
}
