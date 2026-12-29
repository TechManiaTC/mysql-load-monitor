package model

import "time"

const SQLWorkloadSchemaVersion = "loadmon.sql_workload.v1"

type SQLWorkloadSnapshot struct {
	SchemaVersion          string                           `json:"schema_version"`
	RuleVersion            string                           `json:"rule_version"`
	InstanceID             string                           `json:"instance_id"`
	CaptureGeneration      string                           `json:"capture_generation"`
	Quality                SQLWorkloadQuality               `json:"quality"`
	Window                 *SQLWorkloadWindow               `json:"window,omitempty"`
	Current                []SQLWorkloadCurrentCandidate    `json:"current"`
	NewWork                []RankingCandidate               `json:"new_work"`
	Templates              []SQLWorkloadTemplate            `json:"templates"`
	UnavailableTemplates   []SQLWorkloadUnavailableTemplate `json:"unavailable_templates"`
	ZeroDenominatorMetrics []string                         `json:"zero_denominator_metrics"`
}

type SQLWorkloadQuality struct {
	Ranking RankingQuality            `json:"ranking"`
	Digest  ReportStreamQuality       `json:"digest"`
	Source  *SQLWorkloadSourceQuality `json:"source,omitempty"`
}

type SQLWorkloadSourceQuality struct {
	ObservationState SourceObservationState `json:"observation_state"`
	Status           QualityStatus          `json:"status"`
	Flags            []string               `json:"flags"`
	Missing          []string               `json:"missing"`
}

type SQLWorkloadWindow struct {
	ID               string        `json:"id"`
	Sequence         uint64        `json:"sequence"`
	StartAt          time.Time     `json:"start_at"`
	EndAt            time.Time     `json:"end_at"`
	ActualDurationNS int64         `json:"actual_duration_ns"`
	Comparable       bool          `json:"comparable"`
	Healthy          bool          `json:"healthy"`
	BaselineReady    bool          `json:"baseline_ready"`
	Triggered        bool          `json:"triggered"`
	BaselineID       *string       `json:"baseline_id,omitempty"`
	Quality          DigestQuality `json:"quality"`
}

type SQLWorkloadCurrentCandidate struct {
	Template                RankingTemplateIdentity `json:"template"`
	Metric                  string                  `json:"metric"`
	EvidenceLevel           string                  `json:"evidence_level"`
	Rank                    int                     `json:"rank"`
	InTopThree              bool                    `json:"in_top_three"`
	Tied                    bool                    `json:"tied"`
	TieGroup                string                  `json:"tie_group,omitempty"`
	TieSize                 int                     `json:"tie_size"`
	CrossesTopThreeBoundary bool                    `json:"crosses_top_three_boundary"`
}

type SQLWorkloadTemplate struct {
	Template                  RankingTemplateIdentity          `json:"template"`
	Current                   SQLWorkloadMetrics               `json:"current"`
	Baseline                  SQLWorkloadMetrics               `json:"baseline"`
	PositiveIncrement         SQLWorkloadMetrics               `json:"positive_increment"`
	RowsExaminedDecomposition *DigestRowsExaminedDecomposition `json:"rows_examined_decomposition,omitempty"`
	FirstAnomalyWindow        *RankingWindowReference          `json:"first_anomaly_window,omitempty"`
	BusyThreadSeconds         *uint64                          `json:"busy_thread_seconds,omitempty"`
	BusyThreadSupport         *RankingBusyThreadSupport        `json:"busy_thread_support,omitempty"`
	Evidence                  RankingEvidenceSet               `json:"evidence"`
	Assessments               []SQLWorkloadAssessment          `json:"assessments"`
	QueueEvidence             SQLWorkloadQueueEvidence         `json:"queue_evidence"`
	Source                    *SQLWorkloadSourceSummary        `json:"source,omitempty"`
	Missing                   []string                         `json:"missing"`
}

type SQLWorkloadAssessment struct {
	ID          string   `json:"id"`
	Role        string   `json:"role"`
	Confidence  string   `json:"confidence"`
	Metric      string   `json:"metric,omitempty"`
	Value       *float64 `json:"value,omitempty"`
	ReasonCodes []string `json:"reason_codes"`
}

type SQLWorkloadQueueEvidence struct {
	Status   string                `json:"status"`
	Evidence []RankingEvidenceItem `json:"evidence"`
	Missing  []string              `json:"missing"`
}

type SQLWorkloadSourceSummary struct {
	ObservationState SourceObservationState `json:"observation_state"`
	ObservedSamples  uint64                 `json:"observed_samples"`
}

type SQLWorkloadUnavailableTemplate struct {
	Template RankingTemplateIdentity `json:"template"`
	Status   DigestChangeStatus      `json:"status,omitempty"`
	Reasons  []string                `json:"reasons"`
}

type SQLWorkloadMetrics struct {
	CompletionFrequency        *float64 `json:"completion_frequency"`
	AverageDurationMS          *float64 `json:"average_duration_ms"`
	RowsExaminedPerSecond      *float64 `json:"rows_examined_per_second"`
	RowsExaminedPerCompletion  *float64 `json:"rows_examined_per_completion"`
	RowsSentPerSecond          *float64 `json:"rows_sent_per_second"`
	RowsSentPerCompletion      *float64 `json:"rows_sent_per_completion"`
	RowsAffectedPerSecond      *float64 `json:"rows_affected_per_second"`
	RowsAffectedPerCompletion  *float64 `json:"rows_affected_per_completion"`
	SortRowsPerSecond          *float64 `json:"sort_rows_per_second"`
	SortRowsPerCompletion      *float64 `json:"sort_rows_per_completion"`
	TmpDiskTablesPerSecond     *float64 `json:"tmp_disk_tables_per_second"`
	TmpDiskTablesPerCompletion *float64 `json:"tmp_disk_tables_per_completion"`
	NoIndexUsedPerSecond       *float64 `json:"no_index_used_per_second"`
	NoIndexUsedPerCompletion   *float64 `json:"no_index_used_per_completion"`
	ErrorsPerSecond            *float64 `json:"errors_per_second"`
	ErrorsPerCompletion        *float64 `json:"errors_per_completion"`
}
