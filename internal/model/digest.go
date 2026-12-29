package model

import "time"

const (
	DigestSchemaVersion = "1"
	DigestRuleVersion   = "digest-v1"
)

const (
	DigestFlagCounterRegression                 = "digest_counter_regression"
	DigestFlagMonotonicRegression               = "monotonic_regression"
	DigestFlagSamplingGap                       = "sampling_gap"
	DigestFlagIncompleteSnapshot                = "incomplete_snapshot"
	DigestFlagServerGenerationChanged           = "server_generation_changed"
	DigestFlagBaselineRebuilt                   = "baseline_rebuilt"
	DigestFlagTemplateMissing                   = "template_missing"
	DigestFlagTemplateFirstObserved             = "template_first_observed"
	DigestFlagGapClueCounterRegression          = "gap_clue_counter_regression"
	DigestFlagSummaryCapacityReached            = "summary_capacity_reached"
	DigestFlagDigestOverflowObserved            = "digest_overflow_observed"
	DigestFlagQueryCacheHitsIncrement           = "query_cache_hits_increment"
	DigestFlagPreparedStatementExecuteIncrement = "prepared_statement_execute_increment"
	DigestFlagDigestLostIncrement               = "digest_lost_increment"
)

const (
	DigestReasonServerGenerationUnavailable           = "server_generation_unavailable"
	DigestReasonTemplateDictionaryUnavailable         = "template_dictionary_unavailable"
	DigestReasonQueryCacheHitsUnavailable             = "qcache_hits_unavailable"
	DigestReasonPreparedStatementExecutesUnavailable  = "com_stmt_execute_unavailable"
	DigestReasonDigestLostUnavailable                 = "performance_schema_digest_lost_unavailable"
	DigestReasonSummaryUnavailable                    = "digest_summary_unavailable"
	DigestReasonSummaryDisabled                       = "digest_summary_disabled"
	DigestReasonServerGenerationChangedDuringSnapshot = "server_generation_changed_during_snapshot"
	DigestReasonDigestTextLimitUnavailable            = "digest_text_limit_unavailable"
	DigestReasonCapacityUnavailable                   = "digest_capacity_unavailable"
)

type DigestScope string

const (
	DigestScopeTarget  DigestScope = "target_database"
	DigestScopeOther   DigestScope = "other_database"
	DigestScopeUnknown DigestScope = "unknown"
)

type DigestTemplateStatus string

const (
	DigestTemplateAvailable     DigestTemplateStatus = "available"
	DigestTemplateMissing       DigestTemplateStatus = "missing"
	DigestTemplateUnsafe        DigestTemplateStatus = "unsafe"
	DigestTemplateTruncated     DigestTemplateStatus = "truncated"
	DigestTemplateNotApplicable DigestTemplateStatus = "not_applicable"
)

type DigestChangeStatus string

const (
	DigestChangeUpdated           DigestChangeStatus = "updated"
	DigestChangeNewInWindow       DigestChangeStatus = "new_in_window"
	DigestChangeFirstObserved     DigestChangeStatus = "first_observed"
	DigestChangeMissingInCurrent  DigestChangeStatus = "missing_in_current"
	DigestChangeCounterRegression DigestChangeStatus = "counter_regression"
)

type DigestServerGeneration struct {
	UUID                 string `json:"uuid"`
	StartedAtUnixSeconds int64  `json:"started_at_unix_seconds"`
	UptimeSeconds        uint64 `json:"uptime_seconds"`
}

func SameDigestServerGeneration(
	previous, current *DigestServerGeneration,
) bool {
	if previous == nil || current == nil {
		return false
	}
	if previous.UUID != current.UUID ||
		current.UptimeSeconds < previous.UptimeSeconds {
		return false
	}
	difference := current.StartedAtUnixSeconds - previous.StartedAtUnixSeconds
	if difference < 0 {
		difference = -difference
	}
	return difference <= 1
}

type DigestQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
	GapNS   *int64        `json:"gap_ns"`
}

type DigestCounters struct {
	CountStar               uint64  `json:"count_star"`
	SumTimerWaitPS          *uint64 `json:"sum_timer_wait_ps"`
	SumRowsExamined         uint64  `json:"sum_rows_examined"`
	SumRowsSent             uint64  `json:"sum_rows_sent"`
	SumRowsAffected         uint64  `json:"sum_rows_affected"`
	SumSortRows             uint64  `json:"sum_sort_rows"`
	SumCreatedTmpDiskTables uint64  `json:"sum_created_tmp_disk_tables"`
	SumNoIndexUsed          uint64  `json:"sum_no_index_used"`
	SumErrors               uint64  `json:"sum_errors"`
}

type DigestEntry struct {
	Scope           DigestScope          `json:"scope"`
	Database        *string              `json:"database"`
	Digest          *string              `json:"digest"`
	Template        *string              `json:"template"`
	TemplateStatus  DigestTemplateStatus `json:"template_status"`
	FirstSeenUnixUS *int64               `json:"first_seen_unix_us"`
	Counters        DigestCounters       `json:"counters"`
}

type DigestCapacitySnapshot struct {
	DigestsSize     *uint64 `json:"digests_size"`
	MaxDigestLength *uint64 `json:"max_digest_length"`
}

type DigestGapClueSnapshot struct {
	QueryCacheHits            *uint64 `json:"query_cache_hits"`
	PreparedStatementExecutes *uint64 `json:"prepared_statement_executes"`
	DigestLost                *uint64 `json:"digest_lost"`
}

type DigestObservation struct {
	Complete         bool                    `json:"complete"`
	Quality          DigestQuality           `json:"quality"`
	ServerGeneration *DigestServerGeneration `json:"server_generation"`
	ServerTimeUnixUS *int64                  `json:"server_time_unix_us"`
	Capacity         DigestCapacitySnapshot  `json:"capacity"`
	GapClues         DigestGapClueSnapshot   `json:"gap_clues"`
	Entries          []DigestEntry           `json:"entries"`
}

type DigestSample struct {
	Sequence         uint64                  `json:"sequence"`
	CapturedAt       time.Time               `json:"captured_at"`
	MonotonicNS      int64                   `json:"monotonic_ns"`
	ActualIntervalNS *int64                  `json:"actual_interval_ns"`
	Quality          DigestQuality           `json:"quality"`
	Complete         bool                    `json:"complete"`
	ServerGeneration *DigestServerGeneration `json:"server_generation"`
	ServerTimeUnixUS *int64                  `json:"server_time_unix_us"`
	Capacity         DigestCapacitySnapshot  `json:"capacity"`
	GapClues         DigestGapClueSnapshot   `json:"gap_clues"`
	Entries          []DigestEntry           `json:"entries"`
}

type DigestReplayRecord struct {
	SchemaVersion       string         `json:"schema_version"`
	RuleVersion         string         `json:"rule_version"`
	InstanceID          string         `json:"instance_id"`
	CaptureGeneration   string         `json:"capture_generation"`
	TargetDatabase      string         `json:"target_database"`
	RequestedIntervalNS int64          `json:"requested_interval_ns"`
	Samples             []DigestSample `json:"samples"`
}

type DigestReplayReport struct {
	SchemaVersion     string                 `json:"schema_version"`
	RuleVersion       string                 `json:"rule_version"`
	InstanceID        string                 `json:"instance_id"`
	CaptureGeneration string                 `json:"capture_generation"`
	TargetDatabase    string                 `json:"target_database"`
	Intervals         []DigestIntervalReport `json:"intervals"`
}

type DigestIntervalReport struct {
	Sequence         uint64                `json:"sequence"`
	StartAt          time.Time             `json:"start_at"`
	EndAt            time.Time             `json:"end_at"`
	ActualIntervalNS *int64                `json:"actual_interval_ns"`
	Quality          DigestQuality         `json:"quality"`
	Capacity         DigestCapacityReport  `json:"capacity"`
	GapClues         DigestGapClueReport   `json:"gap_clues"`
	Templates        []DigestTemplateDelta `json:"templates"`
	CommonBucket     *DigestBucketDelta    `json:"common_bucket"`
}

type DigestCapacityReport struct {
	DigestsSize          *uint64 `json:"digests_size"`
	MaxDigestLength      *uint64 `json:"max_digest_length"`
	ObservedEntries      uint64  `json:"observed_entries"`
	NamedDigestEntries   uint64  `json:"named_digest_entries"`
	CommonBucketObserved bool    `json:"common_bucket_observed"`
}

type DigestGapClueReport struct {
	QueryCacheHitsTotal            *uint64 `json:"query_cache_hits_total"`
	QueryCacheHitsDelta            *uint64 `json:"query_cache_hits_delta"`
	PreparedStatementExecutesTotal *uint64 `json:"prepared_statement_executes_total"`
	PreparedStatementExecutesDelta *uint64 `json:"prepared_statement_executes_delta"`
	DigestLostTotal                *uint64 `json:"digest_lost_total"`
	DigestLostDelta                *uint64 `json:"digest_lost_delta"`
}

type DigestBucketDelta struct {
	Status  DigestChangeStatus  `json:"status"`
	Delta   *DigestCounterDelta `json:"delta"`
	Metrics *DigestMetrics      `json:"metrics"`
}

type DigestTemplateDelta struct {
	Scope          DigestScope          `json:"scope"`
	Database       *string              `json:"database"`
	Digest         string               `json:"digest"`
	Template       *string              `json:"template"`
	TemplateStatus DigestTemplateStatus `json:"template_status"`
	Status         DigestChangeStatus   `json:"status"`
	Delta          *DigestCounterDelta  `json:"delta"`
	Metrics        *DigestMetrics       `json:"metrics"`
}

type DigestCounterDelta struct {
	CountStar               uint64  `json:"count_star"`
	SumTimerWaitPS          *uint64 `json:"sum_timer_wait_ps"`
	SumRowsExamined         uint64  `json:"sum_rows_examined"`
	SumRowsSent             uint64  `json:"sum_rows_sent"`
	SumRowsAffected         uint64  `json:"sum_rows_affected"`
	SumSortRows             uint64  `json:"sum_sort_rows"`
	SumCreatedTmpDiskTables uint64  `json:"sum_created_tmp_disk_tables"`
	SumNoIndexUsed          uint64  `json:"sum_no_index_used"`
	SumErrors               uint64  `json:"sum_errors"`
}

type DigestMetrics struct {
	CompletionsPerSecond        float64  `json:"completions_per_second"`
	AverageDurationMilliseconds *float64 `json:"average_duration_ms"`
	RowsExaminedPerSecond       float64  `json:"rows_examined_per_second"`
	RowsExaminedPerCompletion   *float64 `json:"rows_examined_per_completion"`
	RowsSentPerSecond           float64  `json:"rows_sent_per_second"`
	RowsSentPerCompletion       *float64 `json:"rows_sent_per_completion"`
	RowsAffectedPerSecond       float64  `json:"rows_affected_per_second"`
	RowsAffectedPerCompletion   *float64 `json:"rows_affected_per_completion"`
	SortRowsPerSecond           float64  `json:"sort_rows_per_second"`
	SortRowsPerCompletion       *float64 `json:"sort_rows_per_completion"`
	TmpDiskTablesPerSecond      float64  `json:"tmp_disk_tables_per_second"`
	TmpDiskTablesPerCompletion  *float64 `json:"tmp_disk_tables_per_completion"`
	NoIndexUsedPerSecond        float64  `json:"no_index_used_per_second"`
	NoIndexUsedPerCompletion    *float64 `json:"no_index_used_per_completion"`
	ErrorsPerSecond             float64  `json:"errors_per_second"`
	ErrorsPerCompletion         *float64 `json:"errors_per_completion"`
}

type DigestRowsExaminedDecomposition struct {
	TotalDeltaPerSecond                float64 `json:"total_delta_per_second"`
	FrequencyContributionPerSecond     float64 `json:"frequency_contribution_per_second"`
	PerCompletionContributionPerSecond float64 `json:"per_completion_contribution_per_second"`
}
