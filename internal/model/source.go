package model

import "time"

const (
	SourceSchemaVersion = "1"
	SourceRuleVersion   = "source-v1"
)

type SourceKind string

const (
	SourceKindHTTP    SourceKind = "http"
	SourceKindTask    SourceKind = "task"
	SourceKindUnknown SourceKind = "unknown"
)

type SourceReason string

const (
	SourceReasonNone             SourceReason = ""
	SourceReasonNoComment        SourceReason = "no_source_comment"
	SourceReasonNonHeaderComment SourceReason = "non_header_comment"
	SourceReasonDuplicateComment SourceReason = "duplicate_source_comment"
	SourceReasonMalformedComment SourceReason = "malformed_source_comment"
	SourceReasonUnsupported      SourceReason = "unsupported_source"
	SourceReasonTruncatedSQL     SourceReason = "truncated_sql"
	SourceReasonDynamicRoute     SourceReason = "dynamic_route"
	SourceReasonUnsafeValue      SourceReason = "unsafe_source_value"
	SourceReasonMissingSQLText   SourceReason = "missing_sql_text"
	SourceReasonSourceConflict   SourceReason = "source_conflict"
)

type SourceIdentity struct {
	Kind   SourceKind   `json:"kind"`
	App    *string      `json:"app"`
	Method *string      `json:"method"`
	Route  *string      `json:"route"`
	Task   *string      `json:"task"`
	Reason SourceReason `json:"reason,omitempty"`
}

const (
	SourceAvailabilityAvailable        SourceAvailability = "available"
	SourceAvailabilityPartial          SourceAvailability = "partial"
	SourceAvailabilityDisabled         SourceAvailability = "disabled"
	SourceAvailabilityPermissionDenied SourceAvailability = "permission_denied"
	SourceAvailabilityTimeout          SourceAvailability = "timeout"
	SourceAvailabilityUnavailable      SourceAvailability = "unavailable"
)

type SourceAvailability string

const (
	SourceOriginCurrent     SourceOrigin = "current"
	SourceOriginHistory     SourceOrigin = "history"
	SourceOriginHistoryLong SourceOrigin = "history_long"
)

type SourceOrigin string

type SourceScope string

const (
	SourceScopeTargetDatabase SourceScope = "target_database"
	SourceScopeOtherDatabase  SourceScope = "other_database"
	SourceScopeUnknown        SourceScope = "unknown"
)

const (
	SourceFlagIncompleteBatch                    = "source_incomplete_batch"
	SourceFlagHistoryOverlapDeduplicated         = "source_history_overlap_deduplicated"
	SourceFlagHistoryRingFull                    = "source_history_ring_full"
	SourceFlagHistoryLongRingFull                = "source_history_long_ring_full"
	SourceFlagQueryCacheHitsIncrement            = "source_query_cache_hits_increment"
	SourceFlagPreparedStatementExecutesIncrement = "source_prepared_statement_executes_increment"
	SourceFlagGapClueCounterRegression           = "source_gap_clue_counter_regression"
	SourceFlagServerGenerationChanged            = "source_server_generation_changed"
	SourceFlagEvidenceUnavailable                = "source_evidence_unavailable"
	SourceFlagCoverageIncomplete                 = "source_coverage_incomplete"
	SourceFlagSourceConflict                     = "source_source_conflict"
	SourceFlagTemplateConflict                   = "source_template_conflict"
	SourceFlagSQLTextMissing                     = "source_sql_text_missing"
)

const (
	SourceMissingServerGeneration            = "source_server_generation_unavailable"
	SourceMissingConsumerStatus              = "source_consumer_status_unavailable"
	SourceMissingCurrentDisabled             = "source_current_events_disabled"
	SourceMissingCurrentPermissionDenied     = "source_current_events_permission_denied"
	SourceMissingCurrentTimeout              = "source_current_events_timeout"
	SourceMissingCurrentUnavailable          = "source_current_events_unavailable"
	SourceMissingHistoryDisabled             = "source_history_events_disabled"
	SourceMissingHistoryPermissionDenied     = "source_history_events_permission_denied"
	SourceMissingHistoryTimeout              = "source_history_events_timeout"
	SourceMissingHistoryUnavailable          = "source_history_events_unavailable"
	SourceMissingHistoryLongDisabled         = "source_history_long_events_disabled"
	SourceMissingHistoryLongPermissionDenied = "source_history_long_events_permission_denied"
	SourceMissingHistoryLongTimeout          = "source_history_long_events_timeout"
	SourceMissingHistoryLongUnavailable      = "source_history_long_events_unavailable"
	SourceMissingSQLTextLength               = "source_sql_text_length_unavailable"
	SourceMissingHistoryCapacity             = "source_history_capacity_unavailable"
	SourceMissingHistoryLongCapacity         = "source_history_long_capacity_unavailable"
	SourceMissingQueryCacheHits              = "source_qcache_hits_unavailable"
	SourceMissingPreparedStatementExecutes   = "source_com_stmt_execute_unavailable"
	SourceMissingInstrumentStatus            = "source_instrument_status_unavailable"
	SourceMissingStatementInstruments        = "source_statement_instruments_unavailable"
	SourceMissingThreadStatus                = "source_thread_status_unavailable"
	SourceMissingThreadInstrumentation       = "source_thread_instrumentation_unavailable"
	SourceMissingThreadHistory               = "source_thread_history_unavailable"
)

type SourceQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
	GapNS   *int64        `json:"gap_ns"`
}

type SourceCoverage struct {
	Current               SourceAvailability `json:"current"`
	History               SourceAvailability `json:"history"`
	HistoryLong           SourceAvailability `json:"history_long"`
	StatementInstruments  SourceAvailability `json:"statement_instruments"`
	ThreadInstrumentation SourceAvailability `json:"thread_instrumentation"`
	ThreadHistory         SourceAvailability `json:"thread_history"`
}

type SourceCapacitySnapshot struct {
	HistorySize      *uint64 `json:"history_size"`
	HistoryLongSize  *uint64 `json:"history_long_size"`
	MaxSQLTextLength *uint64 `json:"max_sql_text_length"`
}

type SourceGapClues struct {
	QueryCacheHits            *uint64 `json:"query_cache_hits"`
	PreparedStatementExecutes *uint64 `json:"prepared_statement_executes"`
}

type SourceServerGeneration struct {
	UUID                 string `json:"uuid"`
	StartedAtUnixSeconds int64  `json:"started_at_unix_seconds"`
	UptimeSeconds        uint64 `json:"uptime_seconds"`
}

type SourceObservation struct {
	Origin       SourceOrigin         `json:"origin"`
	ThreadID     uint64               `json:"thread_id"`
	EventID      uint64               `json:"event_id"`
	EndEventID   *uint64              `json:"end_event_id"`
	TemplateID   string               `json:"template_id"`
	Scope        SourceScope          `json:"scope"`
	Source       SourceIdentity       `json:"source"`
	DigestText   *string              `json:"digest_text,omitempty"`
	DigestStatus DigestTemplateStatus `json:"digest_status,omitempty"`
	ElapsedNS    *int64               `json:"elapsed_ns,omitempty"`
}

type SourceSnapshot struct {
	Complete         bool                    `json:"-"`
	Quality          SourceQuality           `json:"-"`
	ServerGeneration *SourceServerGeneration `json:"-"`
	Capacity         SourceCapacitySnapshot  `json:"-"`
	Coverage         SourceCoverage          `json:"-"`
	GapClues         SourceGapClues          `json:"-"`
	Observations     []SourceObservation     `json:"-"`
}

type SourceSample struct {
	Sequence         uint64                  `json:"sequence"`
	CapturedAt       time.Time               `json:"captured_at"`
	MonotonicNS      int64                   `json:"monotonic_ns"`
	ActualIntervalNS *int64                  `json:"actual_interval_ns"`
	Quality          SourceQuality           `json:"quality"`
	Complete         bool                    `json:"complete"`
	ServerGeneration *SourceServerGeneration `json:"server_generation"`
	Capacity         SourceCapacitySnapshot  `json:"capacity"`
	Coverage         SourceCoverage          `json:"coverage"`
	GapClues         SourceGapClues          `json:"gap_clues"`
	Observations     []SourceObservation     `json:"observations"`
}

type SourceReplayRecord struct {
	SchemaVersion       string         `json:"schema_version"`
	RuleVersion         string         `json:"rule_version"`
	InstanceID          string         `json:"instance_id"`
	CaptureGeneration   string         `json:"capture_generation"`
	TargetDatabase      string         `json:"target_database"`
	RequestedIntervalNS int64          `json:"requested_interval_ns"`
	Samples             []SourceSample `json:"samples"`
}

type SourceObservationState string

const (
	SourceObservationStateObserved            SourceObservationState = "observed"
	SourceObservationStateConfirmedZero       SourceObservationState = "confirmed_zero_observations"
	SourceObservationStateCoverageIncomplete  SourceObservationState = "coverage_incomplete"
	SourceObservationStateEvidenceUnavailable SourceObservationState = "evidence_unavailable"
)

type SourceReplayReport struct {
	SchemaVersion     string                 `json:"schema_version"`
	RuleVersion       string                 `json:"rule_version"`
	InstanceID        string                 `json:"instance_id"`
	CaptureGeneration string                 `json:"capture_generation"`
	TargetDatabase    string                 `json:"target_database"`
	ObservationState  SourceObservationState `json:"observation_state"`
	Quality           SourceQuality          `json:"quality"`
	Coverage          SourceCoverageReport   `json:"coverage"`
	Templates         []SourceTemplateReport `json:"templates"`
}

type SourceCoverageReport struct {
	Current                        SourceAvailability `json:"current"`
	History                        SourceAvailability `json:"history"`
	HistoryLong                    SourceAvailability `json:"history_long"`
	StatementInstruments           SourceAvailability `json:"statement_instruments"`
	ThreadInstrumentation          SourceAvailability `json:"thread_instrumentation"`
	ThreadHistory                  SourceAvailability `json:"thread_history"`
	HistoryRingFull                bool               `json:"history_ring_full"`
	HistoryLongRingFull            bool               `json:"history_long_ring_full"`
	QueryCacheHitsDelta            *uint64            `json:"query_cache_hits_delta"`
	PreparedStatementExecutesDelta *uint64            `json:"prepared_statement_executes_delta"`
}

type SourceTemplateReport struct {
	TemplateID string              `json:"template_id"`
	Sources    []SourceGroupReport `json:"sources"`
}

type SourceGroupReport struct {
	Kind            SourceKind                 `json:"kind"`
	Scope           SourceScope                `json:"scope"`
	Apps            []string                   `json:"apps"`
	Method          *string                    `json:"method"`
	Route           *string                    `json:"route"`
	Task            *string                    `json:"task"`
	ObservedSamples uint64                     `json:"observed_samples"`
	UnknownReasons  []SourceUnknownReasonCount `json:"unknown_reasons,omitempty"`
}

type SourceUnknownReasonCount struct {
	Reason          SourceReason `json:"reason"`
	ObservedSamples uint64       `json:"observed_samples"`
}
