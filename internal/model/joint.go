package model

import "time"

const (
	JointSchemaVersion = "loadmon.joint.v1"
	JointRuleVersion   = "joint-v1"
)

const (
	JointSideDatabase    = "database"
	JointSideApplication = "application"
)

const (
	JointSideStateAvailable   = "available"
	JointSideStatePartial     = "partial"
	JointSideStateUnavailable = "unavailable"
	JointSideStateDisabled    = "disabled"
	JointSideStateNotProvided = "not_provided"
)

const (
	JointOrderDatabaseFirst    = "database_first"
	JointOrderApplicationFirst = "application_first"
	JointOrderUnknown          = "unknown"
)

const (
	JointConfidenceMedium  = "medium"
	JointConfidenceLow     = "low"
	JointConfidenceUnknown = "unknown"
)

const (
	JointConclusionLockMaySlowConnectionTurnover          = "lock_blocking_may_slow_connection_turnover"
	JointConclusionDatabaseLockPrecedesApplicationQueue   = "database_lock_precedes_application_queue"
	JointConclusionApplicationQueuePrecedesDatabaseLock   = "application_queue_precedes_database_lock"
	JointConclusionApplicationPoolWaitCauseUnknown        = "application_pool_wait_cause_unknown"
	JointConclusionApplicationThreadsPressureCauseUnknown = "application_threads_pressure_cause_unknown"
	JointConclusionTemporalOrderUnknown                   = "temporal_order_unknown"
	JointConclusionApplicationEvidenceUnavailable         = "application_evidence_unavailable"
	JointConclusionDatabaseLockEvidenceUnavailable        = "database_lock_evidence_unavailable"
)

const (
	JointIntervalOccurrence  = "occurrence"
	JointIntervalAbnormal    = "abnormal"
	JointIntervalObservation = "observation"
)

const (
	JointSignalLockChain      = "lock_chain"
	JointSignalPoolPending    = "pool_pending"
	JointSignalRequestThreads = "request_threads"
	JointSignalHTTP           = "http"
	JointSignalJVM            = "jvm"
)

const (
	JointMarkerPossibleCausal      = "possible_causal"
	JointMarkerOrderUnknown        = "order_unknown"
	JointMarkerDatabaseAbnormal    = "database_abnormal"
	JointMarkerApplicationAbnormal = "application_abnormal"
	JointMarkerRecovery            = "recovery"
)

const (
	JointCodePriorValueUnavailable                    = "prior_value_unavailable"
	JointCodeTemporalOrderUnavailable                 = "temporal_order_unavailable"
	JointCodeTemporalOrderOverlap                     = "temporal_order_overlap"
	JointCodeCausalMechanismNotDirectlyObserved       = "causal_mechanism_not_directly_observed"
	JointCodeDatabaseLockChainObserved                = "database_lock_chain_observed"
	JointCodeDatabaseLockChainUnresolved              = "database_lock_chain_unresolved"
	JointCodeDatabaseLockWaitCleared                  = "database_lock_wait_cleared"
	JointCodeDatabaseLockEvidenceNotProvided          = "database_lock_evidence_not_provided"
	JointCodeDatabaseLockEvidenceUnavailable          = "database_lock_evidence_unavailable"
	JointCodeApplicationPoolPendingObserved           = "application_pool_pending_observed"
	JointCodeApplicationPoolPendingCleared            = "application_pool_pending_cleared"
	JointCodeApplicationPoolPendingClearedAfterUnlock = "application_pool_pending_cleared_after_unlock"
	JointCodeApplicationPoolPersistedAfterUnlock      = "application_pool_persisted_after_unlock"
	JointCodeApplicationPoolClearedBeforeUnlock       = "application_pool_cleared_before_unlock"
	JointCodeApplicationPoolBindingUnconfirmed        = "application_pool_binding_unconfirmed"
	JointCodeApplicationPoolBindingMatched            = "application_pool_binding_matched"
	JointCodeApplicationEvidenceNotProvided           = "application_evidence_not_provided"
	JointCodeApplicationEvidenceUnavailable           = "application_evidence_unavailable"
	JointCodeApplicationDisabled                      = "application_disabled"
	JointCodeApplicationThreadsObserved               = "application_threads_pressure_observed"
	JointCodeLockUnlockUnobserved                     = "lock_unlock_unobserved"
	JointCodeApplicationQueueRecoveryUnobserved       = "application_queue_recovery_unobserved"
	JointCodeApplicationThreadRecoveryUnobserved      = "application_thread_recovery_unobserved"
	JointCodeDatabaseSamplingGap                      = "database_sampling_gap"
	JointCodeApplicationSamplingGap                   = "application_sampling_gap"
	JointCodeCaptureGenerationChanged                 = "capture_generation_changed"
	JointCodeDatabaseGenerationChanged                = "database_generation_changed"
	JointCodeApplicationGenerationChanged             = "application_generation_changed"
	JointCodeClockUnalignable                         = "clock_unalignable"
	JointCodeDatabaseEvidenceUnavailable              = "database_evidence_unavailable"
	JointCodeDatabaseCauseNotEstablished              = "database_cause_not_established"
)

type JointAssessment struct {
	SchemaVersion   string              `json:"schema_version"`
	RuleVersion     string              `json:"rule_version"`
	Order           string              `json:"order"`
	Confidence      string              `json:"confidence"`
	Conclusion      string              `json:"conclusion"`
	Cause           string              `json:"cause,omitempty"`
	Database        JointSide           `json:"database"`
	Application     JointSide           `json:"application"`
	Intervals       []JointInterval     `json:"intervals"`
	Markers         []JointMarker       `json:"markers"`
	Facts           []JointEvidenceItem `json:"facts"`
	Inferences      []JointEvidenceItem `json:"inferences"`
	Counterevidence []JointEvidenceItem `json:"counterevidence"`
	Missing         []string            `json:"missing"`
}

type JointSide struct {
	State    string   `json:"state"`
	Reason   string   `json:"reason,omitempty"`
	Observed bool     `json:"observed"`
	Branches []string `json:"branches"`
}

type JointInterval struct {
	ID               string    `json:"id"`
	Side             string    `json:"side"`
	Signal           string    `json:"signal"`
	Kind             string    `json:"kind"`
	PoolAlias        string    `json:"pool_alias,omitempty"`
	Known            bool      `json:"known"`
	StartAt          time.Time `json:"start_at"`
	EndAt            time.Time `json:"end_at"`
	StartMonotonicNS int64     `json:"start_monotonic_ns"`
	EndMonotonicNS   int64     `json:"end_monotonic_ns"`
	Reason           string    `json:"reason,omitempty"`
}

type JointMarker struct {
	ID          string    `json:"id"`
	At          time.Time `json:"at"`
	MonotonicNS int64     `json:"monotonic_ns"`
	Kind        string    `json:"kind"`
	Code        string    `json:"code"`
	Side        string    `json:"side,omitempty"`
	Confidence  string    `json:"confidence,omitempty"`
}

type JointEvidenceItem struct {
	Code      string     `json:"code"`
	Side      string     `json:"side,omitempty"`
	Signal    string     `json:"signal,omitempty"`
	PoolAlias string     `json:"pool_alias,omitempty"`
	At        *time.Time `json:"at,omitempty"`
	Metric    string     `json:"metric,omitempty"`
	Observed  *float64   `json:"observed,omitempty"`
	Direct    bool       `json:"direct"`
}
