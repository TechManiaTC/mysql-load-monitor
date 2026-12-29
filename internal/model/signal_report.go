package model

import "time"

type ConnectionRefusalState string

const (
	RefusalStateBaseline          ConnectionRefusalState = "baseline"
	RefusalStateNone              ConnectionRefusalState = "none"
	RefusalStateIncreased         ConnectionRefusalState = "increased"
	RefusalStateServerRestarted   ConnectionRefusalState = "server_restarted"
	RefusalStateCounterRegression ConnectionRefusalState = "counter_regression"
	RefusalStateSamplingGap       ConnectionRefusalState = "sampling_gap"
	RefusalStateUnavailable       ConnectionRefusalState = "unavailable"
)

type IOObservationState string

const (
	IOObservationBaseline          IOObservationState = "baseline"
	IOObservationNormal            IOObservationState = "normal"
	IOObservationElevated          IOObservationState = "elevated"
	IOObservationRestricted        IOObservationState = "restricted"
	IOObservationServerRestarted   IOObservationState = "server_restarted"
	IOObservationCounterRegression IOObservationState = "counter_regression"
	IOObservationSamplingGap       IOObservationState = "sampling_gap"
	IOObservationUnavailable       IOObservationState = "unavailable"
)

const MetadataCandidateLimitation = "compatibility_and_queue_order_not_evaluated"

const (
	UnresolvedReasonCycle                          = "cycle"
	UnresolvedReasonMissingTransaction             = "missing_transaction_node"
	UnresolvedReasonTransactionSnapshotUnavailable = "transaction_snapshot_unavailable"
	UnresolvedReasonLockWaitEdgesUnavailable       = "lock_wait_edges_unavailable"
	UnresolvedReasonWaitEdgeNotVisible             = "wait_edge_not_visible"
	UnresolvedReasonConnectionMappingIncomplete    = ReasonConnectionMappingIncomplete
)

const (
	EvidenceFactGlobalStatusObserved            = "global_status_observed"
	EvidenceFactRowLockCurrentWaits             = "row_lock_current_waits_observed"
	EvidenceFactThreadsConnected                = "threads_connected_observed"
	EvidenceFactThreadsRunning                  = "threads_running_observed"
	EvidenceFactMaxConnections                  = "max_connections_observed"
	EvidenceFactConnectionRefusalCounter        = "connection_refusal_counter_observed"
	EvidenceFactInnodbDataActivity              = "innodb_data_activity_observed"
	EvidenceFactInnodbWaitPressure              = "innodb_wait_pressure_observed"
	EvidenceFactInnodbPendingIO                 = "innodb_pending_io_observed"
	EvidenceFactTransactionsObserved            = "transactions_observed"
	EvidenceFactRowLockEdgesObserved            = "row_lock_edges_observed"
	EvidenceFactMetadataLocksObserved           = "metadata_locks_observed"
	EvidenceInferenceRowLockBlockersRanked      = "row_lock_blockers_ranked"
	EvidenceInferenceRowLockCycleDetected       = "row_lock_cycle_detected"
	EvidenceInferenceRowLockWaitUnresolved      = "row_lock_wait_unresolved"
	EvidenceInferenceMetadataLockCandidates     = "metadata_lock_candidates"
	EvidenceInferenceConnectionRefusalIncreased = "connection_refusal_increased"
	EvidenceInferenceInnodbIOPressure           = "innodb_io_pressure_observed"
	EvidenceCounterNoRowLockWait                = "no_row_lock_wait_observed"
	EvidenceCounterNoMetadataLockPending        = "no_metadata_lock_pending_observed"
	EvidenceCounterNoConnectionRefusal          = "connection_refusal_not_increased"
	EvidenceCounterNoInnodbIOPressure           = "innodb_io_pressure_not_observed"
)

type SignalReplayReport struct {
	SchemaVersion       string                 `json:"schema_version"`
	RuleVersion         string                 `json:"rule_version"`
	InstanceID          string                 `json:"instance_id"`
	CaptureGeneration   string                 `json:"capture_generation"`
	RequestedIntervalNS int64                  `json:"requested_interval_ns"`
	Snapshots           []SignalSnapshotReport `json:"snapshots"`
}

type SignalSnapshotReport struct {
	Sequence         uint64                 `json:"sequence"`
	CapturedAt       time.Time              `json:"captured_at"`
	MonotonicNS      int64                  `json:"monotonic_ns"`
	ServerGeneration string                 `json:"server_generation"`
	Quality          SignalQuality          `json:"quality"`
	Sources          SignalSources          `json:"sources"`
	Global           SignalGlobalSnapshot   `json:"global"`
	Connection       SignalConnectionReport `json:"connection"`
	IO               SignalIOReport         `json:"io"`
	RowLocks         SignalRowLockReport    `json:"row_locks"`
	Metadata         SignalMetadataReport   `json:"metadata"`
	Evidence         SignalEvidenceSet      `json:"evidence"`
}

type SignalConnectionReport struct {
	ThreadsConnected       *uint64                `json:"threads_connected"`
	ThreadsRunning         *uint64                `json:"threads_running"`
	MaxConnections         *uint64                `json:"max_connections"`
	ConnectionUtilization  *float64               `json:"connection_utilization"`
	ConnectionRefusalTotal *uint64                `json:"connection_refusal_total"`
	ConnectionRefusalDelta *uint64                `json:"connection_refusal_delta"`
	ConnectionRefusalState ConnectionRefusalState `json:"connection_refusal_state"`
}

type SignalIOReport struct {
	State                       IOObservationState `json:"state"`
	Source                      SignalSourceState  `json:"source"`
	DataRead                    *uint64            `json:"innodb_data_read"`
	DataReadDelta               *uint64            `json:"innodb_data_read_delta"`
	DataReads                   *uint64            `json:"innodb_data_reads"`
	DataReadsDelta              *uint64            `json:"innodb_data_reads_delta"`
	DataWritten                 *uint64            `json:"innodb_data_written"`
	DataWrittenDelta            *uint64            `json:"innodb_data_written_delta"`
	DataWrites                  *uint64            `json:"innodb_data_writes"`
	DataWritesDelta             *uint64            `json:"innodb_data_writes_delta"`
	LogWaits                    *uint64            `json:"innodb_log_waits"`
	LogWaitsDelta               *uint64            `json:"innodb_log_waits_delta"`
	LogWriteRequests            *uint64            `json:"innodb_log_write_requests"`
	LogWriteRequestsDelta       *uint64            `json:"innodb_log_write_requests_delta"`
	LogWrites                   *uint64            `json:"innodb_log_writes"`
	LogWritesDelta              *uint64            `json:"innodb_log_writes_delta"`
	BufferPoolWaitFree          *uint64            `json:"innodb_buffer_pool_wait_free"`
	BufferPoolWaitFreeDelta     *uint64            `json:"innodb_buffer_pool_wait_free_delta"`
	BufferPoolReadRequests      *uint64            `json:"innodb_buffer_pool_read_requests"`
	BufferPoolReadRequestsDelta *uint64            `json:"innodb_buffer_pool_read_requests_delta"`
	BufferPoolReads             *uint64            `json:"innodb_buffer_pool_reads"`
	BufferPoolReadsDelta        *uint64            `json:"innodb_buffer_pool_reads_delta"`
	DataPendingReads            *uint64            `json:"innodb_data_pending_reads"`
	DataPendingWrites           *uint64            `json:"innodb_data_pending_writes"`
	OSLogPendingFsyncs          *uint64            `json:"innodb_os_log_pending_fsyncs"`
	OSLogPendingWrites          *uint64            `json:"innodb_os_log_pending_writes"`
	PressureObserved            bool               `json:"pressure_observed"`
	ActivityObserved            bool               `json:"activity_observed"`
	SynchronizedEvidence        bool               `json:"synchronized_evidence"`
	Quality                     SignalQuality      `json:"quality"`
}

type SignalRowLockReport struct {
	CurrentWaits *uint64                `json:"innodb_row_lock_current_waits"`
	Edges        []SignalLockWait       `json:"edges"`
	Blockers     []SignalBlockerRanking `json:"blockers"`
	Chains       []SignalWaitChain      `json:"chains"`
	Cycles       []SignalLockCycle      `json:"cycles"`
	Unresolved   []SignalUnresolvedWait `json:"unresolved"`
}

type SignalBlockerRanking struct {
	TransactionID         string                     `json:"transaction_id"`
	ConnectionState       TransactionConnectionState `json:"connection_state"`
	StillHoldsLock        bool                       `json:"still_holds_lock"`
	BlockedCount          int                        `json:"blocked_count"`
	BlockedTransactionIDs []string                   `json:"blocked_transaction_ids"`
	MaxWaitDurationNS     *int64                     `json:"max_wait_duration_ns"`
}

type SignalWaitChain struct {
	WaitingTransactionID    string                     `json:"waiting_transaction_id"`
	Path                    []string                   `json:"path"`
	TerminalTransactionID   string                     `json:"terminal_transaction_id"`
	TerminalConnectionState TransactionConnectionState `json:"terminal_connection_state"`
}

type SignalLockCycle struct {
	TransactionIDs []string `json:"transaction_ids"`
}

type SignalUnresolvedWait struct {
	WaitingTransactionID string   `json:"waiting_transaction_id"`
	Path                 []string `json:"path"`
	Reason               string   `json:"reason"`
}

type SignalMetadataReport struct {
	Objects []SignalMetadataCandidate `json:"objects"`
}

type SignalLockSnapshot struct {
	Sequence         uint64               `json:"sequence"`
	CapturedAt       time.Time            `json:"captured_at"`
	MonotonicNS      int64                `json:"monotonic_ns"`
	ServerGeneration string               `json:"server_generation"`
	Quality          SignalQuality        `json:"quality"`
	Sources          SignalSources        `json:"sources"`
	Transactions     []SignalTransaction  `json:"transactions"`
	RowLocks         SignalRowLockReport  `json:"row_locks"`
	Metadata         SignalMetadataReport `json:"metadata"`
	Evidence         SignalEvidenceSet    `json:"evidence"`
}

type SignalConnectionSnapshot struct {
	Sequence         uint64                 `json:"sequence"`
	CapturedAt       time.Time              `json:"captured_at"`
	MonotonicNS      int64                  `json:"monotonic_ns"`
	ServerGeneration string                 `json:"server_generation"`
	Quality          SignalQuality          `json:"quality"`
	Sources          SignalSources          `json:"sources"`
	Connection       SignalConnectionReport `json:"connection"`
	Evidence         SignalEvidenceSet      `json:"evidence"`
}

type SignalIOSnapshot struct {
	Sequence         uint64            `json:"sequence"`
	CapturedAt       time.Time         `json:"captured_at"`
	MonotonicNS      int64             `json:"monotonic_ns"`
	ServerGeneration string            `json:"server_generation"`
	Quality          SignalQuality     `json:"quality"`
	Sources          SignalSources     `json:"sources"`
	IO               SignalIOReport    `json:"io"`
	Evidence         SignalEvidenceSet `json:"evidence"`
}

type SignalMetadataCandidate struct {
	ObjectType    string                    `json:"object_type"`
	Schema        string                    `json:"schema"`
	Name          string                    `json:"name"`
	OpaqueID      string                    `json:"opaque_id,omitempty"`
	Pending       []SignalMetadataLockCount `json:"pending"`
	Granted       []SignalMetadataLockCount `json:"granted"`
	CandidateOnly bool                      `json:"candidate_only"`
	Limitation    string                    `json:"limitation"`
}

type SignalEvidenceSet struct {
	Facts           []string `json:"facts"`
	Inferences      []string `json:"inferences"`
	Counterevidence []string `json:"counterevidence"`
	Missing         []string `json:"missing"`
}
