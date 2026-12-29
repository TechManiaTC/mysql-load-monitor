package model

import "time"

const (
	SignalSchemaVersion = "1"
	SignalRuleVersion   = "signal-v1"
)

const (
	FlagServerGenerationChanged     = "server_generation_changed"
	FlagConnectionRefusalRegression = "connection_refusal_counter_regression"
	FlagInnodbIOCounterRegression   = "innodb_io_counter_regression"
)

const (
	ReasonGlobalStatusUnavailable                 = "global_status_unavailable"
	ReasonGlobalStatusPermissionDenied            = "global_status_permission_denied"
	ReasonGlobalStatusTimeout                     = "global_status_timeout"
	ReasonTransactionsUnavailable                 = "innodb_transactions_unavailable"
	ReasonTransactionsPermissionDenied            = "innodb_transactions_permission_denied"
	ReasonTransactionsTimeout                     = "innodb_transactions_timeout"
	ReasonLockWaitsUnavailable                    = "innodb_lock_waits_unavailable"
	ReasonLockWaitsPermissionDenied               = "innodb_lock_waits_permission_denied"
	ReasonLockWaitsTimeout                        = "innodb_lock_waits_timeout"
	ReasonProcesslistUnavailable                  = "processlist_unavailable"
	ReasonProcesslistPermissionDenied             = "processlist_permission_denied"
	ReasonProcesslistTimeout                      = "processlist_timeout"
	ReasonMetadataLocksUnavailable                = "metadata_locks_unavailable"
	ReasonMetadataLocksPermissionDenied           = "metadata_locks_permission_denied"
	ReasonMetadataLocksDisabled                   = "metadata_locks_disabled"
	ReasonMetadataLocksTimeout                    = "metadata_locks_timeout"
	ReasonServerGenerationUnavailable             = "server_generation_unavailable"
	ReasonMaxConnectionsUnavailable               = "max_connections_unavailable"
	ReasonUptimeUnavailable                       = "uptime_unavailable"
	ReasonThreadsConnectedUnavailable             = "threads_connected_unavailable"
	ReasonThreadsRunningUnavailable               = "threads_running_unavailable"
	ReasonRowLockCurrentWaitsUnavailable          = "innodb_row_lock_current_waits_unavailable"
	ReasonConnectionRefusalCounterUnavailable     = "connection_refusal_counter_unavailable"
	ReasonConnectionMappingIncomplete             = "connection_mapping_incomplete"
	ReasonInnodbDataReadUnavailable               = "innodb_data_read_unavailable"
	ReasonInnodbDataReadsUnavailable              = "innodb_data_reads_unavailable"
	ReasonInnodbDataWrittenUnavailable            = "innodb_data_written_unavailable"
	ReasonInnodbDataWritesUnavailable             = "innodb_data_writes_unavailable"
	ReasonInnodbLogWaitsUnavailable               = "innodb_log_waits_unavailable"
	ReasonInnodbLogWriteRequestsUnavailable       = "innodb_log_write_requests_unavailable"
	ReasonInnodbLogWritesUnavailable              = "innodb_log_writes_unavailable"
	ReasonInnodbBufferPoolWaitFreeUnavailable     = "innodb_buffer_pool_wait_free_unavailable"
	ReasonInnodbBufferPoolReadRequestsUnavailable = "innodb_buffer_pool_read_requests_unavailable"
	ReasonInnodbBufferPoolReadsUnavailable        = "innodb_buffer_pool_reads_unavailable"
	ReasonInnodbDataPendingReadsUnavailable       = "innodb_data_pending_reads_unavailable"
	ReasonInnodbDataPendingWritesUnavailable      = "innodb_data_pending_writes_unavailable"
	ReasonInnodbOSLogPendingFsyncsUnavailable     = "innodb_os_log_pending_fsyncs_unavailable"
	ReasonInnodbOSLogPendingWritesUnavailable     = "innodb_os_log_pending_writes_unavailable"
	ReasonInnodbIOUnavailable                     = "innodb_io_unavailable"
	ReasonInnodbIOPermissionDenied                = "innodb_io_permission_denied"
	ReasonInnodbIOTimeout                         = "innodb_io_timeout"
	ReasonInnodbIOComparisonUnavailable           = "innodb_io_comparison_unavailable"
)

type SignalSourceState string

const (
	SignalSourceAvailable        SignalSourceState = "available"
	SignalSourcePartial          SignalSourceState = "partial"
	SignalSourceDisabled         SignalSourceState = "disabled"
	SignalSourcePermissionDenied SignalSourceState = "permission_denied"
	SignalSourceTimeout          SignalSourceState = "timeout"
	SignalSourceUnavailable      SignalSourceState = "unavailable"
)

type SignalQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
	GapNS   *int64        `json:"gap_ns"`
}

type SignalSources struct {
	GlobalStatus  SignalSourceState `json:"global_status"`
	InnodbIO      SignalSourceState `json:"innodb_io"`
	Transactions  SignalSourceState `json:"innodb_transactions"`
	LockWaits     SignalSourceState `json:"innodb_lock_waits"`
	Processlist   SignalSourceState `json:"processlist"`
	MetadataLocks SignalSourceState `json:"metadata_locks"`
}

type SignalGlobalSnapshot struct {
	UptimeSeconds                *uint64 `json:"uptime_seconds"`
	ThreadsConnected             *uint64 `json:"threads_connected"`
	ThreadsRunning               *uint64 `json:"threads_running"`
	MaxConnections               *uint64 `json:"max_connections"`
	RowLockCurrentWaits          *uint64 `json:"innodb_row_lock_current_waits"`
	ConnectionRefusalTotal       *uint64 `json:"connection_refusal_total"`
	InnodbDataRead               *uint64 `json:"innodb_data_read"`
	InnodbDataReads              *uint64 `json:"innodb_data_reads"`
	InnodbDataWritten            *uint64 `json:"innodb_data_written"`
	InnodbDataWrites             *uint64 `json:"innodb_data_writes"`
	InnodbLogWaits               *uint64 `json:"innodb_log_waits"`
	InnodbLogWriteRequests       *uint64 `json:"innodb_log_write_requests"`
	InnodbLogWrites              *uint64 `json:"innodb_log_writes"`
	InnodbBufferPoolWaitFree     *uint64 `json:"innodb_buffer_pool_wait_free"`
	InnodbBufferPoolReadRequests *uint64 `json:"innodb_buffer_pool_read_requests"`
	InnodbBufferPoolReads        *uint64 `json:"innodb_buffer_pool_reads"`
	InnodbDataPendingReads       *uint64 `json:"innodb_data_pending_reads"`
	InnodbDataPendingWrites      *uint64 `json:"innodb_data_pending_writes"`
	InnodbOSLogPendingFsyncs     *uint64 `json:"innodb_os_log_pending_fsyncs"`
	InnodbOSLogPendingWrites     *uint64 `json:"innodb_os_log_pending_writes"`
}

type TransactionLockState string

const (
	TransactionRunning     TransactionLockState = "running"
	TransactionLockWait    TransactionLockState = "lock_wait"
	TransactionRollingBack TransactionLockState = "rolling_back"
	TransactionCommitting  TransactionLockState = "committing"
	TransactionOther       TransactionLockState = "other"
)

type TransactionConnectionState string

const (
	ConnectionActive  TransactionConnectionState = "active"
	ConnectionIdle    TransactionConnectionState = "idle"
	ConnectionUnknown TransactionConnectionState = "unknown"
)

type SignalTransaction struct {
	ID              string                     `json:"id"`
	State           TransactionLockState       `json:"state"`
	ConnectionState TransactionConnectionState `json:"connection_state"`
	WaitDurationNS  *int64                     `json:"wait_duration_ns"`
}

type SignalLockWait struct {
	WaitingTransactionID  string `json:"waiting_transaction_id"`
	BlockingTransactionID string `json:"blocking_transaction_id"`
}

type SignalMetadataLockCount struct {
	LockType     string `json:"lock_type"`
	LockDuration string `json:"lock_duration"`
	Count        uint64 `json:"count"`
}

type SignalMetadataObject struct {
	ObjectType string                    `json:"object_type"`
	Schema     string                    `json:"schema"`
	Name       string                    `json:"name"`
	OpaqueID   string                    `json:"opaque_id,omitempty"`
	Pending    []SignalMetadataLockCount `json:"pending"`
	Granted    []SignalMetadataLockCount `json:"granted"`
}

type SignalSample struct {
	Sequence         uint64                 `json:"sequence"`
	CapturedAt       time.Time              `json:"captured_at"`
	MonotonicNS      int64                  `json:"monotonic_ns"`
	ActualIntervalNS *int64                 `json:"actual_interval_ns"`
	ServerGeneration string                 `json:"server_generation"`
	Quality          SignalQuality          `json:"quality"`
	Sources          SignalSources          `json:"sources"`
	Global           SignalGlobalSnapshot   `json:"global"`
	Transactions     []SignalTransaction    `json:"transactions"`
	RowLockWaits     []SignalLockWait       `json:"row_lock_waits"`
	MetadataLocks    []SignalMetadataObject `json:"metadata_locks"`
}

type SignalReplayRecord struct {
	SchemaVersion       string         `json:"schema_version"`
	RuleVersion         string         `json:"rule_version"`
	InstanceID          string         `json:"instance_id"`
	CaptureGeneration   string         `json:"capture_generation"`
	RequestedIntervalNS int64          `json:"requested_interval_ns"`
	Samples             []SignalSample `json:"samples"`
}

type SignalObservation struct {
	ServerGeneration string
	Sources          SignalSources
	Global           SignalGlobalSnapshot
	Transactions     []SignalTransaction
	RowLockWaits     []SignalLockWait
	MetadataLocks    []SignalMetadataObject
	Missing          []string
}
