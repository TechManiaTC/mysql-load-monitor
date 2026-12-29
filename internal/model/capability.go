package model

import "time"

const (
	CapabilitySchemaVersion = "1"
	CapabilityRuleVersion   = "capability-v1"
)

type CapabilityStatus string

const (
	StatusAvailable        CapabilityStatus = "available"
	StatusPartial          CapabilityStatus = "partial"
	StatusDisabled         CapabilityStatus = "disabled"
	StatusPermissionDenied CapabilityStatus = "permission_denied"
	StatusTimeout          CapabilityStatus = "timeout"
	StatusUnavailable      CapabilityStatus = "unavailable"
)

type AccessState string

const (
	AccessUnavailable      AccessState = ""
	AccessOK               AccessState = "ok"
	AccessPermissionDenied AccessState = "permission_denied"
	AccessTimeout          AccessState = "timeout"
)

type PIDNamespaceState string

const (
	PIDNamespaceUnknown      PIDNamespaceState = ""
	PIDNamespaceSame         PIDNamespaceState = "same"
	PIDNamespaceIsolated     PIDNamespaceState = "isolated"
	PIDNamespaceUnverifiable PIDNamespaceState = "unverifiable"
	PIDNamespaceUnsupported  PIDNamespaceState = "unsupported"
)

type ThreadVisibility struct {
	PIDNamespace PIDNamespaceState
	Visible      uint64
}

type CapabilityMetadata struct {
	InstanceID     string
	TargetDatabase string
	CapturedAt     time.Time
}

type CapabilityReport struct {
	SchemaVersion  string       `json:"schema_version"`
	RuleVersion    string       `json:"rule_version"`
	InstanceID     string       `json:"instance_id"`
	TargetDatabase string       `json:"target_database"`
	CapturedAt     time.Time    `json:"captured_at"`
	Server         ServerInfo   `json:"server"`
	Capabilities   []Capability `json:"capabilities"`
}

type ServerInfo struct {
	Version                  string `json:"version"`
	Generation               string `json:"server_generation"`
	PerformanceSchemaEnabled bool   `json:"performance_schema_enabled"`
}

type Capability struct {
	Name             string           `json:"name"`
	Status           CapabilityStatus `json:"status"`
	Facts            []string         `json:"facts,omitempty"`
	Missing          []string         `json:"missing,omitempty"`
	ConclusionImpact string           `json:"conclusion_impact"`
}

type ProbeSnapshot struct {
	Server               ServerProbe     `json:"-"`
	TargetDatabaseExists bool            `json:"-"`
	Consumers            ConsumerProbe   `json:"-"`
	Instruments          InstrumentProbe `json:"-"`
	Summary              SummaryProbe    `json:"-"`
	History              HistoryProbe    `json:"-"`
	Threads              ThreadProbe     `json:"-"`
	Locks                LockProbe       `json:"-"`
}

type ServerProbe struct {
	Version                  string
	UUID                     string
	PerformanceSchemaEnabled bool
	DatabaseUnixTime         int64
	UptimeSeconds            uint64
}

type ConsumerProbe struct {
	Access                             AccessState
	StatementsDigestEnabled            bool
	EventsStatementsCurrentEnabled     bool
	EventsStatementsHistoryEnabled     bool
	EventsStatementsHistoryLongEnabled bool
}

type InstrumentProbe struct {
	Access           AccessState
	StatementEnabled uint64
	StatementTimed   uint64
}

type SummaryProbe struct {
	Access      AccessState
	CountBefore uint64
	CountAfter  uint64
	TimedRows   uint64
}

type HistoryProbe struct {
	CurrentAccess    AccessState
	HistoryAccess    AccessState
	LongAccess       AccessState
	Records          uint64
	TimedRecords     uint64
	LongRecords      uint64
	LongTimedRecords uint64
}

type ThreadProbe struct {
	Access         AccessState
	Total          uint64
	Mapped         uint64
	Visible        uint64
	PIDNamespace   PIDNamespaceState
	Instrumented   uint64
	HistoryEnabled uint64
}

type LockProbe struct {
	LockWaitsAccess     AccessState
	TrxAccess           AccessState
	MetadataLocksAccess AccessState
}
