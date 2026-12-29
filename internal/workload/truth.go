package workload

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	TruthSchemaVersion = "loadgen.truth.v1"
	TruthRuleVersion   = "loadgen.rules.v1"
)

const (
	StopCompleted      = "completed"
	StopInterrupted    = "interrupted"
	StopExecutionError = "execution_error"
	StopSetupError     = "setup_error"
)

const (
	DigestFailureResolverUnavailable = "digest_resolver_unavailable"
	DigestFailureResolutionFailed    = "digest_resolution_failed"
	DigestFailureIncomplete          = "digest_incomplete"
	DigestFailureInvalid             = "digest_invalid"
)

var (
	ErrTruthPathRequired         = errors.New("truth output path is required")
	ErrBackendRequired           = errors.New("database backend is required")
	ErrTemplateDigestUnavailable = errors.New("runtime MySQL digest unavailable")
	ErrCleanupErrorClassInvalid  = errors.New("cleanup error_class must be a JSON string")
)

type Counts struct {
	Started   int `json:"started"`
	Completed int `json:"completed"`
	Canceled  int `json:"canceled"`
	Failed    int `json:"failed"`
}

type PhaseCounts struct {
	Counts
	CompletedDurationNS    int64 `json:"completed_duration_ns"`
	MaxCompletedDurationNS int64 `json:"max_completed_duration_ns"`
}

type TemplatePhaseStats struct {
	Baseline PhaseCounts `json:"baseline"`
	Anomaly  PhaseCounts `json:"anomaly"`
}

type PhaseWindow struct {
	Phase        string    `json:"phase"`
	StartedAtUTC time.Time `json:"started_at_utc"`
	EndedAtUTC   time.Time `json:"ended_at_utc"`
	ElapsedNS    int64     `json:"elapsed_ns"`
}

type CleanupRecord struct {
	Attempted  bool   `json:"attempted"`
	Succeeded  bool   `json:"succeeded"`
	ErrorClass string `json:"error_class,omitempty"`
}

func (record *CleanupRecord) UnmarshalJSON(data []byte) error {
	var wire struct {
		Attempted  bool            `json:"attempted"`
		Succeeded  bool            `json:"succeeded"`
		ErrorClass json.RawMessage `json:"error_class"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return err
	}
	errorClass := ""
	if wire.ErrorClass != nil {
		raw := bytes.TrimSpace(wire.ErrorClass)
		if bytes.Equal(raw, []byte("null")) {
			return ErrCleanupErrorClassInvalid
		}
		if err := json.Unmarshal(raw, &errorClass); err != nil {
			return ErrCleanupErrorClassInvalid
		}
	}
	*record = CleanupRecord{
		Attempted:  wire.Attempted,
		Succeeded:  wire.Succeeded,
		ErrorClass: errorClass,
	}
	return nil
}

type ConnectionRecord struct {
	Slot              int       `json:"slot"`
	MySQLConnectionID int64     `json:"mysql_connection_id"`
	OpenedAtUTC       time.Time `json:"opened_at_utc"`
	ClosedAtUTC       time.Time `json:"closed_at_utc"`
	Counts
}

type TemplateRecord struct {
	TemplateID  TemplateID         `json:"template_id"`
	Role        Role               `json:"role"`
	SQLTemplate string             `json:"sql_template"`
	MySQLDigest *string            `json:"mysql_digest,omitempty"`
	PhaseStats  TemplatePhaseStats `json:"phase_stats"`
	Counts
}

type ExecutionRecord struct {
	ConnectionSlot        int        `json:"connection_slot"`
	MySQLConnectionID     int64      `json:"mysql_connection_id"`
	TemplateID            TemplateID `json:"template_id"`
	Role                  Role       `json:"role"`
	FirstStartedAtUTC     *time.Time `json:"first_started_at_utc,omitempty"`
	LastFinishedAtUTC     *time.Time `json:"last_finished_at_utc,omitempty"`
	FirstStartedElapsedNS *int64     `json:"first_started_elapsed_ns,omitempty"`
	LastFinishedElapsedNS *int64     `json:"last_finished_elapsed_ns,omitempty"`
	Counts
}

type Truth struct {
	SchemaVersion       string             `json:"schema_version"`
	RuleVersion         string             `json:"rule_version"`
	Target              Target             `json:"target"`
	Scenario            Scenario           `json:"scenario"`
	Seed                int64              `json:"seed"`
	PlanSHA256          string             `json:"plan_sha256"`
	PlannedOperations   int                `json:"planned_operations"`
	Rows                int                `json:"rows"`
	Table               string             `json:"table,omitempty"`
	LongIterations      int64              `json:"long_iterations,omitempty"`
	Rate                int                `json:"rate_per_second"`
	AffectedRate        int                `json:"affected_rate_per_second"`
	Concurrency         int                `json:"concurrency"`
	StartDelayNS        int64              `json:"start_delay_ns"`
	PhaseOffsetNS       int64              `json:"phase_offset_ns"`
	DurationNS          int64              `json:"duration_ns"`
	StartedAtUTC        time.Time          `json:"started_at_utc"`
	StartedMonotonicNS  *int64             `json:"started_monotonic_ns,omitempty"`
	FinishedAtUTC       time.Time          `json:"finished_at_utc"`
	ElapsedNS           int64              `json:"elapsed_ns"`
	PhaseWindows        []PhaseWindow      `json:"phase_windows"`
	StopReason          string             `json:"stop_reason"`
	DigestValid         bool               `json:"digest_valid"`
	DigestFailure       string             `json:"digest_failure,omitempty"`
	PrimaryTemplateIDs  []TemplateID       `json:"primary_template_ids"`
	AffectedTemplateIDs []TemplateID       `json:"affected_template_ids"`
	PeerTemplateIDs     []TemplateID       `json:"peer_template_ids,omitempty"`
	Connections         []ConnectionRecord `json:"connections"`
	Templates           []TemplateRecord   `json:"templates"`
	Executions          []ExecutionRecord  `json:"executions"`
	Actual              Counts             `json:"actual"`
	Cleanup             CleanupRecord      `json:"cleanup"`
}

type templateDefinition struct {
	id   TemplateID
	role Role
	sql  string
}

func workloadTemplates(cfg Config, target Target) []templateDefinition {
	qualifiedTable := quoteIdentifier(target.Database) + "." + quoteIdentifier(cfg.Table)
	switch cfg.Scenario {
	case ScenarioLong:
		return []templateDefinition{{
			id:   TemplateLongQuery,
			role: RolePrimary,
			sql:  "SELECT BENCHMARK(?, SHA2(?, 256))",
		}}
	case ScenarioIndexed:
		return []templateDefinition{{
			id:   TemplateIndexedLookup,
			role: RolePrimary,
			sql:  "SELECT id, value FROM " + qualifiedTable + " WHERE id = ?",
		}}
	case ScenarioMixed:
		return []templateDefinition{
			{
				id:   TemplateIndexedLookup,
				role: RolePrimary,
				sql:  "SELECT id, value FROM " + qualifiedTable + " WHERE id = ?",
			},
			{
				id:   TemplateAffectedScan,
				role: RoleAffected,
				sql:  "SELECT COUNT(*) FROM " + qualifiedTable + " WHERE bucket = ?",
			},
		}
	case ScenarioIndistinguishable:
		return []templateDefinition{
			{
				id:   TemplateIndistinguishableA,
				role: RolePeer,
				sql:  "SELECT COUNT(value) FROM " + qualifiedTable + " WHERE bucket >= ?",
			},
			{
				id:   TemplateIndistinguishableB,
				role: RolePeer,
				sql:  "SELECT COUNT(id) FROM " + qualifiedTable + " WHERE bucket >= ?",
			},
		}
	default:
		return nil
	}
}

func quoteIdentifier(identifier string) string {
	return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
}

func writeTruth(path string, truth Truth) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(truth, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')

	temp, err := os.CreateTemp(directory, ".loadgen-truth-*.tmp")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)

	if _, err := temp.Write(encoded); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(tempPath, path)
}
