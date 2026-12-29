package livebudget

import (
	"context"
	"errors"
	"strings"
	"time"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/model"
)

const (
	EvidenceModeLive           = "live_isolated_mysql"
	FixedPressureTemplateBytes = 4096
)

var ErrInvalidOptions = errors.New("invalid live budget options")

type PressureOptions struct {
	Connections    int
	Templates      int
	Interval       time.Duration
	StartupTimeout time.Duration
	TemplateBytes  int
}

type Options struct {
	InstanceID       string
	CollectorDSN     string
	LoadDSN          string
	Database         string
	Seed             uint64
	NormalDuration   time.Duration
	TriggerTimeout   time.Duration
	DenseDuration    time.Duration
	RecoveryDuration time.Duration
	TriggerEvidence  string
	Pressure         PressureOptions
}

type TaskExecutor interface {
	RunTask(ctx context.Context, kind string) (budget.TaskResult, error)
	Close() error
}

type PressureStats struct {
	Connections     int    `json:"connections"`
	Templates       int    `json:"templates"`
	IntervalNS      int64  `json:"interval_ns"`
	TemplateBytes   int    `json:"template_bytes"`
	ExecutedQueries uint64 `json:"executed_queries"`
	QueryErrors     uint64 `json:"query_errors"`
	Running         bool   `json:"running"`
}

type PressureController interface {
	Start(ctx context.Context) error
	Stop() error
	Stats() PressureStats
}

type Dependencies struct {
	Clock        budget.Clock
	Tasks        TaskExecutor
	Pressure     PressureController
	AgentMetrics func() model.BudgetAgentOverhead
}

type Check struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Reason string `json:"reason"`
}

type Config struct {
	Seed                  uint64 `json:"seed"`
	NormalDurationNS      int64  `json:"normal_duration_ns"`
	TriggerTimeoutNS      int64  `json:"trigger_timeout_ns"`
	DenseDurationNS       int64  `json:"dense_duration_ns"`
	RecoveryDurationNS    int64  `json:"recovery_duration_ns"`
	PressureConnections   int    `json:"pressure_connections"`
	PressureTemplates     int    `json:"pressure_templates"`
	PressureIntervalNS    int64  `json:"pressure_interval_ns"`
	PressureTemplateBytes int    `json:"pressure_template_bytes"`
	TriggerEvidence       string `json:"trigger_evidence"`
}

type Observed struct {
	NormalBaseline bool `json:"normal_baseline"`
	TimeoutExit    bool `json:"timeout_exit"`
	HistoryOff     bool `json:"history_off"`
	SummarySlow    bool `json:"summary_slow"`
	Recovery       bool `json:"recovery"`
}

type Result struct {
	SchemaVersion string                   `json:"schema_version"`
	RuleVersion   string                   `json:"rule_version"`
	EvidenceMode  string                   `json:"evidence_mode"`
	Status        string                   `json:"status"`
	GeneratedAt   time.Time                `json:"generated_at"`
	InstanceID    string                   `json:"instance_id"`
	Config        Config                   `json:"config"`
	Checks        []Check                  `json:"checks"`
	Observed      Observed                 `json:"observed"`
	Pressure      PressureStats            `json:"pressure"`
	BudgetReport  model.BudgetReport       `json:"budget_report"`
	ReplayReport  model.BudgetReplayReport `json:"replay_report"`
	Transcript    model.BudgetReplayRecord `json:"transcript"`
}

func normalizeOptions(options Options) (Options, error) {
	options.InstanceID = strings.TrimSpace(options.InstanceID)
	if options.InstanceID == "" {
		return Options{}, ErrInvalidOptions
	}
	if options.NormalDuration <= 0 {
		options.NormalDuration = 5 * time.Second
	}
	if options.TriggerTimeout <= 0 {
		options.TriggerTimeout = 45 * time.Second
	}
	if options.DenseDuration <= 0 {
		options.DenseDuration = 30 * time.Second
	}
	if options.RecoveryDuration <= 0 {
		options.RecoveryDuration = 60 * time.Second
	}
	if options.Pressure.Connections < 2 {
		return Options{}, ErrInvalidOptions
	}
	if options.Pressure.Templates < 1 {
		return Options{}, ErrInvalidOptions
	}
	if options.Pressure.Interval < 0 {
		return Options{}, ErrInvalidOptions
	}
	if options.Pressure.Interval == 0 {
		options.Pressure.Interval = 10 * time.Millisecond
	}
	if options.Pressure.TemplateBytes != 0 &&
		options.Pressure.TemplateBytes != FixedPressureTemplateBytes {
		return Options{}, ErrInvalidOptions
	}
	if options.Pressure.StartupTimeout <= 0 {
		options.Pressure.StartupTimeout = 15 * time.Second
	}
	if options.TriggerEvidence == "" {
		options.TriggerEvidence = model.BudgetEvidenceConnection
	}
	if !validTriggerEvidence(options.TriggerEvidence) {
		return Options{}, ErrInvalidOptions
	}
	return options, nil
}

func validTriggerEvidence(value string) bool {
	switch value {
	case model.BudgetEvidenceCPU,
		model.BudgetEvidenceLock,
		model.BudgetEvidenceIO,
		model.BudgetEvidenceConnection,
		model.BudgetEvidenceWorkload,
		model.BudgetEvidenceApp:
		return true
	default:
		return false
	}
}
