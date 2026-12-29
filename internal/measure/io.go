package measure

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
)

type OverheadReportInput struct {
	Config ExperimentConfig `json:"config"`
	Cycles []CycleSample    `json:"cycles"`
}

type AuditInput struct {
	Connections           int                `json:"connections"`
	Templates             int                `json:"templates"`
	Statements            []string           `json:"statements"`
	Evidence              []RawAuditLine     `json:"evidence,omitempty"`
	Scales                []AuditScaleSample `json:"scales,omitempty"`
	RequireServerEvidence bool               `json:"require_server_evidence,omitempty"`
}

type BudgetInput struct {
	Start               string                  `json:"start,omitempty"`
	StartMonotonicNS    int64                   `json:"start_monotonic_ns,omitempty"`
	Seed                uint64                  `json:"seed,omitempty"`
	DenseDurationNS     int64                   `json:"dense_duration_ns,omitempty"`
	RecoveryDurationNS  int64                   `json:"recovery_duration_ns,omitempty"`
	SlowQueryDurationNS int64                   `json:"slow_query_duration_ns,omitempty"`
	SlowQueryRounds     int                     `json:"slow_query_rounds,omitempty"`
	RecoveryHoldNS      int64                   `json:"recovery_hold_ns,omitempty"`
	TriggerEvidence     []string                `json:"trigger_evidence,omitempty"`
	SlowTaskKind        string                  `json:"slow_task_kind,omitempty"`
	FaultMode           string                  `json:"fault_mode,omitempty"`
	SelfMetrics         []BudgetInputSelfMetric `json:"self_metrics,omitempty"`
	UseLinuxSelfReader  bool                    `json:"use_linux_self_reader,omitempty"`
}

type BudgetInputSelfMetric struct {
	CPUTicks            *uint64  `json:"cpu_ticks,omitempty"`
	ClockTicksPerSecond *uint64  `json:"clock_ticks_per_second,omitempty"`
	CPUCores            *float64 `json:"cpu_cores,omitempty"`
	MemoryBytes         *uint64  `json:"memory_bytes,omitempty"`
	RSSBytes            *uint64  `json:"rss_bytes,omitempty"`
	Missing             []string `json:"missing,omitempty"`
}

func RunOverheadInput(input OverheadReportInput) (OverheadExperimentReport, error) {
	return BuildOverheadExperiment(input.Config, input.Cycles)
}

func RunAuditInput(input AuditInput) (QueryAuditRecord, error) {
	return AuditQueryBatch(QueryAuditInput{
		Connections:           input.Connections,
		Templates:             input.Templates,
		Statements:            input.Statements,
		Evidence:              input.Evidence,
		Scales:                input.Scales,
		RequireServerEvidence: input.RequireServerEvidence,
	})
}

func ReadAuditInputFile(path string) (AuditInput, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AuditInput{}, err
	}
	var input AuditInput
	if err := decodeStrictJSON(data, &input); err != nil {
		return AuditInput{}, err
	}
	return input, nil
}

func ReadOverheadInputFile(path string) (OverheadReportInput, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return OverheadReportInput{}, err
	}
	var input OverheadReportInput
	if err := decodeStrictJSON(data, &input); err != nil {
		return OverheadReportInput{}, err
	}
	return input, nil
}

func ReadBudgetInputFile(path string) (BudgetProfileInput, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return BudgetProfileInput{}, err
	}
	var wire BudgetInput
	if err := decodeStrictJSON(data, &wire); err != nil {
		return BudgetProfileInput{}, err
	}
	input := BudgetProfileInput{
		StartMonotonicNS:     wire.StartMonotonicNS,
		Seed:                 wire.Seed,
		DenseDuration:        durationFromNS(wire.DenseDurationNS),
		RecoveryDuration:     durationFromNS(wire.RecoveryDurationNS),
		SlowQueryDuration:    durationFromNS(wire.SlowQueryDurationNS),
		SlowQueryRounds:      wire.SlowQueryRounds,
		RecoveryHoldDuration: durationFromNS(wire.RecoveryHoldNS),
		TriggerEvidence:      wire.TriggerEvidence,
		SlowTaskKind:         wire.SlowTaskKind,
		FaultMode:            wire.FaultMode,
		UseLinuxSelfReader:   wire.UseLinuxSelfReader,
	}
	if strings.TrimSpace(wire.Start) != "" {
		parsed, err := parseTime(wire.Start)
		if err != nil {
			return BudgetProfileInput{}, err
		}
		input.Start = parsed
	}
	for _, metric := range wire.SelfMetrics {
		input.SelfMetrics = append(input.SelfMetrics, modelAgentOverhead(metric))
	}
	return input, nil
}

func WriteReportFile(path string, value any) error {
	if strings.TrimSpace(path) == "" {
		return ErrInvalidExecutionPlan
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}

func decodeStrictJSON(data []byte, target any) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if decoder.More() {
		return errors.New("multiple JSON values")
	}
	return nil
}

func durationFromNS(value int64) time.Duration {
	return time.Duration(value)
}

func parseTime(value string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, value)
}

func modelAgentOverhead(value BudgetInputSelfMetric) model.BudgetAgentOverhead {
	return model.BudgetAgentOverhead{
		CPUTicks:            value.CPUTicks,
		ClockTicksPerSecond: value.ClockTicksPerSecond,
		CPUCores:            value.CPUCores,
		MemoryBytes:         value.MemoryBytes,
		RSSBytes:            value.RSSBytes,
		Missing:             append([]string(nil), value.Missing...),
	}
}
