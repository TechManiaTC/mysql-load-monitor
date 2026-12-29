package measure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"time"
)

const (
	SchemaVersion = "1"
	RuleVersion   = "measure-v1"
)

var (
	ErrInvalidConfig        = errors.New("invalid experiment config")
	ErrInvalidSample        = errors.New("invalid experiment sample")
	ErrTargetPortPreferred  = errors.New("target port 3306 is forbidden")
	ErrIsolationRequired    = errors.New("explicit isolated target confirmation required")
	ErrInvalidExecutionPlan = errors.New("invalid execution plan")
)

type Status string

const (
	StatusPass         Status = "pass"
	StatusFail         Status = "fail"
	StatusUndetermined Status = "undetermined"
)

type Mode string

const (
	ModeOff            Mode = "off"
	ModeDatabaseNormal Mode = "database_normal"
	ModeDatabaseAndApp Mode = "database_and_app"
	ModeDatabaseHigh   Mode = "database_high"
)

var allModes = []Mode{ModeOff, ModeDatabaseNormal, ModeDatabaseHigh}
var ticket31Modes = []Mode{
	ModeOff,
	ModeDatabaseNormal,
	ModeDatabaseAndApp,
	ModeDatabaseHigh,
}

func (mode Mode) valid() bool {
	return mode == ModeOff ||
		mode == ModeDatabaseNormal ||
		mode == ModeDatabaseAndApp ||
		mode == ModeDatabaseHigh
}

type SamplingConfig struct {
	MaxVariancePct       float64 `json:"max_variance_pct"`
	RequiredRounds       int     `json:"required_rounds"`
	MinRoundsForDecision int     `json:"min_rounds_for_decision"`
}

type ExperimentConfig struct {
	ExperimentID         string         `json:"experiment_id"`
	InstanceID           string         `json:"instance_id"`
	Modes                []Mode         `json:"modes,omitempty"`
	GateModes            []Mode         `json:"gate_modes,omitempty"`
	CollectionScope      string         `json:"collection_scope,omitempty"`
	ReducedScope         string         `json:"reduced_scope,omitempty"`
	SelectiveRetest      bool           `json:"selective_retest,omitempty"`
	RequireAgentChain    bool           `json:"require_agent_chain,omitempty"`
	RoundsPerMode        int            `json:"rounds_per_mode"`
	RetestRoundsPerMode  int            `json:"retest_rounds_per_mode"`
	Seed                 uint64         `json:"seed"`
	ArrivalRate          float64        `json:"arrival_rate_per_second"`
	DurationNS           int64          `json:"duration_ns"`
	Workload             string         `json:"workload"`
	DataState            string         `json:"data_state"`
	CacheState           string         `json:"cache_state"`
	BaselineP95NS        int64          `json:"baseline_p95_ns,omitempty"`
	BaselineThroughput   float64        `json:"baseline_throughput_per_second,omitempty"`
	TargetThroughputDrop float64        `json:"target_throughput_drop_pct"`
	TargetP95Increase    float64        `json:"target_p95_increase_pct"`
	Sampling             SamplingConfig `json:"sampling"`
}

func (config ExperimentConfig) normalized() ExperimentConfig {
	if config.CollectionScope == "" {
		config.CollectionScope = "full"
	}
	if config.TargetThroughputDrop == 0 {
		config.TargetThroughputDrop = 2
	}
	if config.TargetP95Increase == 0 {
		config.TargetP95Increase = 5
	}
	if config.Sampling.MaxVariancePct == 0 {
		config.Sampling.MaxVariancePct = 10
	}
	if config.Sampling.RequiredRounds == 0 {
		config.Sampling.RequiredRounds = config.RoundsPerMode
	}
	if config.Sampling.RequiredRounds < 5 {
		config.Sampling.RequiredRounds = 5
	}
	if config.Sampling.MinRoundsForDecision == 0 {
		config.Sampling.MinRoundsForDecision = 3
	}
	return config
}

func (config ExperimentConfig) validate() error {
	if strings.TrimSpace(config.ExperimentID) == "" ||
		strings.TrimSpace(config.InstanceID) == "" ||
		config.RoundsPerMode < 1 ||
		config.RetestRoundsPerMode < 0 ||
		config.ArrivalRate <= 0 ||
		config.DurationNS <= 0 ||
		strings.TrimSpace(config.Workload) == "" ||
		strings.TrimSpace(config.DataState) == "" ||
		strings.TrimSpace(config.CacheState) == "" {
		return ErrInvalidConfig
	}
	normalized := config.normalized()
	if normalized.TargetThroughputDrop < 0 ||
		normalized.TargetP95Increase < 0 ||
		normalized.Sampling.MaxVariancePct <= 0 ||
		normalized.Sampling.MinRoundsForDecision < 1 ||
		normalized.Sampling.RequiredRounds < 5 {
		return ErrInvalidConfig
	}
	modes := config.effectiveModes()
	seen := make(map[Mode]struct{}, len(modes))
	for _, mode := range modes {
		if !mode.valid() {
			return ErrInvalidConfig
		}
		if _, duplicate := seen[mode]; duplicate {
			return ErrInvalidConfig
		}
		seen[mode] = struct{}{}
	}
	for _, mode := range config.GateModes {
		if !mode.valid() || mode == ModeOff {
			return ErrInvalidConfig
		}
		if _, configured := seen[mode]; !configured {
			return ErrInvalidConfig
		}
	}
	if !validCollectionScope(normalized.CollectionScope) ||
		(normalized.ReducedScope != "" &&
			!validCollectionScope(normalized.ReducedScope)) {
		return ErrInvalidConfig
	}
	return nil
}

func validCollectionScope(scope string) bool {
	return scope == "full" || scope == "database_core"
}

func (config ExperimentConfig) effectiveModes() []Mode {
	if len(config.Modes) > 0 {
		return append([]Mode(nil), config.Modes...)
	}
	return append([]Mode(nil), allModes...)
}

func (config ExperimentConfig) gateModeSet() map[Mode]bool {
	gates := make(map[Mode]bool, len(config.GateModes))
	if len(config.GateModes) == 0 {
		for _, mode := range config.effectiveModes() {
			if mode != ModeOff {
				gates[mode] = true
			}
		}
		return gates
	}
	for _, mode := range config.GateModes {
		gates[mode] = true
	}
	return gates
}

func Ticket31Modes() []Mode {
	return append([]Mode(nil), ticket31Modes...)
}

type RoundSpec struct {
	Sequence    int     `json:"sequence"`
	Round       int     `json:"round"`
	Mode        Mode    `json:"mode"`
	Scope       string  `json:"scope,omitempty"`
	ArrivalRate float64 `json:"arrival_rate_per_second"`
	DurationNS  int64   `json:"duration_ns"`
	Workload    string  `json:"workload"`
	DataState   string  `json:"data_state"`
	CacheState  string  `json:"cache_state"`
	Seed        uint64  `json:"seed"`
}

type RequestObservation struct {
	LatencyNS int64 `json:"latency_ns"`
	Error     bool  `json:"error,omitempty"`
}

type CycleCPUCounters struct {
	ClockTicksPerSecond   *uint64 `json:"clock_ticks_per_second,omitempty"`
	MysqldTicksStart      *uint64 `json:"mysqld_ticks_start,omitempty"`
	MysqldTicksEnd        *uint64 `json:"mysqld_ticks_end,omitempty"`
	AgentTicksStart       *uint64 `json:"agent_ticks_start,omitempty"`
	AgentTicksEnd         *uint64 `json:"agent_ticks_end,omitempty"`
	ApplicationTicksStart *uint64 `json:"application_ticks_start,omitempty"`
	ApplicationTicksEnd   *uint64 `json:"application_ticks_end,omitempty"`
}

type CycleMemorySamples struct {
	MysqldRSSBytes      []uint64 `json:"mysqld_rss_bytes,omitempty"`
	AgentRSSBytes       []uint64 `json:"agent_rss_bytes,omitempty"`
	ApplicationRSSBytes []uint64 `json:"application_rss_bytes,omitempty"`
}

type CycleIOCounters struct {
	ReadBytesStart             *uint64 `json:"read_bytes_start,omitempty"`
	ReadBytesEnd               *uint64 `json:"read_bytes_end,omitempty"`
	WriteBytesStart            *uint64 `json:"write_bytes_start,omitempty"`
	WriteBytesEnd              *uint64 `json:"write_bytes_end,omitempty"`
	MysqldReadBytesStart       *uint64 `json:"mysqld_read_bytes_start,omitempty"`
	MysqldReadBytesEnd         *uint64 `json:"mysqld_read_bytes_end,omitempty"`
	MysqldWriteBytesStart      *uint64 `json:"mysqld_write_bytes_start,omitempty"`
	MysqldWriteBytesEnd        *uint64 `json:"mysqld_write_bytes_end,omitempty"`
	AgentReadBytesStart        *uint64 `json:"agent_read_bytes_start,omitempty"`
	AgentReadBytesEnd          *uint64 `json:"agent_read_bytes_end,omitempty"`
	AgentWriteBytesStart       *uint64 `json:"agent_write_bytes_start,omitempty"`
	AgentWriteBytesEnd         *uint64 `json:"agent_write_bytes_end,omitempty"`
	ApplicationReadBytesStart  *uint64 `json:"application_read_bytes_start,omitempty"`
	ApplicationReadBytesEnd    *uint64 `json:"application_read_bytes_end,omitempty"`
	ApplicationWriteBytesStart *uint64 `json:"application_write_bytes_start,omitempty"`
	ApplicationWriteBytesEnd   *uint64 `json:"application_write_bytes_end,omitempty"`
}

type MetricRequestObservation struct {
	StartedMonotonicNS int64  `json:"started_monotonic_ns,omitempty"`
	LatencyNS          int64  `json:"latency_ns"`
	ResponseBytes      int64  `json:"response_bytes"`
	Failed             bool   `json:"failed,omitempty"`
	Status             string `json:"status,omitempty"`
}

type CycleObservation struct {
	Requests             []RequestObservation       `json:"requests"`
	CPU                  CycleCPUCounters           `json:"cpu"`
	Memory               CycleMemorySamples         `json:"memory"`
	IO                   CycleIOCounters            `json:"io"`
	ApplicationMetrics   []MetricRequestObservation `json:"application_metrics,omitempty"`
	AgentAcceptedBatches uint64                     `json:"agent_accepted_batches,omitempty"`
	ObservedDurationNS   int64                      `json:"observed_duration_ns,omitempty"`
	Missing              []string                   `json:"missing,omitempty"`
}

type CycleSample struct {
	Sequence    int              `json:"sequence"`
	Round       int              `json:"round"`
	Mode        Mode             `json:"mode"`
	StartedAt   time.Time        `json:"started_at"`
	DurationNS  int64            `json:"duration_ns"`
	Spec        RoundSpec        `json:"assumptions"`
	Observation CycleObservation `json:"observation"`
}

type OverheadCollector interface {
	Collect(ctx context.Context, spec RoundSpec) (CycleObservation, error)
}

type CycleClock interface {
	Now() (time.Time, int64)
}

func RunOverheadExperiment(
	ctx context.Context,
	config ExperimentConfig,
	collector OverheadCollector,
	clock CycleClock,
) (OverheadExperimentReport, error) {
	config = config.normalized()
	if err := config.validate(); err != nil {
		return OverheadExperimentReport{}, err
	}
	if collector == nil || clock == nil {
		return OverheadExperimentReport{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}

	modes := config.effectiveModes()
	cycles := make([]CycleSample, 0, len(modes)*config.RoundsPerMode)
	order := InterleavedOrder(config.RoundsPerMode, modes)
	for index, mode := range order {
		sequence := len(cycles) + 1
		round := index/len(modes) + 1
		sample, err := collectOverheadCycle(
			ctx,
			config,
			collector,
			clock,
			sequence,
			round,
			mode,
			config.CollectionScope,
		)
		if err != nil {
			return OverheadExperimentReport{}, err
		}
		cycles = append(cycles, sample)
	}
	initial, err := BuildOverheadExperiment(config, cycles)
	if err != nil {
		return OverheadExperimentReport{}, err
	}
	initialStatus := initial.Status
	initialReasons := retestReasons(initial)
	if !initial.RetestRequired || config.RetestRoundsPerMode == 0 {
		return initial, nil
	}

	plan := retestPlanItems(config, modes, initial)
	if len(plan) == 0 {
		return initial, nil
	}
	retestOrder := interleavedRetestOrder(config.RetestRoundsPerMode, plan)
	for index, item := range retestOrder {
		sequence := len(cycles) + 1
		round := config.RoundsPerMode + index/len(plan) + 1
		sample, err := collectOverheadCycle(
			ctx,
			config,
			collector,
			clock,
			sequence,
			round,
			item.Mode,
			item.Scope,
		)
		if err != nil {
			return OverheadExperimentReport{}, err
		}
		cycles = append(cycles, sample)
	}
	final, err := BuildOverheadExperiment(config, cycles)
	if err != nil {
		return OverheadExperimentReport{}, err
	}
	modesAdded := uniquePlanModes(plan)
	roundsByMode := make(map[Mode]int, len(modesAdded))
	reducedModes := make([]Mode, 0)
	for _, mode := range modesAdded {
		roundsByMode[mode] = config.RetestRoundsPerMode
	}
	for _, item := range plan {
		if item.Scope != config.CollectionScope {
			reducedModes = append(reducedModes, item.Mode)
		}
	}
	final.Retest = RetestSummary{
		Triggered:          true,
		InitialStatus:      initialStatus,
		InitialReasons:     initialReasons,
		InitialModes:       append([]ModeResult(nil), initial.Modes...),
		Modes:              modesAdded,
		RoundsAddedPerMode: config.RetestRoundsPerMode,
		RoundsAddedByMode:  roundsByMode,
		ScopeReducedModes:  sortedUniqueModes(reducedModes),
		FinalStatus:        final.Status,
		RetestRequired:     final.RetestRequired,
	}
	return final, nil
}

type retestPlanItem struct {
	Mode  Mode
	Scope string
}

func retestPlanItems(
	config ExperimentConfig,
	modes []Mode,
	initial OverheadExperimentReport,
) []retestPlanItem {
	if !config.SelectiveRetest {
		plan := make([]retestPlanItem, 0, len(modes))
		for _, mode := range modes {
			plan = append(plan, retestPlanItem{
				Mode:  mode,
				Scope: config.CollectionScope,
			})
		}
		return plan
	}
	initialByMode := make(map[Mode]ModeResult, len(initial.Modes))
	for _, result := range initial.Modes {
		initialByMode[result.Mode] = result
	}
	gates := config.gateModeSet()
	baselineNeedsRetest := initialByMode[ModeOff].RetestRequired
	plan := make([]retestPlanItem, 0, len(modes))
	added := make(map[Mode]bool, len(modes))
	addMode := func(mode Mode, scope string) {
		if added[mode] {
			return
		}
		added[mode] = true
		plan = append(plan, retestPlanItem{Mode: mode, Scope: scope})
	}
	if baselineNeedsRetest {
		addMode(ModeOff, config.CollectionScope)
		for _, mode := range modes {
			if !gates[mode] {
				continue
			}
			result := initialByMode[mode]
			if result.Reason == "baseline_variation_too_high" {
				addMode(mode, config.CollectionScope)
			}
		}
	}
	for _, mode := range modes {
		result := initialByMode[mode]
		if !result.RetestRequired {
			continue
		}
		scope := config.CollectionScope
		if result.Reason == "target_exceeded" &&
			config.ReducedScope != "" &&
			config.ReducedScope != config.CollectionScope {
			scope = config.ReducedScope
		}
		addMode(mode, scope)
	}
	return plan
}

func interleavedRetestOrder(
	rounds int,
	plan []retestPlanItem,
) []retestPlanItem {
	if rounds < 1 || len(plan) == 0 {
		return []retestPlanItem{}
	}
	order := make([]retestPlanItem, 0, rounds*len(plan))
	for round := 0; round < rounds; round++ {
		if round%2 == 0 {
			order = append(order, plan...)
			continue
		}
		for index := len(plan) - 1; index >= 0; index-- {
			order = append(order, plan[index])
		}
	}
	return order
}

func uniquePlanModes(plan []retestPlanItem) []Mode {
	output := make([]Mode, 0, len(plan))
	seen := make(map[Mode]bool, len(plan))
	for _, item := range plan {
		if seen[item.Mode] {
			continue
		}
		seen[item.Mode] = true
		output = append(output, item.Mode)
	}
	return output
}

func sortedUniqueModes(values []Mode) []Mode {
	seen := make(map[Mode]bool, len(values))
	output := make([]Mode, 0, len(values))
	for _, value := range values {
		if seen[value] {
			continue
		}
		seen[value] = true
		output = append(output, value)
	}
	return output
}

func collectOverheadCycle(
	ctx context.Context,
	config ExperimentConfig,
	collector OverheadCollector,
	clock CycleClock,
	sequence int,
	round int,
	mode Mode,
	scope string,
) (CycleSample, error) {
	spec := RoundSpec{
		Sequence:    sequence,
		Round:       round,
		Mode:        mode,
		Scope:       scope,
		ArrivalRate: config.ArrivalRate,
		DurationNS:  config.DurationNS,
		Workload:    config.Workload,
		DataState:   config.DataState,
		CacheState:  config.CacheState,
		Seed:        config.Seed + uint64(sequence),
	}
	startedAt, startMono := clock.Now()
	observation, err := collector.Collect(ctx, spec)
	if err != nil {
		return CycleSample{}, err
	}
	_, endMono := clock.Now()
	if startedAt.IsZero() || endMono <= startMono {
		return CycleSample{}, fmt.Errorf("%w: invalid cycle clock sequence %d", ErrInvalidSample, sequence)
	}
	return CycleSample{
		Sequence:    sequence,
		Round:       round,
		Mode:        mode,
		StartedAt:   startedAt.UTC(),
		DurationNS:  endMono - startMono,
		Spec:        spec,
		Observation: observation,
	}, nil
}

type RunSample struct {
	Sequence                int       `json:"sequence"`
	Round                   int       `json:"round"`
	Mode                    Mode      `json:"mode"`
	Scope                   string    `json:"scope"`
	StartedAt               time.Time `json:"started_at"`
	DurationNS              int64     `json:"duration_ns"`
	ThroughputPerSecond     *float64  `json:"throughput_per_second"`
	P50NS                   *int64    `json:"p50_ns"`
	P95NS                   *int64    `json:"p95_ns"`
	P99NS                   *int64    `json:"p99_ns"`
	MysqldCPUCores          *float64  `json:"mysqld_cpu_cores"`
	AgentCPUCores           *float64  `json:"agent_cpu_cores"`
	ApplicationCPUCores     *float64  `json:"application_cpu_cores"`
	MysqldRSSBytes          *float64  `json:"mysqld_rss_bytes"`
	AgentRSSBytes           *float64  `json:"agent_rss_bytes"`
	ApplicationRSSBytes     *float64  `json:"application_rss_bytes"`
	ReadBytes               *uint64   `json:"read_bytes"`
	WriteBytes              *uint64   `json:"write_bytes"`
	MysqldReadBytes         *uint64   `json:"mysqld_read_bytes"`
	MysqldWriteBytes        *uint64   `json:"mysqld_write_bytes"`
	AgentReadBytes          *uint64   `json:"agent_read_bytes"`
	AgentWriteBytes         *uint64   `json:"agent_write_bytes"`
	ApplicationReadBytes    *uint64   `json:"application_read_bytes"`
	ApplicationWriteBytes   *uint64   `json:"application_write_bytes"`
	MetricRequestCount      uint64    `json:"metric_request_count"`
	MetricFailureCount      uint64    `json:"metric_failure_count"`
	MetricLatencyP95NS      *int64    `json:"metric_latency_p95_ns"`
	MetricResponseBytesMean *float64  `json:"metric_response_bytes_mean"`
	AgentAcceptedBatches    uint64    `json:"agent_accepted_batches"`
	ErrorCount              uint64    `json:"error_count"`
	Completed               uint64    `json:"completed"`
	Missing                 []string  `json:"missing"`
}

type Statistics struct {
	Count       int     `json:"count"`
	Mean        float64 `json:"mean"`
	Min         float64 `json:"min"`
	Max         float64 `json:"max"`
	Stddev      float64 `json:"stddev"`
	VariancePct float64 `json:"variance_pct"`
}

type ModeResult struct {
	Mode                    Mode       `json:"mode"`
	Scope                   string     `json:"scope"`
	Gate                    bool       `json:"gate"`
	Rounds                  int        `json:"rounds"`
	MissingSamples          int        `json:"missing_samples"`
	Status                  Status     `json:"status"`
	Reason                  string     `json:"reason"`
	Throughput              Statistics `json:"throughput_per_second"`
	P50NS                   Statistics `json:"p50_ns"`
	P95NS                   Statistics `json:"p95_ns"`
	P99NS                   Statistics `json:"p99_ns"`
	MysqldCPUCores          Statistics `json:"mysqld_cpu_cores"`
	AgentCPUCores           Statistics `json:"agent_cpu_cores"`
	ApplicationCPUCores     Statistics `json:"application_cpu_cores"`
	MysqldRSSBytes          Statistics `json:"mysqld_rss_bytes"`
	AgentRSSBytes           Statistics `json:"agent_rss_bytes"`
	ApplicationRSSBytes     Statistics `json:"application_rss_bytes"`
	ReadBytes               Statistics `json:"read_bytes"`
	WriteBytes              Statistics `json:"write_bytes"`
	MysqldReadBytes         Statistics `json:"mysqld_read_bytes"`
	MysqldWriteBytes        Statistics `json:"mysqld_write_bytes"`
	AgentReadBytes          Statistics `json:"agent_read_bytes"`
	AgentWriteBytes         Statistics `json:"agent_write_bytes"`
	ApplicationReadBytes    Statistics `json:"application_read_bytes"`
	ApplicationWriteBytes   Statistics `json:"application_write_bytes"`
	MetricRequestCount      uint64     `json:"metric_request_count"`
	MetricFailureCount      uint64     `json:"metric_failure_count"`
	MetricLatencyP95NS      Statistics `json:"metric_latency_p95_ns"`
	MetricResponseBytesMean Statistics `json:"metric_response_bytes_mean"`
	AgentAcceptedBatches    uint64     `json:"agent_accepted_batches"`
	ApplicationRequired     bool       `json:"application_required"`
	Errors                  uint64     `json:"errors"`
	Completed               uint64     `json:"completed"`
	ThroughputDropPct       float64    `json:"throughput_drop_pct"`
	P95IncreasePct          float64    `json:"p95_increase_pct"`
	ThroughputTargetPct     float64    `json:"throughput_target_pct"`
	P95TargetPct            float64    `json:"p95_target_pct"`
	VariationPct            float64    `json:"variation_pct"`
	VariationUndetermined   bool       `json:"variation_undetermined"`
	RetestRequired          bool       `json:"retest_required"`
}

type RetestSummary struct {
	Triggered          bool         `json:"triggered"`
	InitialStatus      Status       `json:"initial_status"`
	InitialReasons     []string     `json:"initial_reasons"`
	InitialModes       []ModeResult `json:"initial_modes,omitempty"`
	Modes              []Mode       `json:"modes,omitempty"`
	RoundsAddedPerMode int          `json:"rounds_added_per_mode"`
	RoundsAddedByMode  map[Mode]int `json:"rounds_added_by_mode,omitempty"`
	ScopeReducedModes  []Mode       `json:"scope_reduced_modes,omitempty"`
	FinalStatus        Status       `json:"final_status"`
	RetestRequired     bool         `json:"retest_required"`
}

type EnvironmentEvidence struct {
	SchemaVersion       string    `json:"schema_version"`
	CapturedAt          time.Time `json:"captured_at"`
	OS                  string    `json:"os"`
	Architecture        string    `json:"architecture"`
	GoVersion           string    `json:"go_version"`
	GitCommit           string    `json:"git_commit"`
	GitDirty            bool      `json:"git_dirty"`
	LoadmonBinarySHA256 string    `json:"loadmon_binary_sha256"`
	AgentBinarySHA256   string    `json:"agent_binary_sha256"`
	ServerBinarySHA256  string    `json:"server_binary_sha256,omitempty"`
	MySQLVersion        string    `json:"mysql_version,omitempty"`
	MySQLImage          string    `json:"mysql_image,omitempty"`
	MySQLImageID        string    `json:"mysql_image_id,omitempty"`
	RuntimeImage        string    `json:"runtime_image,omitempty"`
	RuntimeImageID      string    `json:"runtime_image_id,omitempty"`
	ApplicationImageID  string    `json:"application_image_id,omitempty"`
	IsolationMode       string    `json:"isolation_mode,omitempty"`
	TargetPort          int       `json:"target_port,omitempty"`
	PublishedHostPort   bool      `json:"published_host_port"`
	RandomizedPort      bool      `json:"randomized_port"`
	IndependentNetwork  bool      `json:"independent_network"`
}

type CommandEvidence struct {
	Name string   `json:"name"`
	Args []string `json:"args"`
}

type EvidencePaths struct {
	RawSamples           string `json:"raw_samples,omitempty"`
	TruthDirectory       string `json:"truth_directory,omitempty"`
	AuditDirectory       string `json:"audit_directory,omitempty"`
	EnvironmentFile      string `json:"environment_file,omitempty"`
	ApplicationPreflight string `json:"application_preflight,omitempty"`
}

type ApplicationOverheadSummary struct {
	BaselineMode            Mode    `json:"baseline_mode"`
	ComparedMode            Mode    `json:"compared_mode"`
	ThroughputChangePct     float64 `json:"throughput_change_pct"`
	P95IncreasePct          float64 `json:"p95_increase_pct"`
	MysqldCPUDeltaCores     float64 `json:"mysqld_cpu_delta_cores"`
	AgentCPUDeltaCores      float64 `json:"agent_cpu_delta_cores"`
	ApplicationCPUCores     float64 `json:"application_cpu_cores"`
	MysqldRSSDeltaBytes     float64 `json:"mysqld_rss_delta_bytes"`
	AgentRSSDeltaBytes      float64 `json:"agent_rss_delta_bytes"`
	ApplicationRSSBytes     float64 `json:"application_rss_bytes"`
	MysqldReadBytesDelta    float64 `json:"mysqld_read_bytes_delta"`
	MysqldWriteBytesDelta   float64 `json:"mysqld_write_bytes_delta"`
	AgentReadBytesDelta     float64 `json:"agent_read_bytes_delta"`
	AgentWriteBytesDelta    float64 `json:"agent_write_bytes_delta"`
	ApplicationReadBytes    float64 `json:"application_read_bytes"`
	ApplicationWriteBytes   float64 `json:"application_write_bytes"`
	MetricRequestCount      uint64  `json:"metric_request_count"`
	MetricFailureCount      uint64  `json:"metric_failure_count"`
	MetricLatencyP95NS      float64 `json:"metric_latency_p95_ns"`
	MetricResponseBytesMean float64 `json:"metric_response_bytes_mean"`
}

type OverheadExperimentReport struct {
	SchemaVersion       string                      `json:"schema_version"`
	RuleVersion         string                      `json:"rule_version"`
	ExperimentID        string                      `json:"experiment_id"`
	InstanceID          string                      `json:"instance_id"`
	Config              ExperimentConfig            `json:"config"`
	Status              Status                      `json:"status"`
	Reason              string                      `json:"reason"`
	RetestRequired      bool                        `json:"retest_required"`
	Retest              RetestSummary               `json:"retest"`
	Modes               []ModeResult                `json:"modes"`
	RunOrder            []Mode                      `json:"run_order"`
	Samples             []RunSample                 `json:"samples"`
	GeneratedAt         time.Time                   `json:"generated_at"`
	Environment         *EnvironmentEvidence        `json:"environment,omitempty"`
	Commands            []CommandEvidence           `json:"commands,omitempty"`
	Evidence            *EvidencePaths              `json:"evidence,omitempty"`
	ApplicationOverhead *ApplicationOverheadSummary `json:"application_overhead,omitempty"`
}

func InterleavedOrder(rounds int, modes []Mode) []Mode {
	if rounds < 1 || len(modes) == 0 {
		return []Mode{}
	}
	order := make([]Mode, 0, rounds*len(modes))
	for round := 0; round < rounds; round++ {
		if round%2 == 0 {
			for _, mode := range modes {
				order = append(order, mode)
			}
			continue
		}
		for index := len(modes) - 1; index >= 0; index-- {
			order = append(order, modes[index])
		}
	}
	return order
}

func BuildOverheadExperiment(
	config ExperimentConfig,
	cycles []CycleSample,
) (OverheadExperimentReport, error) {
	config = config.normalized()
	if err := config.validate(); err != nil {
		return OverheadExperimentReport{}, err
	}
	if len(cycles) == 0 {
		return OverheadExperimentReport{}, fmt.Errorf("%w: empty samples", ErrInvalidSample)
	}
	ordered := append([]CycleSample(nil), cycles...)
	sort.SliceStable(ordered, func(left, right int) bool {
		return ordered[left].Sequence < ordered[right].Sequence
	})
	seenSequences := make(map[int]struct{}, len(ordered))
	computed := make([]RunSample, 0, len(ordered))
	for _, cycle := range ordered {
		if _, duplicate := seenSequences[cycle.Sequence]; duplicate {
			return OverheadExperimentReport{}, fmt.Errorf("%w: duplicate sequence %d", ErrInvalidSample, cycle.Sequence)
		}
		seenSequences[cycle.Sequence] = struct{}{}
		if err := validateCycleAssumptions(config, cycle); err != nil {
			return OverheadExperimentReport{}, err
		}
		sample, err := computeRunSample(config, cycle)
		if err != nil {
			return OverheadExperimentReport{}, err
		}
		computed = append(computed, sample)
	}

	modes := config.effectiveModes()
	gates := config.gateModeSet()
	byMode := make(map[Mode][]RunSample, len(modes))
	runOrder := make([]Mode, 0, len(computed))
	finalScope := make(map[Mode]string, len(modes))
	for _, sample := range computed {
		finalScope[sample.Mode] = sample.Scope
	}
	for _, sample := range computed {
		runOrder = append(runOrder, sample.Mode)
		if sample.Scope == finalScope[sample.Mode] {
			byMode[sample.Mode] = append(byMode[sample.Mode], sample)
		}
	}
	results := make([]ModeResult, 0, len(modes))
	for _, mode := range modes {
		result := summarizeMode(mode, byMode[mode], config)
		result.Gate = gates[mode]
		results = append(results, result)
	}
	for index := range results {
		if results[index].Mode == ModeOff {
			evaluateMode(&results[index], ModeResult{}, config)
		}
	}
	baseline := resultForMode(results, ModeOff)
	for index := range results {
		if results[index].Mode != ModeOff {
			evaluateMode(&results[index], baseline, config)
		}
	}
	status, reason, needsRetest := overallVerdict(results)
	generatedAt := time.Time{}
	if len(computed) > 0 {
		generatedAt = computed[len(computed)-1].StartedAt.UTC()
	}
	retest := RetestSummary{
		InitialStatus:  status,
		InitialReasons: retestReasonsFromModes(results),
		FinalStatus:    status,
		RetestRequired: needsRetest,
	}
	applicationOverhead := summarizeApplicationOverhead(results)
	return OverheadExperimentReport{
		SchemaVersion:       SchemaVersion,
		RuleVersion:         RuleVersion,
		ExperimentID:        config.ExperimentID,
		InstanceID:          config.InstanceID,
		Config:              config,
		Status:              status,
		Reason:              reason,
		RetestRequired:      needsRetest,
		Retest:              retest,
		Modes:               results,
		RunOrder:            runOrder,
		Samples:             computed,
		GeneratedAt:         generatedAt,
		ApplicationOverhead: applicationOverhead,
	}, nil
}

func summarizeApplicationOverhead(
	results []ModeResult,
) *ApplicationOverheadSummary {
	normal := resultForMode(results, ModeDatabaseNormal)
	both := resultForMode(results, ModeDatabaseAndApp)
	if normal.Rounds == 0 || both.Rounds == 0 {
		return nil
	}
	summary := &ApplicationOverheadSummary{
		BaselineMode:            ModeDatabaseNormal,
		ComparedMode:            ModeDatabaseAndApp,
		MysqldCPUDeltaCores:     both.MysqldCPUCores.Mean - normal.MysqldCPUCores.Mean,
		AgentCPUDeltaCores:      both.AgentCPUCores.Mean - normal.AgentCPUCores.Mean,
		ApplicationCPUCores:     both.ApplicationCPUCores.Mean,
		MysqldRSSDeltaBytes:     both.MysqldRSSBytes.Mean - normal.MysqldRSSBytes.Mean,
		AgentRSSDeltaBytes:      both.AgentRSSBytes.Mean - normal.AgentRSSBytes.Mean,
		ApplicationRSSBytes:     both.ApplicationRSSBytes.Mean,
		MysqldReadBytesDelta:    both.MysqldReadBytes.Mean - normal.MysqldReadBytes.Mean,
		MysqldWriteBytesDelta:   both.MysqldWriteBytes.Mean - normal.MysqldWriteBytes.Mean,
		AgentReadBytesDelta:     both.AgentReadBytes.Mean - normal.AgentReadBytes.Mean,
		AgentWriteBytesDelta:    both.AgentWriteBytes.Mean - normal.AgentWriteBytes.Mean,
		ApplicationReadBytes:    both.ApplicationReadBytes.Mean,
		ApplicationWriteBytes:   both.ApplicationWriteBytes.Mean,
		MetricRequestCount:      both.MetricRequestCount,
		MetricFailureCount:      both.MetricFailureCount,
		MetricLatencyP95NS:      both.MetricLatencyP95NS.Mean,
		MetricResponseBytesMean: both.MetricResponseBytesMean.Mean,
	}
	if normal.Throughput.Mean > 0 {
		summary.ThroughputChangePct =
			(both.Throughput.Mean - normal.Throughput.Mean) /
				normal.Throughput.Mean * 100
	}
	if normal.P95NS.Mean > 0 {
		summary.P95IncreasePct =
			(both.P95NS.Mean - normal.P95NS.Mean) /
				normal.P95NS.Mean * 100
	}
	return summary
}

func validateCycleAssumptions(
	config ExperimentConfig,
	cycle CycleSample,
) error {
	if cycle.Sequence < 1 ||
		cycle.Round < 1 ||
		!cycle.Mode.valid() ||
		cycle.StartedAt.IsZero() ||
		cycle.DurationNS <= 0 {
		return fmt.Errorf("%w: sequence %d", ErrInvalidSample, cycle.Sequence)
	}
	spec := cycle.Spec
	scope := spec.Scope
	if scope == "" {
		scope = config.CollectionScope
	}
	if !validCollectionScope(scope) ||
		(scope != config.CollectionScope && scope != config.ReducedScope) {
		return fmt.Errorf("%w: scope for sequence %d", ErrInvalidSample, cycle.Sequence)
	}
	if spec.Sequence != cycle.Sequence ||
		spec.Round != cycle.Round ||
		spec.Mode != cycle.Mode ||
		math.Abs(spec.ArrivalRate-config.ArrivalRate) > 1e-9 ||
		spec.DurationNS != config.DurationNS ||
		spec.Workload != config.Workload ||
		spec.DataState != config.DataState ||
		spec.CacheState != config.CacheState {
		return fmt.Errorf("%w: assumptions for sequence %d", ErrInvalidSample, cycle.Sequence)
	}
	return nil
}

func computeRunSample(
	config ExperimentConfig,
	cycle CycleSample,
) (RunSample, error) {
	observation := cycle.Observation
	durationNS := cycle.DurationNS
	if observation.ObservedDurationNS > 0 {
		durationNS = observation.ObservedDurationNS
	}
	if observation.ObservedDurationNS < 0 || durationNS <= 0 {
		return RunSample{}, fmt.Errorf(
			"%w: invalid duration for sequence %d",
			ErrInvalidSample,
			cycle.Sequence,
		)
	}
	sample := RunSample{
		Sequence:             cycle.Sequence,
		Round:                cycle.Round,
		Mode:                 cycle.Mode,
		Scope:                cycle.Spec.Scope,
		StartedAt:            cycle.StartedAt.UTC(),
		DurationNS:           durationNS,
		AgentAcceptedBatches: observation.AgentAcceptedBatches,
		Missing:              []string{},
	}
	if sample.Scope == "" {
		sample.Scope = config.CollectionScope
	}
	if len(observation.Missing) > 0 {
		sample.Missing = append(sample.Missing, "collector_reported_missing")
	}
	durationSeconds := time.Duration(durationNS).Seconds()
	expectedArrivals := config.ArrivalRate * durationSeconds
	count := len(observation.Requests)
	if count == 0 {
		sample.Missing = append(sample.Missing, "requests_missing")
	} else {
		tolerance := math.Max(1, math.Ceil(expectedArrivals*0.01))
		if math.Abs(float64(count)-expectedArrivals) > tolerance {
			sample.Missing = append(sample.Missing, "arrival_rate_mismatch")
		} else {
			latencies := make([]int64, 0, count)
			completed := 0
			errorsCount := 0
			validLatencies := true
			for _, request := range observation.Requests {
				if request.LatencyNS < 0 {
					validLatencies = false
					break
				}
				latencies = append(latencies, request.LatencyNS)
				if request.Error {
					errorsCount++
				} else {
					completed++
				}
			}
			if !validLatencies {
				sample.Missing = append(sample.Missing, "invalid_latency")
			} else {
				sort.Slice(latencies, func(left, right int) bool {
					return latencies[left] < latencies[right]
				})
				throughput := float64(completed) / durationSeconds
				p50 := percentileNearestRank(latencies, 0.50)
				p95 := percentileNearestRank(latencies, 0.95)
				p99 := percentileNearestRank(latencies, 0.99)
				sample.ThroughputPerSecond = &throughput
				sample.P50NS = &p50
				sample.P95NS = &p95
				sample.P99NS = &p99
				sample.Completed = uint64(completed)
				sample.ErrorCount = uint64(errorsCount)
			}
		}
	}

	computeCycleCPU(&sample, observation.CPU, durationSeconds)
	computeCycleMemory(&sample, observation.Memory)
	computeCycleIO(&sample, observation.IO)
	computeApplicationMetrics(&sample, observation.ApplicationMetrics)
	requireApplicationEvidence(&sample, config, cycle.Mode)
	if config.RequireAgentChain &&
		cycle.Mode != ModeOff &&
		observation.AgentAcceptedBatches == 0 {
		sample.Missing = append(sample.Missing, "agent_batches_missing")
	}
	sample.Missing = sortedUniqueStrings(sample.Missing)
	return sample, nil
}

func percentileNearestRank(sorted []int64, probability float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(probability*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func computeCycleCPU(
	sample *RunSample,
	values CycleCPUCounters,
	durationSeconds float64,
) {
	if values.ClockTicksPerSecond == nil || *values.ClockTicksPerSecond == 0 {
		sample.Missing = append(sample.Missing, "cpu_clock_ticks_missing")
		return
	}
	hz := *values.ClockTicksPerSecond
	if values.MysqldTicksStart == nil || values.MysqldTicksEnd == nil {
		sample.Missing = append(sample.Missing, "mysqld_cpu_missing")
	} else if *values.MysqldTicksEnd < *values.MysqldTicksStart {
		sample.Missing = append(sample.Missing, "mysqld_cpu_counter_regression")
	} else {
		cores := float64(*values.MysqldTicksEnd-*values.MysqldTicksStart) /
			float64(hz) / durationSeconds
		sample.MysqldCPUCores = &cores
	}
	if values.AgentTicksStart == nil || values.AgentTicksEnd == nil {
		sample.Missing = append(sample.Missing, "agent_cpu_missing")
	} else if *values.AgentTicksEnd < *values.AgentTicksStart {
		sample.Missing = append(sample.Missing, "agent_cpu_counter_regression")
	} else {
		cores := float64(*values.AgentTicksEnd-*values.AgentTicksStart) /
			float64(hz) / durationSeconds
		sample.AgentCPUCores = &cores
	}
	if values.ApplicationTicksStart != nil && values.ApplicationTicksEnd != nil {
		if *values.ApplicationTicksEnd < *values.ApplicationTicksStart {
			sample.Missing = append(sample.Missing, "application_cpu_counter_regression")
		} else {
			cores := float64(*values.ApplicationTicksEnd-*values.ApplicationTicksStart) /
				float64(hz) / durationSeconds
			sample.ApplicationCPUCores = &cores
		}
	}
}

func computeCycleMemory(sample *RunSample, values CycleMemorySamples) {
	if len(values.MysqldRSSBytes) == 0 {
		sample.Missing = append(sample.Missing, "mysqld_rss_missing")
	} else {
		value := meanUint64(values.MysqldRSSBytes)
		sample.MysqldRSSBytes = &value
	}
	if len(values.AgentRSSBytes) == 0 {
		sample.Missing = append(sample.Missing, "agent_rss_missing")
	} else {
		value := meanUint64(values.AgentRSSBytes)
		sample.AgentRSSBytes = &value
	}
	if len(values.ApplicationRSSBytes) > 0 {
		value := meanUint64(values.ApplicationRSSBytes)
		sample.ApplicationRSSBytes = &value
	}
}

func meanUint64(values []uint64) float64 {
	var total float64
	for _, value := range values {
		total += float64(value)
	}
	return total / float64(len(values))
}

func computeCycleIO(sample *RunSample, values CycleIOCounters) {
	if values.ReadBytesStart == nil || values.ReadBytesEnd == nil {
		sample.Missing = append(sample.Missing, "read_bytes_missing")
	} else if *values.ReadBytesEnd < *values.ReadBytesStart {
		sample.Missing = append(sample.Missing, "read_bytes_counter_regression")
	} else {
		value := *values.ReadBytesEnd - *values.ReadBytesStart
		sample.ReadBytes = &value
	}
	if values.WriteBytesStart == nil || values.WriteBytesEnd == nil {
		sample.Missing = append(sample.Missing, "write_bytes_missing")
	} else if *values.WriteBytesEnd < *values.WriteBytesStart {
		sample.Missing = append(sample.Missing, "write_bytes_counter_regression")
	} else {
		value := *values.WriteBytesEnd - *values.WriteBytesStart
		sample.WriteBytes = &value
	}
	computeProcessIO(
		&sample.MysqldReadBytes,
		&sample.MysqldWriteBytes,
		&sample.Missing,
		"mysqld",
		values.MysqldReadBytesStart,
		values.MysqldReadBytesEnd,
		values.MysqldWriteBytesStart,
		values.MysqldWriteBytesEnd,
	)
	computeProcessIO(
		&sample.AgentReadBytes,
		&sample.AgentWriteBytes,
		&sample.Missing,
		"agent",
		values.AgentReadBytesStart,
		values.AgentReadBytesEnd,
		values.AgentWriteBytesStart,
		values.AgentWriteBytesEnd,
	)
	computeProcessIO(
		&sample.ApplicationReadBytes,
		&sample.ApplicationWriteBytes,
		&sample.Missing,
		"application",
		values.ApplicationReadBytesStart,
		values.ApplicationReadBytesEnd,
		values.ApplicationWriteBytesStart,
		values.ApplicationWriteBytesEnd,
	)
}

func computeProcessIO(
	readTarget **uint64,
	writeTarget **uint64,
	missing *[]string,
	process string,
	readStart,
	readEnd,
	writeStart,
	writeEnd *uint64,
) {
	if readStart == nil || readEnd == nil {
		return
	}
	if *readEnd < *readStart {
		*missing = append(*missing, process+"_read_bytes_counter_regression")
	} else {
		value := *readEnd - *readStart
		*readTarget = &value
	}
	if writeStart == nil || writeEnd == nil {
		return
	}
	if *writeEnd < *writeStart {
		*missing = append(*missing, process+"_write_bytes_counter_regression")
	} else {
		value := *writeEnd - *writeStart
		*writeTarget = &value
	}
}

func computeApplicationMetrics(
	sample *RunSample,
	requests []MetricRequestObservation,
) {
	sample.MetricRequestCount = uint64(len(requests))
	if len(requests) == 0 {
		return
	}
	latencies := make([]int64, 0, len(requests))
	var responseBytes float64
	var failures uint64
	valid := true
	for _, request := range requests {
		if request.LatencyNS < 0 || request.ResponseBytes < 0 {
			valid = false
			break
		}
		latencies = append(latencies, request.LatencyNS)
		responseBytes += float64(request.ResponseBytes)
		if request.Failed {
			failures++
		}
	}
	sample.MetricFailureCount = failures
	if !valid {
		sample.Missing = append(sample.Missing, "invalid_application_metric_observation")
		return
	}
	sort.Slice(latencies, func(left, right int) bool {
		return latencies[left] < latencies[right]
	})
	p95 := percentileNearestRank(latencies, 0.95)
	meanBytes := responseBytes / float64(len(requests))
	sample.MetricLatencyP95NS = &p95
	sample.MetricResponseBytesMean = &meanBytes
}

func requireApplicationEvidence(
	sample *RunSample,
	config ExperimentConfig,
	mode Mode,
) {
	if !config.requiresApplication(mode) {
		return
	}
	if sample.ApplicationCPUCores == nil {
		sample.Missing = append(sample.Missing, "application_cpu_missing")
	}
	if sample.ApplicationRSSBytes == nil {
		sample.Missing = append(sample.Missing, "application_rss_missing")
	}
	if sample.MysqldReadBytes == nil || sample.MysqldWriteBytes == nil {
		sample.Missing = append(sample.Missing, "mysqld_process_io_missing")
	}
	if sample.AgentReadBytes == nil || sample.AgentWriteBytes == nil {
		sample.Missing = append(sample.Missing, "agent_process_io_missing")
	}
	if sample.ApplicationReadBytes == nil || sample.ApplicationWriteBytes == nil {
		sample.Missing = append(sample.Missing, "application_process_io_missing")
	}
	if sample.MetricRequestCount == 0 {
		sample.Missing = append(sample.Missing, "application_metric_requests_missing")
	} else if sample.MetricFailureCount > 0 {
		sample.Missing = append(sample.Missing, "application_metric_request_failed")
	}
}

func (config ExperimentConfig) requiresApplication(mode Mode) bool {
	if mode == ModeDatabaseAndApp {
		return true
	}
	if mode != ModeDatabaseHigh {
		return false
	}
	for _, configured := range config.effectiveModes() {
		if configured == ModeDatabaseAndApp {
			return true
		}
	}
	return false
}

func summarizeMode(
	mode Mode,
	samples []RunSample,
	config ExperimentConfig,
) ModeResult {
	result := ModeResult{
		Mode:                mode,
		Rounds:              len(samples),
		ApplicationRequired: config.requiresApplication(mode),
		ThroughputTargetPct: config.TargetThroughputDrop,
		P95TargetPct:        config.TargetP95Increase,
	}
	result.Scope = config.CollectionScope
	if len(samples) > 0 && samples[0].Scope != "" {
		result.Scope = samples[0].Scope
	}
	var throughput, p50, p95, p99 []float64
	var mysqldCPU, agentCPU, applicationCPU []float64
	var mysqldRSS, agentRSS, applicationRSS, reads, writes []float64
	var mysqldReads, mysqldWrites, agentReads, agentWrites []float64
	var applicationReads, applicationWrites []float64
	var metricLatencyP95, metricResponseBytes []float64
	for _, sample := range samples {
		if len(sample.Missing) > 0 {
			result.MissingSamples++
		}
		appendOptional(&throughput, sample.ThroughputPerSecond)
		appendOptionalInt64(&p50, sample.P50NS)
		appendOptionalInt64(&p95, sample.P95NS)
		appendOptionalInt64(&p99, sample.P99NS)
		appendOptional(&mysqldCPU, sample.MysqldCPUCores)
		appendOptional(&agentCPU, sample.AgentCPUCores)
		appendOptional(&applicationCPU, sample.ApplicationCPUCores)
		appendOptional(&mysqldRSS, sample.MysqldRSSBytes)
		appendOptional(&agentRSS, sample.AgentRSSBytes)
		appendOptional(&applicationRSS, sample.ApplicationRSSBytes)
		appendOptionalUint64(&reads, sample.ReadBytes)
		appendOptionalUint64(&writes, sample.WriteBytes)
		appendOptionalUint64(&mysqldReads, sample.MysqldReadBytes)
		appendOptionalUint64(&mysqldWrites, sample.MysqldWriteBytes)
		appendOptionalUint64(&agentReads, sample.AgentReadBytes)
		appendOptionalUint64(&agentWrites, sample.AgentWriteBytes)
		appendOptionalUint64(&applicationReads, sample.ApplicationReadBytes)
		appendOptionalUint64(&applicationWrites, sample.ApplicationWriteBytes)
		appendOptionalInt64(&metricLatencyP95, sample.MetricLatencyP95NS)
		appendOptional(&metricResponseBytes, sample.MetricResponseBytesMean)
		result.MetricRequestCount += sample.MetricRequestCount
		result.MetricFailureCount += sample.MetricFailureCount
		result.AgentAcceptedBatches += sample.AgentAcceptedBatches
		result.Errors += sample.ErrorCount
		result.Completed += sample.Completed
	}
	result.Throughput = summarize(throughput)
	result.P50NS = summarize(p50)
	result.P95NS = summarize(p95)
	result.P99NS = summarize(p99)
	result.MysqldCPUCores = summarize(mysqldCPU)
	result.AgentCPUCores = summarize(agentCPU)
	result.ApplicationCPUCores = summarize(applicationCPU)
	result.MysqldRSSBytes = summarize(mysqldRSS)
	result.AgentRSSBytes = summarize(agentRSS)
	result.ApplicationRSSBytes = summarize(applicationRSS)
	result.ReadBytes = summarize(reads)
	result.WriteBytes = summarize(writes)
	result.MysqldReadBytes = summarize(mysqldReads)
	result.MysqldWriteBytes = summarize(mysqldWrites)
	result.AgentReadBytes = summarize(agentReads)
	result.AgentWriteBytes = summarize(agentWrites)
	result.ApplicationReadBytes = summarize(applicationReads)
	result.ApplicationWriteBytes = summarize(applicationWrites)
	result.MetricLatencyP95NS = summarize(metricLatencyP95)
	result.MetricResponseBytesMean = summarize(metricResponseBytes)
	result.VariationPct = maxVariation(
		result.Throughput,
		result.P95NS,
		result.MysqldCPUCores,
		result.AgentCPUCores,
		result.ApplicationCPUCores,
		result.MysqldRSSBytes,
		result.AgentRSSBytes,
		result.ApplicationRSSBytes,
		result.ReadBytes,
		result.WriteBytes,
		result.MysqldReadBytes,
		result.MysqldWriteBytes,
		result.AgentReadBytes,
		result.AgentWriteBytes,
		result.ApplicationReadBytes,
		result.ApplicationWriteBytes,
		result.MetricLatencyP95NS,
		result.MetricResponseBytesMean,
	)
	result.VariationUndetermined =
		result.VariationPct > config.Sampling.MaxVariancePct
	return result
}

func appendOptional(values *[]float64, value *float64) {
	if value != nil {
		*values = append(*values, *value)
	}
}

func appendOptionalInt64(values *[]float64, value *int64) {
	if value != nil {
		*values = append(*values, float64(*value))
	}
}

func appendOptionalUint64(values *[]float64, value *uint64) {
	if value != nil {
		*values = append(*values, float64(*value))
	}
}

func evaluateMode(
	result *ModeResult,
	baseline ModeResult,
	config ExperimentConfig,
) {
	requiredRounds := config.Sampling.RequiredRounds
	if requiredRounds < 5 {
		requiredRounds = 5
	}
	if result.Rounds == 0 {
		result.Status = StatusUndetermined
		result.Reason = "missing_rounds"
		return
	}
	if result.Mode != ModeOff {
		computeRelativeChanges(result, &baseline)
	}
	if result.Rounds < requiredRounds {
		result.Status = StatusUndetermined
		result.Reason = "insufficient_rounds"
		return
	}
	if result.MissingSamples > 0 || !modeMetricsComplete(*result, requiredRounds) {
		result.Status = StatusUndetermined
		result.Reason = "missing_samples"
		return
	}
	if result.VariationUndetermined {
		result.Status = StatusUndetermined
		result.Reason = "variation_too_high"
		result.RetestRequired = result.Gate || result.Mode == ModeOff
		return
	}
	if result.Mode == ModeOff {
		result.Status = StatusPass
		result.Reason = "baseline"
		return
	}
	if baseline.Status != StatusPass {
		result.Status = StatusUndetermined
		switch baseline.Reason {
		case "variation_too_high":
			result.Reason = "baseline_variation_too_high"
			result.RetestRequired = result.Gate
		case "missing_samples", "missing_rounds":
			result.Reason = "baseline_missing"
		default:
			result.Reason = "baseline_unavailable"
		}
		return
	}
	if baseline.Throughput.Mean <= 0 || baseline.P95NS.Mean <= 0 {
		result.Status = StatusUndetermined
		result.Reason = "baseline_unavailable"
		return
	}
	if result.ThroughputDropPct > config.TargetThroughputDrop ||
		result.P95IncreasePct > config.TargetP95Increase {
		result.Status = StatusFail
		result.Reason = "target_exceeded"
		result.RetestRequired = result.Gate
		return
	}
	result.Status = StatusPass
	result.Reason = "target_met"
}

func computeRelativeChanges(result, baseline *ModeResult) {
	if result == nil || baseline == nil {
		return
	}
	if baseline.Throughput.Mean > 0 &&
		result.Throughput.Count > 0 {
		result.ThroughputDropPct =
			(baseline.Throughput.Mean - result.Throughput.Mean) /
				baseline.Throughput.Mean * 100
	}
	if baseline.P95NS.Mean > 0 &&
		result.P95NS.Count > 0 {
		result.P95IncreasePct =
			(result.P95NS.Mean - baseline.P95NS.Mean) /
				baseline.P95NS.Mean * 100
	}
}

func modeMetricsComplete(result ModeResult, requiredRounds int) bool {
	counts := []int{
		result.Throughput.Count,
		result.P95NS.Count,
		result.MysqldCPUCores.Count,
		result.AgentCPUCores.Count,
		result.MysqldRSSBytes.Count,
		result.AgentRSSBytes.Count,
		result.ReadBytes.Count,
		result.WriteBytes.Count,
	}
	if result.ApplicationRequired {
		counts = append(counts,
			result.ApplicationCPUCores.Count,
			result.ApplicationRSSBytes.Count,
			result.MysqldReadBytes.Count,
			result.MysqldWriteBytes.Count,
			result.AgentReadBytes.Count,
			result.AgentWriteBytes.Count,
			result.ApplicationReadBytes.Count,
			result.ApplicationWriteBytes.Count,
			result.MetricLatencyP95NS.Count,
			result.MetricResponseBytesMean.Count,
		)
	}
	for _, count := range counts {
		if count < requiredRounds {
			return false
		}
	}
	return true
}

func resultForMode(values []ModeResult, mode Mode) ModeResult {
	for _, value := range values {
		if value.Mode == mode {
			return value
		}
	}
	return ModeResult{Mode: mode, Status: StatusUndetermined, Reason: "missing_rounds"}
}

func overallVerdict(values []ModeResult) (Status, string, bool) {
	status := StatusPass
	reason := "targets_met"
	needsRetest := false
	for _, value := range values {
		if !value.Gate {
			continue
		}
		if value.RetestRequired {
			needsRetest = true
		}
		if value.Mode == ModeOff {
			continue
		}
		if value.Status == StatusFail {
			return StatusFail, "target_exceeded", needsRetest || value.RetestRequired
		}
		if value.Status == StatusUndetermined && status == StatusPass {
			status = StatusUndetermined
			reason = value.Reason
		}
	}
	return status, reason, needsRetest
}

func retestReasons(report OverheadExperimentReport) []string {
	return retestReasonsFromModes(report.Modes)
}

func retestReasonsFromModes(values []ModeResult) []string {
	reasons := make([]string, 0)
	for _, value := range values {
		if value.RetestRequired {
			reasons = append(reasons, value.Reason)
		}
	}
	return sortedUniqueStrings(reasons)
}

func maxVariation(values ...Statistics) float64 {
	maximum := 0.0
	for _, value := range values {
		if value.Count < 2 {
			continue
		}
		if value.VariancePct > maximum {
			maximum = value.VariancePct
		}
	}
	return maximum
}

func summarize(values []float64) Statistics {
	if len(values) == 0 {
		return Statistics{}
	}
	minimum, maximum := values[0], values[0]
	var sum float64
	for _, value := range values {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
		sum += value
	}
	mean := sum / float64(len(values))
	var squared float64
	for _, value := range values {
		delta := value - mean
		squared += delta * delta
	}
	variance := squared / float64(len(values))
	stddev := math.Sqrt(variance)
	variancePct := 0.0
	if math.Abs(mean) > 1e-12 {
		variancePct = stddev / math.Abs(mean) * 100
	}
	return Statistics{
		Count:       len(values),
		Mean:        mean,
		Min:         minimum,
		Max:         maximum,
		Stddev:      stddev,
		VariancePct: variancePct,
	}
}

func sortedUniqueStrings(values []string) []string {
	if len(values) == 0 {
		return []string{}
	}
	sorted := append([]string(nil), values...)
	sort.Strings(sorted)
	output := make([]string, 0, len(sorted))
	for _, value := range sorted {
		if value == "" || (len(output) > 0 && output[len(output)-1] == value) {
			continue
		}
		output = append(output, value)
	}
	return output
}

type IsolationTarget struct {
	Host              string `json:"host"`
	Port              int    `json:"port"`
	Database          string `json:"database"`
	ConfirmedIsolated bool   `json:"confirmed_isolated"`
}

func (target IsolationTarget) validate() error {
	if target.Port == 3306 {
		return ErrTargetPortPreferred
	}
	if !target.ConfirmedIsolated {
		return ErrIsolationRequired
	}
	if target.Port <= 0 || target.Port > 65535 ||
		strings.TrimSpace(target.Host) == "" ||
		strings.TrimSpace(target.Database) == "" {
		return ErrInvalidExecutionPlan
	}
	return nil
}

type OverheadPlan struct {
	ExperimentID  string          `json:"experiment_id"`
	Target        IsolationTarget `json:"target"`
	Modes         []Mode          `json:"modes"`
	RoundsPerMode int             `json:"rounds_per_mode"`
	Duration      time.Duration   `json:"duration"`
	Rate          float64         `json:"rate"`
	Workload      string          `json:"workload"`
	DataState     string          `json:"data_state"`
	CacheState    string          `json:"cache_state"`
}

func (plan OverheadPlan) Validate() error {
	if strings.TrimSpace(plan.ExperimentID) == "" ||
		plan.Duration <= 0 ||
		plan.Rate <= 0 ||
		plan.RoundsPerMode < 1 ||
		strings.TrimSpace(plan.Workload) == "" ||
		strings.TrimSpace(plan.DataState) == "" ||
		strings.TrimSpace(plan.CacheState) == "" ||
		len(plan.Modes) == 0 {
		return ErrInvalidExecutionPlan
	}
	for _, mode := range plan.Modes {
		if !mode.valid() {
			return ErrInvalidExecutionPlan
		}
	}
	return plan.Target.validate()
}

type ExecutionPlan struct {
	SchemaVersion string            `json:"schema_version"`
	RuleVersion   string            `json:"rule_version"`
	DryRun        bool              `json:"dry_run"`
	Command       []string          `json:"command"`
	Environment   map[string]string `json:"environment"`
	Steps         []ExecutionStep   `json:"steps"`
	Notes         []string          `json:"notes"`
}

type ExecutionStep struct {
	Order        int      `json:"order"`
	Mode         Mode     `json:"mode,omitempty"`
	Round        int      `json:"round"`
	Args         []string `json:"args"`
	InputFiles   []string `json:"input_files,omitempty"`
	OutputFiles  []string `json:"output_files,omitempty"`
	Outcome      string   `json:"outcome,omitempty"`
	RetryOnNoise bool     `json:"retry_on_noise,omitempty"`
}

func WriteExecutionPlan(path string, value ExecutionPlan) error {
	if path == "" || value.SchemaVersion == "" || value.RuleVersion == "" {
		return ErrInvalidExecutionPlan
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}

func EncodeExperimentJSON(value OverheadExperimentReport) ([]byte, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}
