package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/livebudget"
	"mysql-load-monitor/internal/liveoverhead"
	"mysql-load-monitor/internal/measure"
	"mysql-load-monitor/internal/model"
)

func runMeasure(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	if len(args) == 0 {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	switch args[0] {
	case "overhead":
		return runMeasureOverhead(args[1:], getenv, stdout, stderr)
	case "audit":
		return runMeasureAudit(args[1:], getenv, stdout, stderr)
	case "budget":
		return runMeasureBudget(args[1:], getenv, stdout, stderr)
	case "security":
		return runMeasureSecurity(args[1:], stdout, stderr)
	default:
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
}

func runMeasureOverhead(
	args []string,
	getenv func(string) string,
	stdout,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon measure overhead", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var (
		inputPath          string
		outputPath         string
		evidenceDir        string
		truthDir           string
		instanceID         string
		experimentID       string
		database           string
		workloadName       string
		dataState          string
		cacheState         string
		live               bool
		targetPID          int
		rounds             int
		retestRounds       int
		rows               int
		concurrency        int
		duration           time.Duration
		rate               float64
		seed               uint64
		confirmIsolation   bool
		agentBinary        string
		agentConfig        string
		serverBinary       string
		applicationPID     int
		collectionScope    string
		reducedScope       string
		preflightOnly      bool
		targetPort         int
		isolationMode      string
		gitCommit          string
		gitDirty           bool
		mysqlVersion       string
		mysqlImage         string
		mysqlImageID       string
		runtimeImage       string
		runtimeImageID     string
		applicationImageID string
	)
	flags.StringVar(&inputPath, "input", "", "overhead experiment input JSON")
	flags.StringVar(&outputPath, "output", "", "frozen report output JSON")
	flags.BoolVar(&live, "live", false, "drive isolated workload and collection cycles")
	flags.BoolVar(
		&confirmIsolation,
		"confirm-isolated",
		false,
		"confirm the target database and port are isolated",
	)
	flags.StringVar(&evidenceDir, "evidence-dir", "", "sanitized audit evidence directory")
	flags.StringVar(&truthDir, "truth-dir", "", "workload truth output directory")
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.StringVar(&experimentID, "experiment-id", "", "experiment ID")
	flags.StringVar(&database, "database", "", "isolated target database")
	flags.StringVar(&workloadName, "workload", "indexed", "fixed workload scenario")
	flags.StringVar(&dataState, "data-state", "indexed-1000-v1", "fixed data state label")
	flags.StringVar(&cacheState, "cache-state", "warm", "fixed cache state label")
	flags.IntVar(&targetPID, "target-pid", 1, "mysqld PID in shared PID namespace")
	flags.IntVar(&rounds, "rounds", 5, "initial rounds per mode")
	flags.IntVar(&retestRounds, "retest-rounds", 5, "additional rounds per mode after exceedance")
	flags.DurationVar(&duration, "duration", 30*time.Second, "duration of each load cycle")
	flags.Float64Var(&rate, "rate", 100, "fixed arrival rate per second")
	flags.IntVar(&rows, "rows", 1_000, "fixed indexed dataset rows")
	flags.IntVar(&concurrency, "concurrency", 4, "workload connection count")
	flags.Uint64Var(&seed, "seed", 1, "fixed workload seed")
	flags.StringVar(&agentBinary, "agent-binary", "", "loadmon-agent binary for real B Agent measurement")
	flags.StringVar(&agentConfig, "agent-config", "", "loadmon-agent JSON configuration")
	flags.StringVar(&serverBinary, "server-binary", "", "loadmon-server binary used for evidence hash")
	flags.IntVar(&applicationPID, "application-pid", 0, "measured application PID in the shared PID namespace")
	flags.StringVar(&collectionScope, "collection-scope", "", "initial collection scope: full or database_core")
	flags.StringVar(&reducedScope, "reduced-scope", "", "reduced scope used only for exceeded normal modes")
	flags.BoolVar(&preflightOnly, "preflight-only", false, "run only a minimal real-agent preflight")
	flags.IntVar(&targetPort, "target-port", 0, "isolated internal MySQL port for evidence")
	flags.StringVar(&isolationMode, "isolation-mode", "", "sanitized isolation mode label")
	flags.StringVar(&gitCommit, "git-commit", "", "measured source commit")
	flags.BoolVar(&gitDirty, "git-dirty", false, "measured source had uncommitted changes")
	flags.StringVar(&mysqlVersion, "mysql-version", "", "isolated MySQL version")
	flags.StringVar(&mysqlImage, "mysql-image", "", "isolated MySQL image")
	flags.StringVar(&mysqlImageID, "mysql-image-id", "", "isolated MySQL image ID or digest")
	flags.StringVar(&runtimeImage, "runtime-image", "", "measurement runtime image")
	flags.StringVar(&runtimeImageID, "runtime-image-id", "", "measurement runtime image ID or digest")
	flags.StringVar(&applicationImageID, "application-image-id", "", "optional application image ID or digest")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return writeMeasureError(stderr, "invalid_arguments", 2)
		}
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || (live && inputPath != "") || (!live && inputPath == "") {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if !live {
		input, err := measure.ReadOverheadInputFile(inputPath)
		if err != nil {
			return writeMeasureError(stderr, "invalid_input", 1)
		}
		report, err := measure.RunOverheadInput(input)
		if err != nil {
			return writeMeasureError(stderr, "invalid_input", 1)
		}
		return writeMeasureReport(stdout, stderr, outputPath, report)
	}

	if strings.TrimSpace(instanceID) == "" ||
		strings.TrimSpace(experimentID) == "" ||
		strings.TrimSpace(evidenceDir) == "" ||
		strings.TrimSpace(truthDir) == "" ||
		targetPID <= 0 ||
		rounds < 1 ||
		retestRounds < 5 ||
		duration <= 0 ||
		rate <= 0 ||
		rows < 1 ||
		concurrency < 1 ||
		strings.TrimSpace(workloadName) == "" ||
		strings.TrimSpace(dataState) == "" ||
		strings.TrimSpace(cacheState) == "" ||
		workloadName != "indexed" ||
		cacheState != "warm" ||
		dataState != fmt.Sprintf("indexed-%d-v1", rows) {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if (strings.TrimSpace(agentBinary) == "") !=
		(strings.TrimSpace(agentConfig) == "") ||
		(preflightOnly && strings.TrimSpace(agentBinary) == "") {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if strings.TrimSpace(agentBinary) != "" {
		if strings.TrimSpace(collectionScope) == "" {
			collectionScope = "full"
		}
		if strings.TrimSpace(reducedScope) == "" {
			reducedScope = "database_core"
		}
		if !validOverheadScope(collectionScope) ||
			(reducedScope != "" && !validOverheadScope(reducedScope)) {
			return writeMeasureError(stderr, "invalid_arguments", 2)
		}
	}
	if targetPort == 3306 {
		return writeMeasureError(stderr, "target_port_3306_forbidden", 2)
	}
	if !confirmIsolation {
		return writeMeasureError(stderr, "isolation_confirmation_required", 2)
	}
	collectorDSN := getenv("LOADMON_MYSQL_DSN")
	loadDSN := getenv("LOADMON_EXPERIMENT_LOAD_DSN")
	if strings.TrimSpace(collectorDSN) == "" ||
		strings.TrimSpace(loadDSN) == "" {
		return writeMeasureError(stderr, "missing_dsn", 2)
	}
	collectorConfig, err := mysql.ParseDSN(collectorDSN)
	if err != nil {
		return writeMeasureError(stderr, "invalid_dsn", 2)
	}
	loadConfig, err := mysql.ParseDSN(loadDSN)
	if err != nil {
		return writeMeasureError(stderr, "invalid_dsn", 2)
	}
	if mysqlConfigUsesPort3306(collectorConfig) ||
		mysqlConfigUsesPort3306(loadConfig) {
		return writeMeasureError(stderr, "target_port_3306_forbidden", 2)
	}
	if strings.TrimSpace(database) == "" {
		database = collectorConfig.DBName
		if strings.TrimSpace(database) == "" {
			return writeMeasureError(stderr, "missing_target_database", 2)
		}
	}

	clock := measure.NewSystemCycleClock()
	var (
		collector      overheadCollector
		agentCollector *liveoverhead.MeasuredAgentOverheadCollector
	)
	if strings.TrimSpace(agentBinary) != "" {
		agentCollector, err = liveoverhead.NewMeasuredAgentRun(
			context.Background(),
			liveoverhead.MeasuredAgentRunOptions{
				LoadDSN:        loadDSN,
				CollectorDSN:   collectorDSN,
				Database:       database,
				Rows:           rows,
				Concurrency:    concurrency,
				TruthDir:       truthDir,
				MysqldPID:      targetPID,
				ApplicationPID: applicationPID,
				Clock:          clock,
				Agent: liveoverhead.CommandMeasuredAgentOptions{
					Executable: agentBinary,
					ConfigPath: agentConfig,
					Stderr:     stderr,
				},
			},
		)
		collector = agentCollector
	} else {
		collector, err = liveoverhead.New(
			liveoverhead.Options{
				LoadDSN:      loadDSN,
				CollectorDSN: collectorDSN,
				Database:     database,
				TargetPID:    targetPID,
				Rows:         rows,
				Concurrency:  concurrency,
				TruthDir:     truthDir,
				Clock:        clock,
			},
		)
	}
	if err != nil {
		return writeMeasureError(stderr, "invalid_input", 1)
	}
	defer collector.Close()

	config := measure.ExperimentConfig{
		ExperimentID:        experimentID,
		InstanceID:          instanceID,
		RoundsPerMode:       rounds,
		RetestRoundsPerMode: retestRounds,
		Seed:                seed,
		ArrivalRate:         rate,
		DurationNS:          int64(duration),
		Workload:            workloadName,
		DataState:           dataState,
		CacheState:          cacheState,
	}
	if strings.TrimSpace(agentBinary) != "" {
		config.Modes = measure.Ticket31Modes()
		config.GateModes = []measure.Mode{
			measure.ModeDatabaseNormal,
			measure.ModeDatabaseAndApp,
		}
		config.CollectionScope = collectionScope
		config.ReducedScope = reducedScope
		config.SelectiveRetest = true
		config.RequireAgentChain = true
	}
	if preflightOnly {
		passed, preflightErr := runOverheadPreflight(
			context.Background(),
			config,
			collector,
			clock,
			evidenceDir,
			applicationPID > 0,
		)
		if preflightErr != nil {
			return writeMeasureError(stderr, "write_failed", 1)
		}
		if !passed {
			return writeMeasureError(stderr, "preflight_failed", 1)
		}
		return 0
	}

	report, runErr := measure.RunOverheadExperiment(
		context.Background(),
		config,
		collector,
		clock,
	)
	evidenceErr := writeLiveAuditEvidence(evidenceDir, collector.AuditRecords())
	if runErr != nil {
		return writeMeasureError(stderr, "measure_failed", 1)
	}
	if evidenceErr != nil {
		return writeMeasureError(stderr, "write_failed", 1)
	}
	if agentCollector != nil {
		if err := populateOverheadEvidence(
			&report,
			agentCollector,
			evidenceDir,
			agentBinary,
			serverBinary,
			agentConfig,
			parameterSet{
				collectionScope:    collectionScope,
				reducedScope:       reducedScope,
				duration:           duration,
				rate:               rate,
				rows:               rows,
				concurrency:        concurrency,
				rounds:             rounds,
				retestRounds:       retestRounds,
				seed:               seed,
				targetPID:          targetPID,
				applicationPID:     applicationPID,
				targetPort:         targetPort,
				isolationMode:      isolationMode,
				gitCommit:          gitCommit,
				gitDirty:           gitDirty,
				mysqlVersion:       mysqlVersion,
				mysqlImage:         mysqlImage,
				mysqlImageID:       mysqlImageID,
				runtimeImage:       runtimeImage,
				runtimeImageID:     runtimeImageID,
				applicationImageID: applicationImageID,
				workloadName:       workloadName,
				dataState:          dataState,
				cacheState:         cacheState,
			},
		); err != nil {
			return writeMeasureError(stderr, "write_failed", 1)
		}
	}
	return writeMeasureReport(stdout, stderr, outputPath, report)
}

type overheadCollector interface {
	measure.OverheadCollector
	AuditRecords() []measure.QueryAuditRecord
	Close() error
}

func validOverheadScope(scope string) bool {
	return scope == "full" || scope == "database_core"
}

type overheadPreflightCheck struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Reason string `json:"reason"`
}

type overheadPreflightObservation struct {
	Sequence                  int          `json:"sequence"`
	Mode                      measure.Mode `json:"mode"`
	Scope                     string       `json:"scope"`
	RequestCount              int          `json:"request_count"`
	ErrorCount                int          `json:"error_count"`
	AgentAcceptedBatches      uint64       `json:"agent_accepted_batches"`
	ApplicationMetricCount    int          `json:"application_metric_count"`
	ApplicationMetricFailures int          `json:"application_metric_failures"`
	HasMysqldCPU              bool         `json:"has_mysqld_cpu"`
	HasAgentCPU               bool         `json:"has_agent_cpu"`
	HasApplicationCPU         bool         `json:"has_application_cpu"`
	HasMysqldRSS              bool         `json:"has_mysqld_rss"`
	HasAgentRSS               bool         `json:"has_agent_rss"`
	HasApplicationRSS         bool         `json:"has_application_rss"`
	HasMysqldIO               bool         `json:"has_mysqld_io"`
	HasAgentIO                bool         `json:"has_agent_io"`
	HasApplicationIO          bool         `json:"has_application_io"`
	Missing                   []string     `json:"missing"`
}

type overheadPreflightReport struct {
	SchemaVersion     string                         `json:"schema_version"`
	RuleVersion       string                         `json:"rule_version"`
	GeneratedAt       time.Time                      `json:"generated_at"`
	Status            string                         `json:"status"`
	ApplicationStatus string                         `json:"application_status"`
	Blockers          []string                       `json:"blockers"`
	Checks            []overheadPreflightCheck       `json:"checks"`
	Observations      []overheadPreflightObservation `json:"observations"`
}

func runOverheadPreflight(
	ctx context.Context,
	config measure.ExperimentConfig,
	collector measure.OverheadCollector,
	clock measure.CycleClock,
	evidenceDir string,
	expectApplication bool,
) (bool, error) {
	durationNS := config.DurationNS
	if durationNS > int64(2*time.Second) {
		durationNS = int64(2 * time.Second)
	}
	checks := make([]overheadPreflightCheck, 0, 8)
	observations := make([]overheadPreflightObservation, 0, 2)
	blockers := make([]string, 0)
	applicationStatus := "not_configured"
	if expectApplication {
		applicationStatus = "unverified"
	} else {
		blockers = append(blockers, "application_binding_missing")
	}
	passed := true
	addCheck := func(name string, ok bool, reason string) {
		checks = append(checks, overheadPreflightCheck{
			Name:   name,
			Passed: ok,
			Reason: reason,
		})
		if !ok {
			passed = false
		}
	}

	runMode := func(sequence int, mode measure.Mode) error {
		spec := measure.RoundSpec{
			Sequence:    sequence,
			Round:       1,
			Mode:        mode,
			Scope:       config.CollectionScope,
			ArrivalRate: config.ArrivalRate,
			DurationNS:  durationNS,
			Workload:    config.Workload,
			DataState:   config.DataState,
			CacheState:  config.CacheState,
			Seed:        config.Seed + uint64(sequence),
		}
		observation, err := collector.Collect(ctx, spec)
		if err != nil {
			return err
		}
		summary := overheadPreflightObservation{
			Sequence:               sequence,
			Mode:                   mode,
			Scope:                  spec.Scope,
			RequestCount:           len(observation.Requests),
			AgentAcceptedBatches:   observation.AgentAcceptedBatches,
			ApplicationMetricCount: len(observation.ApplicationMetrics),
			HasMysqldCPU: observation.CPU.MysqldTicksStart != nil &&
				observation.CPU.MysqldTicksEnd != nil,
			HasAgentCPU: observation.CPU.AgentTicksStart != nil &&
				observation.CPU.AgentTicksEnd != nil,
			HasApplicationCPU: observation.CPU.ApplicationTicksStart != nil &&
				observation.CPU.ApplicationTicksEnd != nil,
			HasMysqldRSS:      len(observation.Memory.MysqldRSSBytes) > 0,
			HasAgentRSS:       len(observation.Memory.AgentRSSBytes) > 0,
			HasApplicationRSS: len(observation.Memory.ApplicationRSSBytes) > 0,
			HasMysqldIO: observation.IO.MysqldReadBytesStart != nil &&
				observation.IO.MysqldReadBytesEnd != nil &&
				observation.IO.MysqldWriteBytesStart != nil &&
				observation.IO.MysqldWriteBytesEnd != nil,
			HasAgentIO: observation.IO.AgentReadBytesStart != nil &&
				observation.IO.AgentReadBytesEnd != nil &&
				observation.IO.AgentWriteBytesStart != nil &&
				observation.IO.AgentWriteBytesEnd != nil,
			HasApplicationIO: observation.IO.ApplicationReadBytesStart != nil &&
				observation.IO.ApplicationReadBytesEnd != nil &&
				observation.IO.ApplicationWriteBytesStart != nil &&
				observation.IO.ApplicationWriteBytesEnd != nil,
			Missing: append([]string(nil), observation.Missing...),
		}
		for _, request := range observation.Requests {
			if request.Error {
				summary.ErrorCount++
			}
		}
		for _, attempt := range observation.ApplicationMetrics {
			if attempt.Failed {
				summary.ApplicationMetricFailures++
			}
		}
		observations = append(observations, summary)
		durationSeconds := time.Duration(durationNS).Seconds()
		expected := config.ArrivalRate * durationSeconds
		tolerance := maxFloat(1, expected*0.01)
		absoluteDifference := float64(summary.RequestCount) - expected
		if absoluteDifference < 0 {
			absoluteDifference = -absoluteDifference
		}
		addCheck(
			"arrival_and_completion_"+string(mode),
			summary.ErrorCount == 0 && absoluteDifference <= tolerance,
			"fixed_arrival_completed",
		)
		addCheck(
			"database_process_"+string(mode),
			summary.HasMysqldCPU &&
				summary.HasAgentCPU &&
				summary.HasMysqldRSS &&
				summary.HasAgentRSS &&
				summary.HasMysqldIO &&
				summary.HasAgentIO,
			"mysqld_and_agent_metrics_present",
		)
		addCheck(
			"agent_chain_"+string(mode),
			summary.AgentAcceptedBatches > 0,
			"accepted_batches_observed",
		)
		return nil
	}

	startedAt := time.Now()
	if err := runMode(1, measure.ModeDatabaseNormal); err != nil {
		return false, err
	}
	if expectApplication {
		if err := runMode(2, measure.ModeDatabaseAndApp); err != nil {
			return false, err
		}
		last := observations[len(observations)-1]
		applicationOK := last.ApplicationMetricCount > 0 &&
			last.ApplicationMetricFailures == 0 &&
			last.HasApplicationCPU &&
			last.HasApplicationRSS &&
			last.HasApplicationIO
		addCheck(
			"application_probe",
			applicationOK,
			"application_metrics_and_process_present",
		)
		if applicationOK {
			applicationStatus = "verified"
		}
	}
	if auditable, ok := collector.(interface {
		AuditRecords() []measure.QueryAuditRecord
	}); ok {
		records := auditable.AuditRecords()
		auditOK := len(records) == len(observations)
		if auditOK {
			for _, record := range records {
				if record.Status != measure.AuditPass {
					auditOK = false
					break
				}
			}
		}
		addCheck("collector_audit", auditOK, "read_only_queries_audited")
	}
	_ = startedAt
	status := "pass"
	if !passed {
		status = "fail"
	}
	report := overheadPreflightReport{
		SchemaVersion:     measure.SchemaVersion,
		RuleVersion:       "overhead-preflight-v1",
		GeneratedAt:       time.Now().UTC(),
		Status:            status,
		ApplicationStatus: applicationStatus,
		Blockers:          blockers,
		Checks:            checks,
		Observations:      observations,
	}
	if err := os.MkdirAll(evidenceDir, 0o755); err != nil {
		return false, err
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return false, err
	}
	data = append(data, '\n')
	if err := os.WriteFile(
		filepath.Join(evidenceDir, "preflight.json"),
		data,
		0o600,
	); err != nil {
		return false, err
	}
	return passed, nil
}

func maxFloat(left, right float64) float64 {
	if left > right {
		return left
	}
	return right
}

type parameterSet struct {
	collectionScope    string
	reducedScope       string
	duration           time.Duration
	rate               float64
	rows               int
	concurrency        int
	rounds             int
	retestRounds       int
	seed               uint64
	targetPID          int
	applicationPID     int
	targetPort         int
	isolationMode      string
	gitCommit          string
	gitDirty           bool
	mysqlVersion       string
	mysqlImage         string
	mysqlImageID       string
	runtimeImage       string
	runtimeImageID     string
	applicationImageID string
	workloadName       string
	dataState          string
	cacheState         string
}

func populateOverheadEvidence(
	report *measure.OverheadExperimentReport,
	collector *liveoverhead.MeasuredAgentOverheadCollector,
	evidenceDir string,
	agentBinary string,
	serverBinary string,
	agentConfig string,
	parameters parameterSet,
) error {
	if report == nil || collector == nil {
		return measure.ErrInvalidExecutionPlan
	}
	if err := os.MkdirAll(evidenceDir, 0o755); err != nil {
		return err
	}
	loadmonPath := "unavailable"
	if executable, err := os.Executable(); err == nil {
		loadmonPath = executable
	}
	environment := &measure.EnvironmentEvidence{
		SchemaVersion:       measure.SchemaVersion,
		CapturedAt:          time.Now().UTC(),
		OS:                  runtime.GOOS,
		Architecture:        runtime.GOARCH,
		GoVersion:           runtime.Version(),
		GitCommit:           safeEvidenceToken(parameters.gitCommit, 64),
		GitDirty:            parameters.gitDirty,
		LoadmonBinarySHA256: fileSHA256(loadmonPath),
		AgentBinarySHA256:   fileSHA256(agentBinary),
		ServerBinarySHA256:  fileSHA256(serverBinary),
		MySQLVersion:        safeEvidenceToken(parameters.mysqlVersion, 64),
		MySQLImage:          safeEvidenceToken(parameters.mysqlImage, 128),
		MySQLImageID:        safeEvidenceToken(parameters.mysqlImageID, 128),
		RuntimeImage:        safeEvidenceToken(parameters.runtimeImage, 128),
		RuntimeImageID:      safeEvidenceToken(parameters.runtimeImageID, 128),
		ApplicationImageID:  safeEvidenceToken(parameters.applicationImageID, 128),
		IsolationMode:       safeEvidenceToken(parameters.isolationMode, 64),
		TargetPort:          parameters.targetPort,
		PublishedHostPort:   false,
		RandomizedPort:      parameters.targetPort > 0 && parameters.targetPort != 3306,
		IndependentNetwork:  parameters.isolationMode == "isolated_container_internal_network",
	}
	report.Environment = environment
	report.Commands = []measure.CommandEvidence{
		{
			Name: "loadmon",
			Args: []string{
				"measure", "overhead", "--live",
				"--confirm-isolated",
				"--instance-id", report.InstanceID,
				"--experiment-id", report.ExperimentID,
				"--rounds", strconv.Itoa(parameters.rounds),
				"--retest-rounds", strconv.Itoa(parameters.retestRounds),
				"--duration", parameters.duration.String(),
				"--rate", strconv.FormatFloat(parameters.rate, 'f', -1, 64),
				"--rows", strconv.Itoa(parameters.rows),
				"--concurrency", strconv.Itoa(parameters.concurrency),
				"--seed", strconv.FormatUint(parameters.seed, 10),
				"--workload", parameters.workloadName,
				"--data-state", parameters.dataState,
				"--cache-state", parameters.cacheState,
				"--collection-scope", parameters.collectionScope,
				"--reduced-scope", parameters.reducedScope,
			},
		},
		{
			Name: "loadmon-agent",
			Args: []string{
				"measure-overhead",
				"--config", filepath.Base(agentConfig),
				"--confirm-isolated",
			},
		},
	}
	rawPath := filepath.Join(evidenceDir, "raw-samples.jsonl")
	if err := writeRawOverheadSamples(rawPath, report.Samples, collector.RawObservations()); err != nil {
		return err
	}
	applicationPreflight := ""
	if parameters.applicationPID > 0 {
		applicationPreflight = "evidence/app-preflight.json"
	}
	report.Evidence = &measure.EvidencePaths{
		RawSamples:           "evidence/raw-samples.jsonl",
		TruthDirectory:       "truth",
		AuditDirectory:       "evidence",
		EnvironmentFile:      "evidence/environment.json",
		ApplicationPreflight: applicationPreflight,
	}
	return nil
}

type rawOverheadSample struct {
	Summary     measure.RunSample        `json:"summary"`
	Observation measure.CycleObservation `json:"observation"`
}

func writeRawOverheadSamples(
	path string,
	samples []measure.RunSample,
	observations map[int]measure.CycleObservation,
) error {
	file, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_TRUNC|os.O_WRONLY,
		0o600,
	)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	for _, sample := range samples {
		observation, ok := observations[sample.Sequence]
		if !ok {
			_ = file.Close()
			return measure.ErrInvalidSample
		}
		if err := encoder.Encode(rawOverheadSample{
			Summary:     sample,
			Observation: observation,
		}); err != nil {
			_ = file.Close()
			return err
		}
	}
	return file.Close()
}

func fileSHA256(path string) string {
	if strings.TrimSpace(path) == "" || path == "unavailable" {
		return "unavailable"
	}
	file, err := os.Open(path)
	if err != nil {
		return "unavailable"
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "unavailable"
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func safeEvidenceToken(value string, limit int) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > limit {
		return "unavailable"
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if (current >= 'a' && current <= 'z') ||
			(current >= 'A' && current <= 'Z') ||
			(current >= '0' && current <= '9') ||
			strings.ContainsRune("._:/@-", rune(current)) {
			continue
		}
		return "unavailable"
	}
	return value
}

func mysqlConfigUsesPort3306(config *mysql.Config) bool {
	if config == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(config.Net)) {
	case "tcp", "tcp4", "tcp6":
	default:
		return false
	}
	if strings.TrimSpace(config.Addr) == "" {
		return true
	}
	_, portText, err := net.SplitHostPort(config.Addr)
	if err != nil {
		return false
	}
	port, err := strconv.Atoi(portText)
	return err == nil && port == 3306
}

func writeLiveAuditEvidence(
	directory string,
	records []measure.QueryAuditRecord,
) error {
	if strings.TrimSpace(directory) == "" {
		return nil
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	for index, record := range records {
		path := filepath.Join(
			directory,
			fmt.Sprintf("audit-cycle-%03d.json", index+1),
		)
		if err := measure.WriteReportFile(path, record); err != nil {
			return err
		}
	}
	return nil
}

func runMeasureAudit(
	args []string,
	getenv func(string) string,
	stdout,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon measure audit", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var (
		inputPath        string
		outputPath       string
		database         string
		live             bool
		confirmIsolation bool
		smallConnections int
		smallTemplates   int
		largeConnections int
		largeTemplates   int
		pressureInterval time.Duration
		startupTimeout   time.Duration
		dwell            time.Duration
	)
	flags.StringVar(&inputPath, "input", "", "query audit input JSON")
	flags.StringVar(&outputPath, "output", "", "sanitized audit output JSON")
	flags.BoolVar(&live, "live", false, "audit collector commands under two isolated database scales")
	flags.BoolVar(&confirmIsolation, "confirm-isolated", false, "confirm the target database and port are isolated")
	flags.StringVar(&database, "database", "", "isolated target database")
	flags.IntVar(&smallConnections, "small-connections", 4, "small scale connection count")
	flags.IntVar(&smallTemplates, "small-templates", 8, "small scale template count")
	flags.IntVar(&largeConnections, "large-connections", 96, "large scale connection count")
	flags.IntVar(&largeTemplates, "large-templates", 512, "large scale template count")
	flags.DurationVar(&pressureInterval, "pressure-interval", 10*time.Millisecond, "delay between pressure queries")
	flags.DurationVar(&startupTimeout, "pressure-startup-timeout", 15*time.Second, "pressure connection timeout")
	flags.DurationVar(&dwell, "dwell", 200*time.Millisecond, "pressure dwell before collector batch")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 ||
		(live && inputPath != "") || (!live && inputPath == "") {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if !live {
		input, err := measure.ReadAuditInputFile(inputPath)
		if err != nil {
			return writeMeasureError(stderr, "invalid_input", 1)
		}
		report, err := measure.RunAuditInput(input)
		if err != nil {
			return writeMeasureError(stderr, "audit_failed", 1)
		}
		return writeMeasureReport(stdout, stderr, outputPath, report)
	}
	if smallConnections < 2 ||
		smallTemplates < 1 ||
		largeConnections < smallConnections*2 ||
		largeTemplates < smallTemplates*2 ||
		pressureInterval < 0 ||
		startupTimeout <= 0 ||
		dwell <= 0 {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if !confirmIsolation {
		return writeMeasureError(stderr, "isolation_confirmation_required", 2)
	}
	collectorDSN, loadDSN, collectorConfig, _, code := isolatedMeasureDSNs(getenv)
	if code != "" {
		return writeMeasureError(stderr, code, 2)
	}
	if strings.TrimSpace(database) == "" {
		database = collectorConfig.DBName
		if strings.TrimSpace(database) == "" {
			return writeMeasureError(stderr, "missing_target_database", 2)
		}
	}
	report, err := livebudget.RunAuditScale(
		context.Background(),
		livebudget.AuditScaleOptions{
			CollectorDSN:     collectorDSN,
			LoadDSN:          loadDSN,
			Database:         database,
			SmallConnections: smallConnections,
			SmallTemplates:   smallTemplates,
			LargeConnections: largeConnections,
			LargeTemplates:   largeTemplates,
			PressureInterval: pressureInterval,
			StartupTimeout:   startupTimeout,
			Dwell:            dwell,
		},
	)
	if err != nil {
		if errors.Is(err, livebudget.ErrInvalidOptions) {
			return writeMeasureError(stderr, "invalid_arguments", 2)
		}
		return writeMeasureError(stderr, "audit_failed", 1)
	}
	return writeMeasureReport(stdout, stderr, outputPath, report)
}

func runMeasureBudget(
	args []string,
	getenv func(string) string,
	stdout,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon measure budget", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var (
		inputPath             string
		outputPath            string
		live                  bool
		confirmIsolation      bool
		instanceID            string
		database              string
		seed                  uint64
		normalDuration        time.Duration
		triggerTimeout        time.Duration
		denseDuration         time.Duration
		recoveryDuration      time.Duration
		triggerEvidence       string
		pressureConnections   int
		pressureTemplates     int
		pressureInterval      time.Duration
		pressureTemplateBytes int
		pressureStartup       time.Duration
	)
	flags.StringVar(&inputPath, "input", "", "budget validation input JSON")
	flags.StringVar(&outputPath, "output", "", "budget validation output JSON")
	flags.BoolVar(&live, "live", false, "run the budget runner against isolated MySQL pressure")
	flags.BoolVar(&confirmIsolation, "confirm-isolated", false, "confirm the target database and port are isolated")
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.StringVar(&database, "database", "", "isolated target database")
	flags.Uint64Var(&seed, "seed", 1, "fixed scheduler seed")
	flags.DurationVar(&normalDuration, "normal-duration", 5*time.Second, "normal baseline duration")
	flags.DurationVar(&triggerTimeout, "trigger-timeout", 45*time.Second, "pressure timeout before failure")
	flags.DurationVar(&denseDuration, "dense-duration", 30*time.Second, "elevated window duration")
	flags.DurationVar(&recoveryDuration, "recovery-duration", 60*time.Second, "stage recovery duration")
	flags.StringVar(&triggerEvidence, "trigger-evidence", "connection", "fixed trigger evidence")
	flags.IntVar(&pressureConnections, "pressure-connections", 128, "pressure connection count")
	flags.IntVar(&pressureTemplates, "pressure-templates", 512, "pressure template count")
	flags.DurationVar(&pressureInterval, "pressure-interval", 10*time.Millisecond, "delay between pressure queries")
	flags.IntVar(&pressureTemplateBytes, "pressure-template-bytes", 0, "fixed isolated pressure SQL size: 0 or 4096")
	flags.DurationVar(&pressureStartup, "pressure-startup-timeout", 15*time.Second, "pressure connection timeout")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 ||
		(live && inputPath != "") || (!live && inputPath == "") {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if !live {
		input, err := measure.ReadBudgetInputFile(inputPath)
		if err != nil {
			return writeMeasureError(stderr, "invalid_input", 1)
		}
		result := measure.ValidateBudgetProfile(input)
		return writeMeasureReport(stdout, stderr, outputPath, result)
	}
	if strings.TrimSpace(instanceID) == "" ||
		normalDuration <= 0 ||
		triggerTimeout <= 0 ||
		denseDuration <= 0 ||
		recoveryDuration <= 0 ||
		pressureConnections < 2 ||
		pressureTemplates < 1 ||
		pressureInterval < 0 ||
		(pressureTemplateBytes != 0 &&
			pressureTemplateBytes != livebudget.FixedPressureTemplateBytes) ||
		pressureStartup <= 0 {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	if !confirmIsolation {
		return writeMeasureError(stderr, "isolation_confirmation_required", 2)
	}
	collectorDSN, loadDSN, collectorConfig, _, code := isolatedMeasureDSNs(getenv)
	if code != "" {
		return writeMeasureError(stderr, code, 2)
	}
	if strings.TrimSpace(database) == "" {
		database = collectorConfig.DBName
		if strings.TrimSpace(database) == "" {
			return writeMeasureError(stderr, "missing_target_database", 2)
		}
	}
	result, err := livebudget.RunLive(
		context.Background(),
		livebudget.Options{
			InstanceID:       instanceID,
			CollectorDSN:     collectorDSN,
			LoadDSN:          loadDSN,
			Database:         database,
			Seed:             seed,
			NormalDuration:   normalDuration,
			TriggerTimeout:   triggerTimeout,
			DenseDuration:    denseDuration,
			RecoveryDuration: recoveryDuration,
			TriggerEvidence:  triggerEvidence,
			Pressure: livebudget.PressureOptions{
				Connections:    pressureConnections,
				Templates:      pressureTemplates,
				Interval:       pressureInterval,
				StartupTimeout: pressureStartup,
				TemplateBytes:  pressureTemplateBytes,
			},
		},
	)
	if err != nil {
		if errors.Is(err, livebudget.ErrInvalidOptions) {
			return writeMeasureError(stderr, "invalid_arguments", 2)
		}
		return writeMeasureError(stderr, "measure_failed", 1)
	}
	return writeMeasureReport(stdout, stderr, outputPath, result)
}

func isolatedMeasureDSNs(
	getenv func(string) string,
) (string, string, *mysql.Config, *mysql.Config, string) {
	collectorDSN := getenv("LOADMON_MYSQL_DSN")
	loadDSN := getenv("LOADMON_EXPERIMENT_LOAD_DSN")
	if strings.TrimSpace(collectorDSN) == "" ||
		strings.TrimSpace(loadDSN) == "" {
		return "", "", nil, nil, "missing_dsn"
	}
	collectorConfig, err := mysql.ParseDSN(collectorDSN)
	if err != nil {
		return "", "", nil, nil, "invalid_dsn"
	}
	loadConfig, err := mysql.ParseDSN(loadDSN)
	if err != nil {
		return "", "", nil, nil, "invalid_dsn"
	}
	if mysqlConfigUsesPort3306(collectorConfig) ||
		mysqlConfigUsesPort3306(loadConfig) {
		return "", "", nil, nil, "target_port_3306_forbidden"
	}
	return collectorDSN, loadDSN, collectorConfig, loadConfig, ""
}

func runMeasureBudgetLegacyRemoved() {
}

func runMeasureSecurity(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("loadmon measure security", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var outputPath string
	flags.StringVar(&outputPath, "output", "", "sensitive acceptance output JSON")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return writeMeasureError(stderr, "invalid_arguments", 2)
	}
	report := measure.RunSensitiveAcceptance(measure.SyntheticSensitiveFixtures())
	return writeMeasureReport(stdout, stderr, outputPath, report)
}

func writeMeasureReport(stdout, stderr io.Writer, outputPath string, value any) int {
	if strings.TrimSpace(outputPath) != "" {
		if err := measure.WriteReportFile(outputPath, value); err != nil {
			return writeMeasureError(stderr, "write_failed", 1)
		}
		_, _ = io.WriteString(stdout, "{\"status\":\"written\",\"output\":\"report.json\"}\n")
		return 0
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		return 1
	}
	return 0
}

func writeMeasureError(stderr io.Writer, code string, exitCode int) int {
	_ = json.NewEncoder(stderr).Encode(errorDocument{
		SchemaVersion: model.BudgetSchemaVersion,
		Error:         code,
	})
	return exitCode
}
