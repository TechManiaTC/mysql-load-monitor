package liveoverhead

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/agent"
	"mysql-load-monitor/internal/appprobe"
	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/uploadqueue"
)

const (
	measuredAgentRuleVersion = "overhead-agent-v1"
	measuredModeOff          = "off"
	measuredModeDBNormal     = "database_normal"
	measuredModeDBAApp       = "database_and_app"
	measuredModeDBHigh       = "database_high"
	measuredScopeFull        = "full"
	measuredScopeCore        = "database_core"
)

var (
	errMeasuredIsolationRequired = errors.New("isolation_confirmation_required")
	errMeasuredPort3306          = errors.New("target_port_3306_forbidden")
	errMeasuredInvalidConfig     = errors.New("invalid_config")
	errMeasuredInvalidControl    = errors.New("invalid_control")
)

type AgentCycleClock interface {
	agent.Clock
	agent.Sleeper
	appprobe.Clock
}

type MeasuredAgentOptions struct {
	Config          agent.RunConfig
	ConfirmIsolated bool
	Control         io.Reader
	Telemetry       io.Writer
	Stderr          io.Writer
	Collector       agent.Collector
	Sender          agent.BatchSender
	Queue           *uploadqueue.Queue
	QueueSender     agent.QueueSender
	Clock           AgentCycleClock
	AppHTTPClient   *http.Client
}

type measuredSystemClock struct {
	clock *capture.SystemClock
}

func newMeasuredSystemClock() *measuredSystemClock {
	return &measuredSystemClock{clock: capture.NewSystemClock()}
}

func (c *measuredSystemClock) Now() (time.Time, int64) {
	return c.clock.Now()
}

func (c *measuredSystemClock) Sleep(ctx context.Context, interval time.Duration) error {
	return c.clock.Wait(ctx, interval)
}

func (c *measuredSystemClock) Wait(ctx context.Context, interval time.Duration) error {
	return c.clock.Wait(ctx, interval)
}

func RunMeasuredAgent(ctx context.Context, options MeasuredAgentOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !options.ConfirmIsolated {
		return errMeasuredIsolationRequired
	}
	if err := validateMeasuredAgentDSN(options.Config.DSN); err != nil {
		return err
	}
	clock := options.Clock
	if clock == nil {
		clock = newMeasuredSystemClock()
	}
	collector := options.Collector
	if collector == nil {
		var err error
		collector, err = agent.NewRuntimeCollector(
			options.Config.DSN,
			options.Config.MySQLPID,
			clock,
		)
		if err != nil {
			return errMeasuredInvalidConfig
		}
	}
	ownedCollector := options.Collector == nil
	defer func() {
		if ownedCollector {
			_ = collector.Close()
		}
	}()

	var queue *uploadqueue.Queue
	if options.Queue != nil {
		queue = options.Queue
	} else if options.Sender == nil {
		opened, err := uploadqueue.Open(uploadqueue.Config{
			Path: options.Config.QueuePath,
			Now: func() time.Time {
				now, _ := clock.Now()
				return now
			},
		})
		if err != nil {
			return errMeasuredInvalidConfig
		}
		queue = opened
		defer queue.Close()
	}

	controller := newMeasuredController()
	telemetryWriter := options.Telemetry
	if telemetryWriter == nil {
		telemetryWriter = io.Discard
	}
	telemetry := newMeasuredTelemetry(telemetryWriter)
	_ = telemetry.emit(measuredAgentEvent{Kind: "ready"})

	budgetPlanner := newMeasuredBudget(
		options.Config.InstanceID,
		controller,
		telemetry,
		clock,
	)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	controlErrors := make(chan error, 1)
	if options.Control != nil {
		go readMeasuredControl(runCtx, options.Control, controller, cancel, controlErrors)
	}

	runnerOptions := agent.RunnerOptions{
		InstanceID:        options.Config.InstanceID,
		TargetDatabase:    options.Config.TargetDatabase,
		PID:               options.Config.MySQLPID,
		ServerURL:         options.Config.ServerURL,
		Token:             options.Config.Token,
		CAFile:            options.Config.CAFile,
		RequestTimeout:    options.Config.RequestTimeout,
		CollectionTimeout: options.Config.CollectionTimeout,
		ReconnectDelay:    options.Config.ReconnectDelay,
		StatusInterval:    options.Config.StatusInterval,
		Collector:         collector,
		Clock:             clock,
		Sleeper: measuredControlSleeper{
			delegate: clock,
			limit:    50 * time.Millisecond,
		},
		Budget: budgetPlanner,
		Queue:  queue,
		AppProbe: &agent.AppProbeOptions{
			Config:       options.Config.AppProbe,
			Clock:        clock,
			HTTPClient:   options.AppHTTPClient,
			Enabled:      controller.applicationEnabled,
			IdleInterval: 25 * time.Millisecond,
			OnAttemptStart: func(start appprobe.AttemptStart) {
				current := controller.currentCommand()
				_ = telemetry.emit(measuredAgentEvent{
					Kind:               "metric_start",
					RequestID:          current.RequestID,
					Mode:               current.Mode,
					Scope:              current.Scope,
					StartedMonotonicNS: start.StartedMonotonicNS,
				})
			},
			OnAttempt: func(attempt appprobe.Attempt) {
				current := controller.currentCommand()
				_ = telemetry.emit(measuredAgentEvent{
					Kind:               "metric_request",
					RequestID:          current.RequestID,
					Mode:               current.Mode,
					Scope:              current.Scope,
					StartedMonotonicNS: attempt.StartedMonotonicNS,
					LatencyNS:          attempt.LatencyNS,
					ResponseBytes:      attempt.ResponseBytes,
					Failed:             attempt.Failed,
					Status:             string(attempt.Status),
				})
			},
		},
		Stderr: options.Stderr,
	}
	if queue != nil {
		delegate := options.QueueSender
		if delegate == nil {
			delegate = agent.HTTPSBatchSender{
				ServerURL: options.Config.ServerURL,
				Token:     options.Config.Token,
				CAFile:    options.Config.CAFile,
				Timeout:   options.Config.RequestTimeout,
			}
		}
		runnerOptions.QueueSender = &measuredCountingQueueSender{
			delegate: delegate,
			accepted: &telemetry.accepted,
		}
	} else if options.Sender != nil {
		delegate := options.Sender
		runnerOptions.Sender = func(
			ctx context.Context,
			config agent.HeartbeatConfig,
		) (protocol.Ack, error) {
			ack, sendErr := delegate(ctx, config)
			if sendErr == nil {
				telemetry.accepted.Add(1)
			}
			return ack, sendErr
		}
	}

	runner, err := agent.NewRunner(runnerOptions)
	if err != nil {
		return errMeasuredInvalidConfig
	}
	runErr := runner.Run(runCtx)
	_ = telemetry.emit(measuredAgentEvent{
		Kind:            "final",
		AcceptedBatches: telemetry.accepted.Load(),
	})
	select {
	case controlErr := <-controlErrors:
		if controlErr != nil {
			return controlErr
		}
	default:
	}
	if runErr != nil && runCtx.Err() != nil {
		return nil
	}
	return runErr
}

type measuredModeCommand struct {
	RequestID uint64 `json:"request_id"`
	Mode      string `json:"mode"`
	Scope     string `json:"scope"`
}

type measuredController struct {
	mu      sync.RWMutex
	current measuredModeCommand
}

func newMeasuredController() *measuredController {
	return &measuredController{current: measuredModeCommand{
		Mode:  measuredModeOff,
		Scope: measuredScopeFull,
	}}
}

func (c *measuredController) currentCommand() measuredModeCommand {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.current
}

func (c *measuredController) update(command measuredModeCommand) error {
	if strings.TrimSpace(command.Scope) == "" {
		command.Scope = measuredScopeFull
	}
	if !validMeasuredMode(command.Mode) ||
		!validMeasuredScope(command.Scope) {
		return errMeasuredInvalidControl
	}
	c.mu.Lock()
	c.current = command
	c.mu.Unlock()
	return nil
}

func (c *measuredController) applicationEnabled() bool {
	current := c.currentCommand()
	return current.Mode == measuredModeDBAApp ||
		current.Mode == measuredModeDBHigh
}

func validMeasuredMode(mode string) bool {
	switch mode {
	case measuredModeOff,
		measuredModeDBNormal,
		measuredModeDBAApp,
		measuredModeDBHigh:
		return true
	default:
		return false
	}
}

func validMeasuredScope(scope string) bool {
	return scope == measuredScopeFull || scope == measuredScopeCore
}

func readMeasuredControl(
	ctx context.Context,
	reader io.Reader,
	controller *measuredController,
	cancel context.CancelFunc,
	errs chan<- error,
) {
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		var command measuredModeCommand
		decoder := json.NewDecoder(strings.NewReader(scanner.Text()))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&command); err != nil {
			select {
			case errs <- errMeasuredInvalidControl:
			default:
			}
			cancel()
			return
		}
		if err := controller.update(command); err != nil {
			select {
			case errs <- err:
			default:
			}
			cancel()
			return
		}
	}
	if ctx.Err() == nil {
		cancel()
	}
}

type measuredControlSleeper struct {
	delegate agent.Sleeper
	limit    time.Duration
}

func (s measuredControlSleeper) Sleep(ctx context.Context, interval time.Duration) error {
	if interval <= 0 || (s.limit > 0 && interval > s.limit) {
		interval = s.limit
	}
	if interval <= 0 {
		interval = 25 * time.Millisecond
	}
	return s.delegate.Sleep(ctx, interval)
}

type measuredBudget struct {
	instanceID string
	controller *measuredController
	telemetry  *measuredTelemetry
	clock      AgentCycleClock

	mu          sync.Mutex
	hasApplied  bool
	applied     measuredModeCommand
	scheduler   *budget.Scheduler
	pending     map[string]budget.Action
	generations uint64
}

func newMeasuredBudget(
	instanceID string,
	controller *measuredController,
	telemetry *measuredTelemetry,
	clock AgentCycleClock,
) *measuredBudget {
	return &measuredBudget{
		instanceID: instanceID,
		controller: controller,
		telemetry:  telemetry,
		clock:      clock,
		pending:    make(map[string]budget.Action),
	}
}

func (b *measuredBudget) Plan(
	now time.Time,
	monotonicNS int64,
) (agent.BudgetDecision, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	current := b.controller.currentCommand()
	if !b.hasApplied || b.applied != current {
		b.applied = current
		b.hasApplied = true
		b.pending = make(map[string]budget.Action)
		b.scheduler = nil
		if current.Mode != measuredModeOff {
			scheduler, err := b.newScheduler(now, monotonicNS, current)
			if err != nil {
				return agent.BudgetDecision{}, err
			}
			b.scheduler = scheduler
		}
		_ = b.telemetry.emit(measuredAgentEvent{
			Kind:               "state",
			RequestID:          current.RequestID,
			Mode:               current.Mode,
			Scope:              current.Scope,
			AppliedMonotonicNS: monotonicNS,
			AcceptedBatches:    b.telemetry.accepted.Load(),
		})
	}
	if b.scheduler == nil {
		return agent.BudgetDecision{
			Collect: false,
			Tasks:   []string{},
			Sleep:   25 * time.Millisecond,
			State:   measuredNormalBudgetState(),
		}, nil
	}
	actions, err := b.scheduler.Advance(now, monotonicNS)
	if err != nil {
		return agent.BudgetDecision{}, err
	}
	decision := agent.BudgetDecision{
		Tasks: []string{},
		State: measuredProtocolBudgetState(b.scheduler.Report()),
	}
	for _, action := range actions {
		if action.Kind != budget.ActionRun {
			continue
		}
		decision.Collect = true
		decision.Tasks = append(decision.Tasks, action.TaskKind)
		b.pending[action.TaskKind] = action
	}
	if next, ok := b.scheduler.NextWakeup(); ok && next > monotonicNS {
		decision.Sleep = time.Duration(next - monotonicNS)
	} else if !decision.Collect {
		decision.Sleep = 25 * time.Millisecond
	}
	if decision.State.NextIntervalNS == 0 && decision.Sleep > 0 {
		decision.State.NextIntervalNS = int64(decision.Sleep)
	}
	return decision, nil
}

func (b *measuredBudget) newScheduler(
	now time.Time,
	monotonicNS int64,
	command measuredModeCommand,
) (*budget.Scheduler, error) {
	b.generations++
	scheduler, err := budget.NewScheduler(budget.Options{
		InstanceID:        b.instanceID,
		CaptureGeneration: fmt.Sprintf("overhead-%d", b.generations),
		Start:             now.UTC(),
		StartMonotonicNS:  monotonicNS,
		Seed:              b.generations * 7919,
		DenseDuration:     24 * time.Hour,
		RecoveryDuration:  time.Hour,
		AgentMetrics:      linuxproc.NewSelfMetricsReader().Read,
	})
	if err != nil {
		return nil, err
	}
	if command.Scope == measuredScopeFull {
		if err := scheduler.SetSymptoms(monotonicNS, budget.Symptoms{
			History: true,
			Lock:    true,
		}); err != nil {
			return nil, err
		}
	}
	if command.Mode == measuredModeDBHigh {
		if err := scheduler.Trigger(now, monotonicNS, budget.Trigger{
			Active:   true,
			Evidence: []string{model.BudgetEvidenceCPU},
		}); err != nil {
			return nil, err
		}
	}
	return scheduler, nil
}

func (b *measuredBudget) Complete(
	outcomes []agent.BudgetOutcome,
	now time.Time,
	monotonicNS int64,
) (protocol.BudgetState, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.scheduler == nil {
		clear(b.pending)
		return measuredNormalBudgetState(), nil
	}
	for _, outcome := range outcomes {
		action, ok := b.pending[outcome.Task]
		if !ok {
			continue
		}
		if err := b.scheduler.CompleteWithError(
			action.ExecutionID,
			now,
			monotonicNS,
			budget.TaskResult{
				Rows:         outcome.Rows,
				Bytes:        outcome.Bytes,
				RowsPresent:  outcome.RowsPresent,
				BytesPresent: outcome.BytesPresent,
			},
			outcome.Err,
		); err != nil {
			return protocol.BudgetState{}, err
		}
	}
	clear(b.pending)
	return measuredProtocolBudgetState(b.scheduler.Report()), nil
}

func measuredNormalBudgetState() protocol.BudgetState {
	return protocol.BudgetState{
		Status:          protocol.BudgetStatusNormal,
		SamplingTier:    protocol.BudgetTierNormal,
		ProtectionStage: protocol.BudgetProtectionNormal,
		StoppedTasks:    []string{},
		Reasons:         []string{},
	}
}

func measuredProtocolBudgetState(report model.BudgetReport) protocol.BudgetState {
	state := measuredNormalBudgetState()
	state.SamplingTier = report.SamplingTier
	state.ProtectionStage = report.ProtectionStage
	state.Reasons = append([]string{}, report.DegradeReasons...)
	switch report.ProtectionStage {
	case model.BudgetProtectionNormal:
		state.Degraded = report.SamplingTier == model.BaselineSamplingDegraded
	case model.BudgetProtectionHistoryOff,
		model.BudgetProtectionSummarySlow:
		state.Status = protocol.BudgetStatusDownshifted
		state.Degraded = true
		state.Stopped = true
		state.StoppedTasks = []string{model.BudgetTaskHistory}
	default:
		state.Status = protocol.BudgetStatusStopped
		state.Degraded = true
		state.Stopped = true
		state.StoppedTasks = []string{
			model.BudgetTaskProcess,
			model.BudgetTaskHistory,
		}
	}
	return state
}

type measuredAgentEvent struct {
	SchemaVersion      string `json:"schema_version"`
	RuleVersion        string `json:"rule_version"`
	Kind               string `json:"kind"`
	RequestID          uint64 `json:"request_id,omitempty"`
	Mode               string `json:"mode,omitempty"`
	Scope              string `json:"scope,omitempty"`
	AppliedMonotonicNS int64  `json:"applied_monotonic_ns,omitempty"`
	StartedMonotonicNS int64  `json:"started_monotonic_ns,omitempty"`
	LatencyNS          int64  `json:"latency_ns,omitempty"`
	ResponseBytes      int64  `json:"response_bytes,omitempty"`
	Failed             bool   `json:"failed,omitempty"`
	Status             string `json:"status,omitempty"`
	AcceptedBatches    uint64 `json:"accepted_batches,omitempty"`
}

type measuredTelemetry struct {
	mu       sync.Mutex
	encoder  *json.Encoder
	accepted atomic.Uint64
}

func newMeasuredTelemetry(writer io.Writer) *measuredTelemetry {
	return &measuredTelemetry{encoder: json.NewEncoder(writer)}
}

func (t *measuredTelemetry) emit(event measuredAgentEvent) error {
	if t == nil {
		return nil
	}
	event.SchemaVersion = "1"
	event.RuleVersion = measuredAgentRuleVersion
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.encoder.Encode(event)
}

type measuredCountingQueueSender struct {
	delegate agent.QueueSender
	accepted *atomic.Uint64
}

func (s *measuredCountingQueueSender) Send(
	ctx context.Context,
	encoded []byte,
) (protocol.Ack, error) {
	ack, err := s.delegate.Send(ctx, encoded)
	if err == nil {
		s.accepted.Add(1)
	}
	return ack, err
}

func validateMeasuredAgentDSN(dsn string) error {
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil {
		return errMeasuredInvalidConfig
	}
	if measuredMySQLConfigUsesPort3306(parsed) {
		return errMeasuredPort3306
	}
	return nil
}

func measuredMySQLConfigUsesPort3306(config *mysql.Config) bool {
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

func RunMeasuredAgentCLI(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	control io.Reader,
	telemetry io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-agent measure-overhead", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := ""
	confirmIsolated := false
	flags.StringVar(&configPath, "config", "", "local JSON configuration file")
	flags.BoolVar(
		&confirmIsolated,
		"confirm-isolated",
		false,
		"confirm the MySQL target is an isolated experiment instance",
	)
	if err := flags.Parse(args); err != nil ||
		flags.NArg() != 0 ||
		strings.TrimSpace(configPath) == "" {
		return writeMeasuredAgentError(stderr, "invalid_arguments", 2)
	}
	if !confirmIsolated {
		return writeMeasuredAgentError(stderr, "isolation_confirmation_required", 2)
	}
	config, err := agent.LoadRunConfig(configPath, getenv)
	if err != nil {
		code := agent.ErrorCode(err)
		if code == "" {
			code = "invalid_config"
		}
		return writeMeasuredAgentError(stderr, code, 2)
	}
	if err := RunMeasuredAgent(ctx, MeasuredAgentOptions{
		Config:          config,
		ConfirmIsolated: true,
		Control:         control,
		Telemetry:       telemetry,
		Stderr:          stderr,
	}); err != nil {
		code := measuredErrorCode(err)
		return writeMeasuredAgentError(stderr, code, 1)
	}
	return 0
}

func measuredErrorCode(err error) string {
	switch {
	case errors.Is(err, errMeasuredIsolationRequired):
		return "isolation_confirmation_required"
	case errors.Is(err, errMeasuredPort3306):
		return "target_port_3306_forbidden"
	case errors.Is(err, errMeasuredInvalidControl):
		return "invalid_control"
	case errors.Is(err, errMeasuredInvalidConfig):
		return "invalid_config"
	}
	if code := agent.ErrorCode(err); code != "" {
		return code
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "measure_agent_failed"
}

func writeMeasuredAgentError(writer io.Writer, code string, exitCode int) int {
	if writer == nil {
		writer = io.Discard
	}
	_ = json.NewEncoder(writer).Encode(map[string]string{"error": code})
	return exitCode
}
