package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"mysql-load-monitor/internal/appprobe"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/uploadqueue"
)

var ErrInvalidRunnerOptions = errors.New("agent: invalid runner options")

const residentQueueDrainLimit = 8

type Clock interface {
	Now() (time.Time, int64)
}

type Sleeper interface {
	Sleep(ctx context.Context, interval time.Duration) error
}

type CollectionRequest struct {
	TargetDatabase string
	Tasks          []string
}

type Collection struct {
	CPU         *model.CPUSample
	Digest      *model.DigestSample
	Source      *model.SourceSample
	Signal      *model.SignalSample
	Attribution *model.AttributionRound
	Truncated   bool
}

type Collector interface {
	Probe(ctx context.Context, targetDatabase string) (model.CapabilityReport, error)
	Collect(ctx context.Context, request CollectionRequest) (Collection, error)
	Reconnect(ctx context.Context) error
	Close() error
}

type collectorWarmer interface {
	warm(ctx context.Context, targetDatabase string) error
}

type BudgetDecision struct {
	Collect bool
	Tasks   []string
	Sleep   time.Duration
	State   protocol.BudgetState
}

type BudgetOutcome struct {
	Task               string
	StartedAt          time.Time
	StartedMonotonicNS int64
	Rows               uint64
	Bytes              uint64
	RowsPresent        bool
	BytesPresent       bool
	Err                error
}

type Budget interface {
	Plan(now time.Time, monotonicNS int64) (BudgetDecision, error)
	Complete(
		outcomes []BudgetOutcome,
		now time.Time,
		monotonicNS int64,
	) (protocol.BudgetState, error)
}

type BatchSender func(ctx context.Context, config HeartbeatConfig) (protocol.Ack, error)

type RunnerOptions struct {
	InstanceID        string
	TargetDatabase    string
	PID               int
	ServerURL         string
	Token             string
	CAFile            string
	RequestTimeout    time.Duration
	CollectionTimeout time.Duration
	ReconnectDelay    time.Duration
	StatusInterval    time.Duration
	Collector         Collector
	Clock             Clock
	Sleeper           Sleeper
	Budget            Budget
	Sender            BatchSender
	Queue             *uploadqueue.Queue
	QueueSender       QueueSender
	AppProbe          *AppProbeOptions
	Stderr            io.Writer
}

type Runner struct {
	options RunnerOptions
}

type systemRunnerClock struct {
	clock *capture.SystemClock
}

func (c systemRunnerClock) Now() (time.Time, int64) {
	return c.clock.Now()
}

func (c systemRunnerClock) Sleep(ctx context.Context, interval time.Duration) error {
	return c.clock.Wait(ctx, interval)
}

func (c systemRunnerClock) Wait(ctx context.Context, interval time.Duration) error {
	return c.clock.Wait(ctx, interval)
}

func NewRunner(options RunnerOptions) (*Runner, error) {
	if options.Clock == nil ||
		options.Sleeper == nil ||
		options.Collector == nil ||
		options.Budget == nil {
		return nil, ErrInvalidRunnerOptions
	}
	if options.TargetDatabase == "" ||
		!record.ValidIdentifier(options.TargetDatabase) ||
		options.PID <= 0 ||
		(options.InstanceID != "" && !record.ValidIdentifier(options.InstanceID)) {
		return nil, ErrInvalidRunnerOptions
	}
	if options.Queue != nil && options.InstanceID == "" {
		return nil, ErrInvalidRunnerOptions
	}
	if options.RequestTimeout <= 0 {
		options.RequestTimeout = 10 * time.Second
	}
	if options.CollectionTimeout <= 0 {
		options.CollectionTimeout = 2 * time.Second
	}
	if options.ReconnectDelay <= 0 {
		options.ReconnectDelay = 5 * time.Second
	}
	if options.StatusInterval <= 0 {
		options.StatusInterval = 10 * time.Second
	}
	if options.Queue == nil && options.Sender == nil {
		options.Sender = SendHeartbeat
	}
	if options.Queue != nil && options.QueueSender == nil {
		options.QueueSender = HTTPSBatchSender{
			ServerURL: options.ServerURL,
			Token:     options.Token,
			CAFile:    options.CAFile,
			Timeout:   options.RequestTimeout,
		}
	}
	if options.Stderr == nil {
		options.Stderr = io.Discard
	}
	if options.AppProbe != nil && options.AppProbe.Clock == nil {
		if clock, ok := options.Clock.(appprobe.Clock); ok {
			options.AppProbe.Clock = clock
		}
	}
	return &Runner{options: options}, nil
}

func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		_ = r.options.Collector.Close()
	}()

	state := &runnerState{
		instanceID:        r.options.InstanceID,
		targetDatabase:    r.options.TargetDatabase,
		serverURL:         r.options.ServerURL,
		token:             r.options.Token,
		caFile:            r.options.CAFile,
		requestTimeout:    r.options.RequestTimeout,
		collectionTimeout: r.options.CollectionTimeout,
		reconnectDelay:    r.options.ReconnectDelay,
		statusInterval:    r.options.StatusInterval,
		collector:         r.options.Collector,
		clock:             r.options.Clock,
		sleeper:           r.options.Sleeper,
		budget:            r.options.Budget,
		sender:            r.options.Sender,
		queue:             r.options.Queue,
		stderr:            r.options.Stderr,
	}
	var appCancel context.CancelFunc
	var appDone sync.WaitGroup
	if r.options.AppProbe != nil {
		state.appBuffer = newAppProbeBuffer()
		appCtx, cancel := context.WithCancel(ctx)
		appCancel = cancel
		appDone.Add(1)
		firstEmit := make(chan struct{})
		var emitOnce sync.Once
		go func() {
			defer appDone.Done()
			defer emitOnce.Do(func() { close(firstEmit) })
			options := r.options.AppProbe
			err := appprobe.Run(
				appCtx,
				options.Config,
				appprobe.Options{
					Clock:          options.Clock,
					HTTPClient:     options.HTTPClient,
					Samples:        options.Samples,
					Enabled:        options.Enabled,
					IdleInterval:   options.IdleInterval,
					OnAttemptStart: options.OnAttemptStart,
					OnAttempt:      options.OnAttempt,
				},
				func(snapshot appprobe.Snapshot) error {
					observation := protocolApplicationObservation(snapshot)
					if observation != nil {
						state.appBuffer.push(*observation)
					}
					emitOnce.Do(func() { close(firstEmit) })
					return nil
				},
			)
			if err != nil && appCtx.Err() == nil {
				writeSafeError(r.options.Stderr, "application_probe_failed")
			}
		}()
		if !r.options.AppProbe.Config.Enabled {
			select {
			case <-firstEmit:
			case <-ctx.Done():
			}
		}
	}
	defer func() {
		if appCancel != nil {
			appCancel()
			appDone.Wait()
		}
	}()
	if r.options.Queue != nil {
		drainer, err := NewDrainer(DrainerConfig{
			Queue:       r.options.Queue,
			Sender:      r.options.QueueSender,
			Clock:       r.options.Sleeper,
			MaxAttempts: 1,
		})
		if err != nil {
			return err
		}
		state.drainer = drainer
	}
	if err := state.initialize(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	return state.loop(ctx)
}

type runnerState struct {
	instanceID        string
	targetDatabase    string
	serverURL         string
	token             string
	caFile            string
	requestTimeout    time.Duration
	collectionTimeout time.Duration
	reconnectDelay    time.Duration
	statusInterval    time.Duration
	collector         Collector
	clock             Clock
	sleeper           Sleeper
	budget            Budget
	sender            BatchSender
	queue             *uploadqueue.Queue
	drainer           *Drainer
	appBuffer         *appProbeBuffer
	stderr            io.Writer

	capabilitySummary protocol.CapabilitySummary
	capabilityDetails []protocol.CapabilityDetail
	serverGeneration  string
	captureGeneration string
	sequence          int64
	generationEpoch   int64
	lastStatusKey     string
	lastStatusSentAt  time.Time
}

func (s *runnerState) initialize(ctx context.Context) error {
	for {
		now, monotonicNS := s.clock.Now()
		if monotonicNS < 0 {
			return &Error{Code: "monotonic_clock_unavailable"}
		}
		report, err := s.probe(ctx, now)
		if err == nil {
			if warmer, ok := s.collector.(collectorWarmer); ok {
				warmCtx, cancel := context.WithTimeout(ctx, s.collectionTimeout)
				warmErr := warmer.warm(warmCtx, s.targetDatabase)
				cancel()
				if warmErr != nil {
					writeSafeError(s.stderr, safeErrorCode(warmErr))
					if err := s.sleeper.Sleep(ctx, s.reconnectDelay); err != nil {
						if ctx.Err() != nil {
							return ctx.Err()
						}
						return err
					}
					continue
				}
			}
			s.applyCapability(report)
			s.generationEpoch = 1
			s.captureGeneration = captureGeneration(now, s.generationEpoch)
			s.sequence = 0
			return nil
		}
		writeSafeError(s.stderr, safeErrorCode(err))
		if err := s.sleeper.Sleep(ctx, s.reconnectDelay); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
}

func (s *runnerState) probe(
	ctx context.Context,
	now time.Time,
) (model.CapabilityReport, error) {
	probeCtx, cancel := context.WithTimeout(ctx, s.collectionTimeout)
	defer cancel()
	report, err := s.collector.Probe(probeCtx, s.targetDatabase)
	if err != nil {
		return model.CapabilityReport{}, err
	}
	if report.CapturedAt.IsZero() {
		report.CapturedAt = now.UTC()
	}
	return report, nil
}

func (s *runnerState) applyCapability(report model.CapabilityReport) {
	s.capabilitySummary, s.capabilityDetails, s.serverGeneration = protocolCapabilityState(report)
}

func (s *runnerState) loop(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		now, monotonicNS := s.clock.Now()
		decision, err := s.budget.Plan(now, monotonicNS)
		if err != nil {
			return err
		}
		if !decision.Collect {
			if s.shouldSendStatus(now, decision.State) {
				observations, appFlags := s.takeApplicationObservation(nil)
				batch := s.nextBatch(
					now,
					monotonicNS,
					decision.State,
					observations,
					appFlags,
				)
				if err := s.send(ctx, batch); err != nil {
					writeSafeError(s.stderr, safeErrorCode(err))
				} else {
					s.noteStatusSent(now, decision.State)
				}
			}
			if err := s.sleeper.Sleep(ctx, decision.Sleep); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			continue
		}

		tasks := normalizeCollectionTasks(decision.Tasks)
		collectCtx, cancel := context.WithTimeout(ctx, s.collectionTimeout)
		startedAt, startedMonotonicNS := s.clock.Now()
		collection, collectErr := s.collector.Collect(
			collectCtx,
			CollectionRequest{
				TargetDatabase: s.targetDatabase,
				Tasks:          tasks,
			},
		)
		cancel()
		finishedAt, finishedMonotonicNS := s.clock.Now()

		outcomes := collectionOutcomes(
			tasks,
			collection,
			collectErr,
			startedAt,
			startedMonotonicNS,
		)
		budgetState, budgetErr := s.budget.Complete(
			outcomes,
			finishedAt,
			finishedMonotonicNS,
		)
		if budgetErr != nil {
			return budgetErr
		}
		if collectErr != nil {
			writeSafeError(s.stderr, safeErrorCode(collectErr))
			if err := s.recoverUntilReady(
				ctx,
				finishedAt,
				finishedMonotonicNS,
				budgetState,
			); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			continue
		}
		if serverGenerationChanged(s.serverGeneration, collection) {
			probeNow, _ := s.clock.Now()
			report, probeErr := s.probe(ctx, probeNow)
			if probeErr != nil {
				writeSafeError(s.stderr, safeErrorCode(probeErr))
				if err := s.recoverUntilReady(
					ctx,
					finishedAt,
					finishedMonotonicNS,
					budgetState,
				); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
				continue
			}
			s.applyCapability(report)
			s.rotateGeneration(finishedAt)
			observations, appFlags := s.takeApplicationObservation(nil)
			batch := s.nextBatch(
				finishedAt,
				finishedMonotonicNS,
				budgetState,
				observations,
				append([]string{"server_generation_changed"}, appFlags...),
			)
			if err := s.send(ctx, batch); err != nil {
				writeSafeError(s.stderr, safeErrorCode(err))
			} else {
				s.noteStatusSent(finishedAt, budgetState)
			}
			continue
		}

		observations := protocolObservations(collection, s.serverGeneration)
		databaseSampled := len(observationsSamples(observations)) > 0
		extraFlags := []string{}
		observations, appFlags := s.takeApplicationObservation(observations)
		extraFlags = append(extraFlags, appFlags...)
		if !databaseSampled {
			extraFlags = appendUniqueString(extraFlags, "sampling_gap")
		}
		if collection.Truncated {
			extraFlags = appendUniqueString(extraFlags, "observation_truncated")
		}
		batch := s.nextBatch(
			finishedAt,
			finishedMonotonicNS,
			budgetState,
			observations,
			extraFlags,
		)
		if err := s.send(ctx, batch); err != nil {
			writeSafeError(s.stderr, safeErrorCode(err))
		} else {
			s.noteStatusSent(finishedAt, budgetState)
		}
		if decision.Sleep > 0 {
			if err := s.sleeper.Sleep(ctx, decision.Sleep); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

func (s *runnerState) recoverUntilReady(
	ctx context.Context,
	finishedAt time.Time,
	finishedMonotonicNS int64,
	budgetState protocol.BudgetState,
) error {
	for {
		err := s.recoverConnection(
			ctx,
			finishedAt,
			finishedMonotonicNS,
			budgetState,
		)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		writeSafeError(s.stderr, safeErrorCode(err))
		if sleepErr := s.sleeper.Sleep(ctx, s.reconnectDelay); sleepErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return sleepErr
		}
	}
}

func (s *runnerState) recoverConnection(
	ctx context.Context,
	finishedAt time.Time,
	finishedMonotonicNS int64,
	budgetState protocol.BudgetState,
) error {
	if err := s.collector.Reconnect(ctx); err != nil {
		return err
	}
	probeNow, _ := s.clock.Now()
	report, err := s.probe(ctx, probeNow)
	if err != nil {
		return err
	}
	s.applyCapability(report)
	s.rotateGeneration(finishedAt)
	observations, appFlags := s.takeApplicationObservation(nil)
	batch := s.nextBatch(
		finishedAt,
		finishedMonotonicNS,
		budgetState,
		observations,
		append([]string{"collection_failed", "sampling_gap"}, appFlags...),
	)
	if err := s.send(ctx, batch); err != nil {
		writeSafeError(s.stderr, safeErrorCode(err))
	} else {
		s.noteStatusSent(finishedAt, budgetState)
	}
	return nil
}

func (s *runnerState) rotateGeneration(now time.Time) {
	s.generationEpoch++
	s.captureGeneration = captureGeneration(now, s.generationEpoch)
	s.sequence = 0
}

func (s *runnerState) shouldSendStatus(
	now time.Time,
	state protocol.BudgetState,
) bool {
	key := budgetStateSignature(state)
	if key != s.lastStatusKey {
		return true
	}
	return s.lastStatusSentAt.IsZero() ||
		now.Sub(s.lastStatusSentAt) >= s.statusInterval
}

func (s *runnerState) noteStatusSent(
	at time.Time,
	state protocol.BudgetState,
) {
	s.lastStatusKey = budgetStateSignature(state)
	s.lastStatusSentAt = at.UTC()
}

func budgetStateSignature(state protocol.BudgetState) string {
	stopped := "0"
	if state.Stopped {
		stopped = "1"
	}
	degraded := "0"
	if state.Degraded {
		degraded = "1"
	}
	return state.Status + "|" +
		state.SamplingTier + "|" +
		state.ProtectionStage + "|" +
		degraded + "|" +
		stopped + "|" +
		strings.Join(state.StoppedTasks, ",") + "|" +
		strings.Join(state.Reasons, ",")
}

func (s *runnerState) nextBatch(
	collectedAt time.Time,
	monotonicNS int64,
	budgetState protocol.BudgetState,
	observations *protocol.Observations,
	extraFlags []string,
) protocol.Batch {
	s.sequence++
	qualityFlags := append([]string{}, extraFlags...)
	if len(observationsSamples(observations)) == 0 {
		if observations != nil {
			qualityFlags = appendUniqueString(qualityFlags, "sampling_gap")
		}
		observations = nil
	}
	if s.capabilitySummary.Status != protocol.CapabilityStatusAvailable {
		qualityFlags = appendUniqueString(qualityFlags, "capability_degraded")
	}
	switch budgetState.Status {
	case protocol.BudgetStatusStopped:
		qualityFlags = appendUniqueString(qualityFlags, "budget_stopped")
	case protocol.BudgetStatusDownshifted:
		qualityFlags = appendUniqueString(qualityFlags, "budget_downshifted")
	}
	if budgetState.Stopped && budgetState.Status != protocol.BudgetStatusStopped {
		qualityFlags = appendUniqueString(qualityFlags, "budget_downshifted")
	}
	qualityStatus := protocol.QualityStatusOK
	if hasDegradedFlag(qualityFlags) {
		qualityStatus = protocol.QualityStatusDegraded
	} else if len(qualityFlags) > 0 {
		qualityStatus = protocol.QualityStatusPartial
	}
	state := cloneBudgetState(budgetState)
	return protocol.Batch{
		SchemaVersion:     protocol.BatchSchemaVersion,
		RuleVersion:       protocol.BatchRuleVersion,
		InstanceID:        s.instanceID,
		CaptureGeneration: s.captureGeneration,
		Sequence:          s.sequence,
		CollectedAt:       collectedAt.UTC(),
		MonotonicNS:       monotonicNS,
		Quality: protocol.Quality{
			Status: qualityStatus,
			Flags:  qualityFlags,
		},
		CapabilitySummary: s.capabilitySummary,
		CapabilityDetails: append(
			[]protocol.CapabilityDetail{},
			s.capabilityDetails...,
		),
		BudgetState:  state,
		Observations: observations,
	}
}

func (s *runnerState) send(ctx context.Context, batch protocol.Batch) error {
	prepared, err := compactBatchForTransport(batch)
	if err != nil {
		return err
	}
	if s.queue != nil {
		return s.sendQueued(ctx, prepared)
	}
	ack, err := s.sender(ctx, HeartbeatConfig{
		ServerURL: s.serverURL,
		Token:     s.token,
		CAFile:    s.caFile,
		Batch:     prepared,
		Timeout:   s.requestTimeout,
	})
	if err != nil {
		return err
	}
	if s.instanceID != "" && ack.InstanceID != s.instanceID {
		return &Error{Code: "instance_mismatch"}
	}
	if ack.CaptureGeneration != prepared.CaptureGeneration ||
		ack.Sequence != prepared.Sequence {
		return &Error{Code: "invalid_response"}
	}
	return nil
}

func (s *runnerState) takeApplicationObservation(
	observations *protocol.Observations,
) (*protocol.Observations, []string) {
	if s.appBuffer == nil {
		return observations, nil
	}
	application, overflow := s.appBuffer.take()
	flags := []string{}
	if overflow {
		flags = appendUniqueString(flags, "application_degraded")
		flags = appendUniqueString(flags, "observation_truncated")
	}
	if application != nil {
		if observations == nil {
			observations = &protocol.Observations{}
		}
		observations.Application = application
		if application.Enabled &&
			application.Status != protocol.AppStatusAvailable {
			flags = appendUniqueString(flags, "application_degraded")
		}
	}
	return observations, flags
}

func (s *runnerState) sendQueued(ctx context.Context, batch protocol.Batch) error {
	result, err := s.queue.Enqueue(ctx, batch, uploadqueue.EnqueueOptions{
		Class: uploadqueue.ClassNormal,
		Lane:  uploadqueue.LaneLive,
	})
	if err != nil {
		return normalizeDrainError(err)
	}
	if !result.Accepted && !result.Duplicate {
		if result.GapReason != "" {
			return &Error{Code: "queue_" + string(result.GapReason)}
		}
		return &Error{Code: "queue_rejected"}
	}
	if _, drainErr := s.drainer.Drain(ctx, residentQueueDrainLimit); drainErr != nil {
		if ctx.Err() == nil {
			writeSafeError(s.stderr, safeErrorCode(drainErr))
		}
	}
	return nil
}

func captureGeneration(now time.Time, epoch int64) string {
	return fmt.Sprintf("capture-%d-%d", now.UTC().UnixNano(), epoch)
}

func normalizeCollectionTasks(values []string) []string {
	if len(values) == 0 {
		return []string{
			model.BudgetTaskProcess,
			model.BudgetTaskActivity,
			model.BudgetTaskGlobal,
			model.BudgetTaskDigest,
			model.BudgetTaskHistory,
			model.BudgetTaskLock,
		}
	}
	seen := make(map[string]struct{}, len(values))
	output := make([]string, 0, len(values))
	for _, value := range values {
		if _, duplicate := seen[value]; duplicate {
			continue
		}
		seen[value] = struct{}{}
		output = append(output, value)
	}
	return output
}

func collectionOutcomes(
	tasks []string,
	collection Collection,
	collectErr error,
	startedAt time.Time,
	startedMonotonicNS int64,
) []BudgetOutcome {
	outcomes := make([]BudgetOutcome, 0, len(tasks))
	for _, task := range tasks {
		outcome := BudgetOutcome{
			Task:               task,
			StartedAt:          startedAt,
			StartedMonotonicNS: startedMonotonicNS,
			Err:                collectErr,
		}
		if collectErr == nil {
			switch task {
			case model.BudgetTaskProcess:
				outcome.RowsPresent = collection.CPU != nil
				if collection.CPU != nil {
					outcome.Rows = 1
					outcome.BytesPresent = true
				}
			case model.BudgetTaskActivity:
				outcome.RowsPresent = collection.Attribution != nil
				if collection.Attribution != nil {
					outcome.Rows = 1 + uint64(len(collection.Attribution.Activity.Threads))
					outcome.BytesPresent = true
				}
			case model.BudgetTaskGlobal, model.BudgetTaskLock:
				outcome.RowsPresent = collection.Signal != nil
				if collection.Signal != nil {
					outcome.Rows = 1 + uint64(len(collection.Signal.Transactions))
					outcome.BytesPresent = true
				}
			case model.BudgetTaskDigest:
				outcome.RowsPresent = collection.Digest != nil
				if collection.Digest != nil {
					outcome.Rows = uint64(len(collection.Digest.Entries))
					outcome.BytesPresent = true
				}
			case model.BudgetTaskHistory:
				outcome.RowsPresent = collection.Source != nil
				if collection.Source != nil {
					outcome.Rows = uint64(len(collection.Source.Observations))
					outcome.BytesPresent = true
				}
			}
		}
		outcomes = append(outcomes, outcome)
	}
	return outcomes
}

func protocolObservations(
	collection Collection,
	serverGeneration string,
) *protocol.Observations {
	if collection.CPU == nil &&
		collection.Digest == nil &&
		collection.Source == nil &&
		collection.Signal == nil &&
		collection.Attribution == nil {
		return nil
	}
	return &protocol.Observations{
		ServerGeneration: serverGeneration,
		CPU:              collection.CPU,
		Digest:           collection.Digest,
		Source:           collection.Source,
		Signal:           collection.Signal,
		Attribution:      collection.Attribution,
	}
}

func observationsSamples(observations *protocol.Observations) []string {
	if observations == nil {
		return nil
	}
	output := make([]string, 0, 5)
	if observations.CPU != nil {
		output = append(output, "cpu")
	}
	if observations.Digest != nil {
		output = append(output, "digest")
	}
	if observations.Source != nil {
		output = append(output, "source")
	}
	if observations.Signal != nil {
		output = append(output, "signal")
	}
	if observations.Attribution != nil {
		output = append(output, "attribution")
	}
	if observations.Application != nil {
		output = append(output, "application")
	}
	return output
}

func cloneBudgetState(state protocol.BudgetState) *protocol.BudgetState {
	output := state
	output.Reasons = append([]string{}, state.Reasons...)
	output.StoppedTasks = append([]string{}, state.StoppedTasks...)
	return &output
}

func appendUniqueString(values []string, wanted string) []string {
	for _, value := range values {
		if value == wanted {
			return values
		}
	}
	return append(values, wanted)
}

func hasDegradedFlag(flags []string) bool {
	for _, flag := range flags {
		switch flag {
		case "collection_failed", "database_disconnected", "budget_stopped":
			return true
		}
	}
	return false
}

func safeErrorCode(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var mysqlError *mysqlro.Error
	if errors.As(err, &mysqlError) {
		return string(mysqlError.Code)
	}
	code := ErrorCode(err)
	if code == "request_failed" {
		return "collection_failed"
	}
	return code
}

func writeSafeError(w io.Writer, code string) {
	if w == nil || code == "" {
		return
	}
	_, _ = fmt.Fprintf(w, "{\"error\":%q}\n", code)
}

var (
	_ Clock   = systemRunnerClock{}
	_ Sleeper = systemRunnerClock{}
)
