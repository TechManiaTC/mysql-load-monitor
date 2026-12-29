package measure

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
)

const (
	BudgetValidationPass = "pass"
	BudgetValidationFail = "fail"
)

const (
	BudgetFaultRecoverable    = "recoverable"
	BudgetFaultMissingMetrics = "missing_metrics"
	BudgetFaultTaskError      = "task_error"
)

type BudgetProfileInput struct {
	InstanceID           string
	Start                time.Time
	StartMonotonicNS     int64
	Seed                 uint64
	DenseDuration        time.Duration
	RecoveryDuration     time.Duration
	SlowQueryDuration    time.Duration
	SlowQueryRounds      int
	RecoveryHoldDuration time.Duration
	TriggerEvidence      []string
	SlowTaskKind         string
	FaultMode            string
	SelfMetrics          []model.BudgetAgentOverhead
	UseLinuxSelfReader   bool
}

type BudgetCheck struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Reason string `json:"reason"`
}

type BudgetValidationResult struct {
	Status       string                   `json:"status"`
	Checks       []BudgetCheck            `json:"checks"`
	BudgetReport model.BudgetReport       `json:"budget_report"`
	ReplayReport model.BudgetReplayReport `json:"replay_report"`
	Transcript   model.BudgetReplayRecord `json:"transcript"`
}

func ValidateBudgetProfile(input BudgetProfileInput) BudgetValidationResult {
	if !validBudgetFaultMode(input.FaultMode) {
		return BudgetValidationResult{
			Status: BudgetValidationFail,
			Checks: []BudgetCheck{{
				Name:   "profile_input",
				Passed: false,
				Reason: "invalid_fault_mode",
			}},
		}
	}
	input = normalizedBudgetProfile(input)
	if !validBudgetTaskKind(input.SlowTaskKind) {
		return BudgetValidationResult{
			Status: BudgetValidationFail,
			Checks: []BudgetCheck{{
				Name:   "profile_input",
				Passed: false,
				Reason: "invalid_slow_task_kind",
			}},
		}
	}

	metrics := append([]model.BudgetAgentOverhead(nil), input.SelfMetrics...)
	if input.UseLinuxSelfReader || len(metrics) == 0 {
		metrics = append(metrics, linuxproc.NewSelfMetricsReader().Read())
	}
	metricIndex := 0
	clock := newProfileClock(input.Start, input.StartMonotonicNS)
	tasks := newProfileTaskController(clock)
	specs := make(map[string]budget.TaskSpec, 6)
	for _, kind := range []string{
		model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest,
		model.BudgetTaskHistory,
		model.BudgetTaskLock,
	} {
		kind := kind
		specs[kind] = budget.TaskSpec{Run: tasks.handler(kind)}
	}
	runner, err := budget.NewRunner(budget.Options{
		InstanceID:        defaultString(input.InstanceID, "measure-isolated"),
		CaptureGeneration: "measure-profile",
		Start:             input.Start.UTC(),
		StartMonotonicNS:  input.StartMonotonicNS,
		Seed:              input.Seed,
		DenseDuration:     input.DenseDuration,
		RecoveryDuration:  input.RecoveryDuration,
		AgentMetrics: func() model.BudgetAgentOverhead {
			value := metrics[metricIndex]
			if metricIndex < len(metrics)-1 {
				metricIndex++
			}
			return value
		},
		Clock: clock,
	}, specs)
	if err != nil {
		return BudgetValidationResult{
			Status: BudgetValidationFail,
			Checks: []BudgetCheck{{
				Name:   "scheduler",
				Passed: false,
				Reason: "runner_init_failed",
			}},
		}
	}

	harness := &profileHarness{
		runner:       runner,
		clock:        clock,
		tasks:        tasks,
		start:        input.Start.UTC(),
		startMono:    input.StartMonotonicNS,
		currentMono:  input.StartMonotonicNS,
		activeStarts: make(map[string]taskStart),
	}
	harness.transcript = model.BudgetReplayRecord{
		SchemaVersion:     model.BudgetSchemaVersion,
		RuleVersion:       model.BudgetRuleVersion,
		InstanceID:        defaultString(input.InstanceID, "measure-isolated"),
		CaptureGeneration: "measure-profile",
		Config: model.BudgetReplayConfig{
			Seed:               input.Seed,
			DenseDurationNS:    int64(input.DenseDuration),
			RecoveryDurationNS: int64(input.RecoveryDuration),
		},
		Events: []model.BudgetReplayEvent{},
	}
	evidence := append([]string(nil), input.TriggerEvidence...)
	if len(evidence) == 0 {
		evidence = []string{model.BudgetEvidenceCPU}
	}

	if err := harness.setSymptoms(true, true); err != nil {
		return failedValidation("symptoms_init_failed")
	}
	normalEnd := input.StartMonotonicNS + int64(time.Second)
	if err := harness.runUntil(normalEnd); err != nil {
		return failedValidation("runner_advance_failed")
	}
	if err := harness.settle(); err != nil {
		return failedValidation("runner_advance_failed")
	}
	normalReport := runner.Report()
	normalObserved := normalReport.SamplingTier == model.BaselineSamplingNormal &&
		normalReport.ProtectionStage == model.BudgetProtectionNormal &&
		normalReport.Summary.ExecutedCount > 0

	triggerMono := normalEnd
	if err := harness.trigger(true, evidence, triggerMono); err != nil {
		return failedValidation("trigger_failed")
	}
	if err := harness.runUntil(triggerMono + int64(time.Second)); err != nil {
		return failedValidation("runner_advance_failed")
	}
	if err := harness.settle(); err != nil {
		return failedValidation("runner_advance_failed")
	}
	elevatedObserved := runner.Report().SamplingTier == model.BaselineSamplingElevated

	denseEnd := triggerMono + int64(input.DenseDuration)
	if err := harness.runUntil(denseEnd + int64(time.Second)); err != nil {
		return failedValidation("runner_advance_failed")
	}
	if err := harness.settle(); err != nil {
		return failedValidation("runner_advance_failed")
	}
	sustainedReport := runner.Report()
	sustainedObserved := sustainedReport.SamplingTier == model.BaselineSamplingSustained
	noElevatedAfterDense := true
	for _, attempt := range sustainedReport.Attempts {
		if attempt.Tier == model.BaselineSamplingElevated &&
			attempt.MonotonicNS > denseEnd {
			noElevatedAfterDense = false
			break
		}
	}

	rounds := input.SlowQueryRounds
	if rounds < 2 {
		rounds = 2
	}
	for index := 0; index < rounds; index++ {
		if err := harness.runSlowCompletion(input.SlowTaskKind, input.SlowQueryDuration); err != nil {
			return failedValidation("slow_completion_failed")
		}
	}
	historyOffReport := runner.Report()
	historyOffObserved := historyOffReport.ProtectionStage == model.BudgetProtectionHistoryOff &&
		historyOffReport.SamplingTier == model.BaselineSamplingDegraded &&
		hasReason(historyOffReport.EvidenceLimits.Missing, model.BudgetReasonHistorySuspended)

	timedOut := false
	if err := harness.runTimeout(input.SlowTaskKind); err != nil {
		return failedValidation("timeout_sequence_failed")
	}
	timedOut = runner.Report().Summary.TimedOutCount > 0
	if err := harness.settle(); err != nil {
		return failedValidation("runner_advance_failed")
	}
	summarySlowReport := runner.Report()
	summarySlowObserved := summarySlowReport.ProtectionStage == model.BudgetProtectionSummarySlow &&
		summarySlowReport.SamplingTier == model.BaselineSamplingDegraded &&
		hasReason(summarySlowReport.EvidenceLimits.Reasons, model.BudgetReasonSummarySlowed)

	if input.FaultMode == BudgetFaultMissingMetrics {
		tasks.setPersistent(input.SlowTaskKind, taskBehavior{kind: taskMissingMetrics})
	} else if input.FaultMode == BudgetFaultTaskError {
		tasks.setPersistent(input.SlowTaskKind, taskBehavior{kind: taskError})
	}

	if err := harness.trigger(false, evidence, harness.currentMono); err != nil {
		return failedValidation("trigger_failed")
	}
	recoveryStart := harness.currentMono
	recoveryHorizon := recoveryStart + int64(3*input.RecoveryDuration) + int64(5*time.Second)
	if input.RecoveryHoldDuration > 0 {
		recoveryHorizon = recoveryStart + int64(input.RecoveryHoldDuration)
	}
	if err := harness.runUntil(recoveryHorizon); err != nil {
		return failedValidation("runner_advance_failed")
	}
	if err := harness.settle(); err != nil {
		return failedValidation("runner_advance_failed")
	}
	finalReport := runner.Report()

	replayReport, replayErr := budget.Replay(harness.transcript)
	recoveryObserved := finalReport.ProtectionStage == model.BudgetProtectionNormal &&
		finalReport.SamplingTier == model.BaselineSamplingNormal &&
		hasTransitionToNormal(finalReport)
	recoveredByReplay := replayErr == nil &&
		replayReport.Result.ProtectionStage == model.BudgetProtectionNormal
	if input.FaultMode != BudgetFaultRecoverable {
		recoveryObserved = false
		recoveredByReplay = replayErr == nil &&
			replayReport.Result.ProtectionStage != model.BudgetProtectionNormal
	}

	gapReason := ""
	if input.FaultMode == BudgetFaultMissingMetrics {
		gapReason = model.BudgetReasonMetricsMissing
	} else if input.FaultMode == BudgetFaultTaskError {
		gapReason = model.BudgetReasonTaskError
	}
	gapObserved := gapReason == ""
	if gapReason != "" {
		for _, attempt := range finalReport.Attempts {
			if attempt.MonotonicNS >= recoveryStart &&
				hasReason(attempt.Reasons, gapReason) {
				gapObserved = true
				break
			}
		}
	}

	checks := []BudgetCheck{
		budgetCheck("normal_baseline", normalObserved, "normal_observed", "normal_not_observed"),
		budgetCheck(
			"dense_limit",
			elevatedObserved && sustainedObserved && noElevatedAfterDense,
			"dense_window_bounded",
			"dense_window_or_tier_transition_invalid",
		),
		budgetCheck(
			"budget_downshift",
			historyOffObserved,
			"history_off_observed",
			"budget_downshift_not_observed",
		),
		budgetCheck(
			"timeout_exit",
			timedOut && summarySlowObserved,
			"timeout_observed",
			"timeout_or_summary_slow_not_observed",
		),
		budgetCheck(
			"recovery_condition",
			recoveryObserved && recoveredByReplay,
			"recovery_observed",
			"recovery_not_observed",
		),
		budgetCheck(
			"evidence_gap",
			gapObserved,
			"evidence_gap_observed",
			"evidence_gap_missing",
		),
		budgetCheck(
			"replay_consistency",
			replayErr == nil && budgetReportsConsistent(finalReport, replayReport),
			"replay_consistent",
			"replay_mismatch",
		),
		budgetCheck(
			"self_overhead_visible",
			budgetSelfVisible(finalReport),
			"self_metrics_visible",
			"self_metrics_missing",
		),
	}
	status := BudgetValidationPass
	for _, check := range checks {
		if !check.Passed {
			status = BudgetValidationFail
			break
		}
	}
	return BudgetValidationResult{
		Status:       status,
		Checks:       checks,
		BudgetReport: finalReport,
		ReplayReport: replayReport,
		Transcript:   harness.transcript,
	}
}

func normalizedBudgetProfile(input BudgetProfileInput) BudgetProfileInput {
	if input.Start.IsZero() {
		input.Start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	if input.DenseDuration <= 0 {
		input.DenseDuration = 30 * time.Second
	}
	if input.RecoveryDuration <= 0 {
		input.RecoveryDuration = 60 * time.Second
	}
	if input.SlowTaskKind == "" {
		input.SlowTaskKind = model.BudgetTaskDigest
	}
	if input.SlowQueryDuration <= 0 {
		input.SlowQueryDuration = 5 * time.Second
	}
	if input.SlowQueryRounds < 2 {
		input.SlowQueryRounds = 2
	}
	if input.FaultMode == "" {
		input.FaultMode = BudgetFaultRecoverable
	}
	return input
}

func validBudgetFaultMode(value string) bool {
	switch value {
	case "", BudgetFaultRecoverable, BudgetFaultMissingMetrics, BudgetFaultTaskError:
		return true
	default:
		return false
	}
}

func validBudgetTaskKind(value string) bool {
	switch value {
	case model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest,
		model.BudgetTaskHistory,
		model.BudgetTaskLock:
		return true
	default:
		return false
	}
}

func failedValidation(reason string) BudgetValidationResult {
	return BudgetValidationResult{
		Status: BudgetValidationFail,
		Checks: []BudgetCheck{{
			Name:   "profile_execution",
			Passed: false,
			Reason: reason,
		}},
	}
}

func budgetCheck(name string, passed bool, okReason, failReason string) BudgetCheck {
	reason := failReason
	if passed {
		reason = okReason
	}
	return BudgetCheck{Name: name, Passed: passed, Reason: reason}
}

func hasTransitionToNormal(report model.BudgetReport) bool {
	for _, transition := range report.Transitions {
		if transition.ToProtectionStage == model.BudgetProtectionNormal {
			return true
		}
	}
	return false
}

func hasAttemptReason(report model.BudgetReport, wanted string) bool {
	for _, attempt := range report.Attempts {
		if hasReason(attempt.Reasons, wanted) {
			return true
		}
	}
	return false
}

func hasReason(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func budgetSelfVisible(report model.BudgetReport) bool {
	for _, attempt := range report.Attempts {
		value := attempt.Agent
		if value.CPUTicks == nil && value.MemoryBytes == nil && value.RSSBytes == nil {
			continue
		}
		missing := 0
		for _, reason := range value.Missing {
			if strings.Contains(reason, "unavailable") ||
				strings.Contains(reason, "invalid") {
				missing++
			}
		}
		if missing < 2 {
			return true
		}
	}
	return false
}

func budgetReportsConsistent(
	runner model.BudgetReport,
	replayed model.BudgetReplayReport,
) bool {
	result := replayed.Result
	if runner.SamplingTier != result.SamplingTier ||
		runner.ProtectionStage != result.ProtectionStage ||
		runner.Summary.AttemptCount != result.Summary.AttemptCount ||
		runner.Summary.ExecutedCount != result.Summary.ExecutedCount ||
		runner.Summary.SkippedCount != result.Summary.SkippedCount ||
		runner.Summary.TimedOutCount != result.Summary.TimedOutCount ||
		runner.Summary.TotalRows != result.Summary.TotalRows ||
		runner.Summary.TotalBytes != result.Summary.TotalBytes {
		return false
	}
	if len(runner.Transitions) != len(result.Transitions) {
		return false
	}
	for index := range runner.Transitions {
		left := runner.Transitions[index]
		right := result.Transitions[index]
		if left.FromTier != right.FromTier ||
			left.ToTier != right.ToTier ||
			left.FromProtectionStage != right.FromProtectionStage ||
			left.ToProtectionStage != right.ToProtectionStage ||
			left.Reason != right.Reason ||
			left.MonotonicNS != right.MonotonicNS {
			return false
		}
	}
	return true
}

func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

type profileClockReading struct {
	wall time.Time
	mono int64
}

type profileClock struct {
	state atomic.Pointer[profileClockReading]
}

func newProfileClock(wall time.Time, mono int64) *profileClock {
	clock := &profileClock{}
	clock.set(wall, mono)
	return clock
}

func (c *profileClock) Now() (time.Time, int64) {
	value := c.state.Load()
	return value.wall, value.mono
}

func (c *profileClock) snapshot() (time.Time, int64) {
	value := c.state.Load()
	return value.wall, value.mono
}

func (c *profileClock) set(wall time.Time, mono int64) {
	c.state.Store(&profileClockReading{wall: wall.UTC(), mono: mono})
}

type taskBehaviorKind int

const (
	taskInstant taskBehaviorKind = iota
	taskSlow
	taskTimeout
	taskMissingMetrics
	taskError
)

type taskBehavior struct {
	kind    taskBehaviorKind
	release chan struct{}
}

type taskStart struct {
	kind       string
	behavior   taskBehaviorKind
	completion chan profileCompletion
}

type profileCompletion struct {
	taskKind     string
	at           time.Time
	monotonicNS  int64
	rows         uint64
	bytes        uint64
	rowsPresent  bool
	bytesPresent bool
	taskError    bool
}

type profileTaskController struct {
	clock      *profileClock
	mu         sync.Mutex
	next       map[string]taskBehavior
	persistent map[string]taskBehavior
	started    chan taskStart
}

func newProfileTaskController(clock *profileClock) *profileTaskController {
	return &profileTaskController{
		clock:      clock,
		next:       make(map[string]taskBehavior),
		persistent: make(map[string]taskBehavior),
		started:    make(chan taskStart, 32),
	}
}

func (c *profileTaskController) handler(kind string) budget.Task {
	return func(ctx context.Context) (budget.TaskResult, error) {
		behavior := c.take(kind)
		completion := make(chan profileCompletion, 1)
		c.started <- taskStart{
			kind:       kind,
			behavior:   behavior.kind,
			completion: completion,
		}

		var (
			result budget.TaskResult
			err    error
		)
		switch behavior.kind {
		case taskSlow:
			select {
			case <-behavior.release:
				result = healthyTaskResult()
			case <-ctx.Done():
				err = ctx.Err()
			}
		case taskTimeout:
			<-ctx.Done()
			err = ctx.Err()
		case taskMissingMetrics:
			result = budget.TaskResult{}
		case taskError:
			err = errors.New("synthetic task failure")
		default:
			result = healthyTaskResult()
		}

		wall, mono := c.clock.snapshot()
		completion <- profileCompletion{
			taskKind:     kind,
			at:           wall.UTC(),
			monotonicNS:  mono,
			rows:         result.Rows,
			bytes:        result.Bytes,
			rowsPresent:  result.RowsPresent,
			bytesPresent: result.BytesPresent,
			taskError:    err != nil,
		}
		return result, err
	}
}

func healthyTaskResult() budget.TaskResult {
	return budget.TaskResult{
		Rows:         1,
		Bytes:        64,
		RowsPresent:  true,
		BytesPresent: true,
	}
}

func (c *profileTaskController) setNext(kind string, behavior taskBehavior) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next[kind] = behavior
}

func (c *profileTaskController) setPersistent(kind string, behavior taskBehavior) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.persistent[kind] = behavior
}

func (c *profileTaskController) take(kind string) taskBehavior {
	c.mu.Lock()
	defer c.mu.Unlock()
	if behavior, ok := c.next[kind]; ok {
		delete(c.next, kind)
		return behavior
	}
	if behavior, ok := c.persistent[kind]; ok {
		return behavior
	}
	return taskBehavior{kind: taskInstant}
}

type profileHarness struct {
	runner       *budget.Runner
	clock        *profileClock
	tasks        *profileTaskController
	transcript   model.BudgetReplayRecord
	start        time.Time
	startMono    int64
	currentMono  int64
	activeStarts map[string]taskStart
}

func (h *profileHarness) wall(mono int64) time.Time {
	return h.start.Add(time.Duration(mono - h.startMono))
}

func (h *profileHarness) appendEvent(event model.BudgetReplayEvent) {
	event.Sequence = uint64(len(h.transcript.Events) + 1)
	h.transcript.Events = append(h.transcript.Events, event)
}

func (h *profileHarness) appendCompletion(completion profileCompletion) {
	h.appendEvent(model.BudgetReplayEvent{
		At:           completion.at.UTC(),
		MonotonicNS:  completion.monotonicNS,
		Kind:         model.BudgetReplayEventComplete,
		TaskKind:     completion.taskKind,
		Rows:         completion.rows,
		Bytes:        completion.bytes,
		RowsPresent:  completion.rowsPresent,
		BytesPresent: completion.bytesPresent,
		TaskError:    completion.taskError,
	})
}

func (h *profileHarness) setSymptoms(history, lock bool) error {
	wall := h.wall(h.currentMono)
	h.clock.set(wall, h.currentMono)
	symptoms := budget.Symptoms{History: history, Lock: lock}
	if err := h.runner.SetSymptoms(h.currentMono, symptoms); err != nil {
		return err
	}
	h.appendEvent(model.BudgetReplayEvent{
		At:          wall,
		MonotonicNS: h.currentMono,
		Kind:        model.BudgetReplayEventSymptoms,
		Symptoms: &model.BudgetReplaySymptoms{
			History: history,
			Lock:    lock,
		},
	})
	return nil
}

func (h *profileHarness) trigger(active bool, evidence []string, mono int64) error {
	wall := h.wall(mono)
	h.clock.set(wall, mono)
	trigger := budget.Trigger{
		Active:   active,
		Evidence: append([]string(nil), evidence...),
	}
	if err := h.runner.Trigger(wall, mono, trigger); err != nil {
		return err
	}
	h.currentMono = mono
	h.appendEvent(model.BudgetReplayEvent{
		At:          wall,
		MonotonicNS: mono,
		Kind:        model.BudgetReplayEventTrigger,
		Trigger: &model.BudgetReplayTrigger{
			Active:   active,
			Evidence: append([]string(nil), evidence...),
		},
	})
	return nil
}

func (h *profileHarness) advanceOnce(mono int64) ([]budget.Action, error) {
	if mono < h.currentMono {
		mono = h.currentMono
	}
	wall := h.wall(mono)
	h.clock.set(wall, mono)
	h.currentMono = mono
	h.appendEvent(model.BudgetReplayEvent{
		At:          wall,
		MonotonicNS: mono,
		Kind:        model.BudgetReplayEventAdvance,
	})
	actions, err := h.runner.Step(context.Background(), wall, mono)
	if err != nil {
		return nil, err
	}

	runCount := 0
	for _, action := range actions {
		if action.Kind == budget.ActionRun {
			runCount++
		}
	}
	starts := make([]taskStart, 0, runCount)
	for index := 0; index < runCount; index++ {
		start, err := waitTaskStart(h.tasks.started)
		if err != nil {
			return nil, err
		}
		starts = append(starts, start)
		switch start.behavior {
		case taskSlow, taskTimeout:
			h.activeStarts[start.kind] = start
		default:
			completion, err := waitProfileCompletion(start.completion)
			if err != nil {
				return nil, err
			}
			h.appendCompletion(completion)
		}
	}
	for _, action := range actions {
		if action.Kind != budget.ActionTimeout {
			continue
		}
		start, ok := h.activeStarts[action.TaskKind]
		if !ok {
			continue
		}
		completion, err := waitProfileCompletion(start.completion)
		if err != nil {
			return nil, err
		}
		h.appendCompletion(completion)
		delete(h.activeStarts, action.TaskKind)
	}
	return actions, nil
}

const profileWaitTimeout = 2 * time.Second

func waitTaskStart(values <-chan taskStart) (taskStart, error) {
	timer := time.NewTimer(profileWaitTimeout)
	defer timer.Stop()
	select {
	case value := <-values:
		return value, nil
	case <-timer.C:
		return taskStart{}, errors.New("task start timeout")
	}
}

func waitProfileCompletion(
	values <-chan profileCompletion,
) (profileCompletion, error) {
	timer := time.NewTimer(profileWaitTimeout)
	defer timer.Stop()
	select {
	case value := <-values:
		return value, nil
	case <-timer.C:
		return profileCompletion{}, errors.New("task completion timeout")
	}
}

func (h *profileHarness) runUntil(targetMono int64) error {
	if targetMono < h.currentMono {
		targetMono = h.currentMono
	}
	for steps := 0; steps < 100_000; steps++ {
		next, ok := h.runner.NextWakeup()
		if !ok || next > targetMono {
			if h.currentMono < targetMono {
				if _, err := h.advanceOnce(targetMono); err != nil {
					return err
				}
			}
			return nil
		}
		if next < h.currentMono {
			next = h.currentMono
		}
		if _, err := h.advanceOnce(next); err != nil {
			return err
		}
	}
	return errors.New("profile event limit exceeded")
}

func (h *profileHarness) settle() error {
	before := len(h.runner.Report().Attempts)
	for index := 0; index < 8; index++ {
		if _, err := h.advanceOnce(h.currentMono); err != nil {
			return err
		}
		after := len(h.runner.Report().Attempts)
		if index > 0 && after == before {
			return nil
		}
		before = after
	}
	return nil
}

func (h *profileHarness) runSlowCompletion(
	kind string,
	configuredDuration time.Duration,
) error {
	release := make(chan struct{})
	h.tasks.setNext(kind, taskBehavior{kind: taskSlow, release: release})
	var (
		start        taskStart
		completionAt int64
		haveStart    bool
	)
	for steps := 0; steps < 10_000; steps++ {
		next, _ := h.runner.NextWakeup()
		if next < h.currentMono {
			next = h.currentMono
		}
		if haveStart && next >= completionAt {
			h.clock.set(h.wall(completionAt), completionAt)
			close(release)
			completion, err := waitProfileCompletion(start.completion)
			if err != nil {
				return err
			}
			h.appendCompletion(completion)
			delete(h.activeStarts, kind)
			before := len(h.runner.Report().Attempts)
			for attempts := 0; attempts < 8 && len(h.runner.Report().Attempts) == before; attempts++ {
				if _, err := h.advanceOnce(completionAt); err != nil {
					return err
				}
			}
			return nil
		}
		actions, err := h.advanceOnce(next)
		if err != nil {
			return err
		}
		if haveStart {
			continue
		}
		for _, action := range actions {
			if action.Kind != budget.ActionRun || action.TaskKind != kind {
				continue
			}
			start = h.activeStarts[kind]
			haveStart = true
			delay := slowCompletionDelay(action.IntervalNS, configuredDuration)
			completionAt = action.StartedMonotonicNS + int64(delay)
			break
		}
	}
	return errors.New("slow completion sequence did not start")
}

func slowCompletionDelay(intervalNS int64, configured time.Duration) time.Duration {
	interval := time.Duration(intervalNS)
	if interval <= 0 {
		interval = time.Second
	}
	quarter := interval / 4
	delay := configured
	if delay <= quarter {
		delay = quarter + 1
	}
	if delay >= interval {
		delay = interval / 2
		if delay <= quarter {
			delay = quarter + 1
		}
	}
	return delay
}

func (h *profileHarness) runTimeout(kind string) error {
	h.tasks.setNext(kind, taskBehavior{kind: taskTimeout})
	sawRun := false
	for steps := 0; steps < 10_000; steps++ {
		next, ok := h.runner.NextWakeup()
		if !ok {
			return errors.New("timeout sequence has no wakeup")
		}
		if next < h.currentMono {
			next = h.currentMono
		}
		actions, err := h.advanceOnce(next)
		if err != nil {
			return err
		}
		for _, action := range actions {
			if action.TaskKind != kind {
				continue
			}
			if action.Kind == budget.ActionRun {
				sawRun = true
			}
			if action.Kind == budget.ActionTimeout && sawRun {
				return nil
			}
		}
	}
	return errors.New("timeout sequence did not occur")
}
