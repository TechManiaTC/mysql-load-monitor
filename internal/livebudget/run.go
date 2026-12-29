package livebudget

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"time"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/model"
)

const (
	SchemaVersion = "1"
	RuleVersion   = "budget-live-v1"
)

func Run(
	ctx context.Context,
	options Options,
	deps Dependencies,
) (Result, error) {
	options, err := normalizeOptions(options)
	if err != nil {
		return Result{}, err
	}
	if deps.Tasks == nil || deps.Pressure == nil {
		return Result{}, ErrInvalidOptions
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clock := deps.Clock
	if clock == nil {
		clock = capture.NewSystemClock()
	}
	startWall, startMono := clock.Now()
	if startWall.IsZero() || startMono < 0 {
		return Result{}, ErrInvalidOptions
	}

	harness := &liveHarness{
		clock:       clock,
		currentMono: startMono,
		transcript: model.BudgetReplayRecord{
			SchemaVersion:     model.BudgetSchemaVersion,
			RuleVersion:       model.BudgetRuleVersion,
			InstanceID:        options.InstanceID,
			CaptureGeneration: "measure-live-budget",
			Config: model.BudgetReplayConfig{
				Seed:               options.Seed,
				DenseDurationNS:    int64(options.DenseDuration),
				RecoveryDurationNS: int64(options.RecoveryDuration),
			},
			Events: []model.BudgetReplayEvent{},
		},
	}

	tasks := make(map[string]budget.TaskSpec, 6)
	for _, kind := range []string{
		model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest,
		model.BudgetTaskHistory,
		model.BudgetTaskLock,
	} {
		kind := kind
		tasks[kind] = budget.TaskSpec{Run: func(taskCtx context.Context) (budget.TaskResult, error) {
			return deps.Tasks.RunTask(taskCtx, kind)
		}}
	}
	runner, err := budget.NewRunner(budget.Options{
		InstanceID:        options.InstanceID,
		CaptureGeneration: "measure-live-budget",
		Start:             startWall.UTC(),
		StartMonotonicNS:  startMono,
		Seed:              options.Seed,
		DenseDuration:     options.DenseDuration,
		RecoveryDuration:  options.RecoveryDuration,
		AgentMetrics:      deps.AgentMetrics,
		Clock:             clock,
		RecordCompletions: true,
	}, tasks)
	if err != nil {
		return Result{}, err
	}
	harness.runner = runner

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := harness.setSymptoms(runCtx, true, true); err != nil {
		return Result{}, err
	}
	normalEnd := startMono + int64(options.NormalDuration)
	if _, err := harness.runUntil(runCtx, normalEnd, nil); err != nil {
		return Result{}, err
	}
	normalReport := runner.Report()
	observed := Observed{
		NormalBaseline: normalReport.ProtectionStage == model.BudgetProtectionNormal &&
			normalReport.SamplingTier == model.BaselineSamplingNormal &&
			normalReport.Summary.ExecutedCount > 0,
	}

	pressureStarted := false
	pressureErr := deps.Pressure.Start(runCtx)
	if pressureErr == nil {
		pressureStarted = true
		if err := harness.trigger(
			runCtx,
			true,
			[]string{options.TriggerEvidence},
		); err != nil {
			_ = deps.Pressure.Stop()
			return Result{}, err
		}
		triggerDeadline := harness.currentMono + int64(options.TriggerTimeout)
		if _, err := harness.runUntil(runCtx, triggerDeadline, func() bool {
			return runner.Report().ProtectionStage == model.BudgetProtectionSummarySlow
		}); err != nil {
			_ = deps.Pressure.Stop()
			return Result{}, err
		}
	}

	stressedReport := runner.Report()
	observed.TimeoutExit = stressedReport.Summary.TimedOutCount > 0
	observed.HistoryOff = hasProtectionStage(
		stressedReport,
		model.BudgetProtectionHistoryOff,
	)
	observed.SummarySlow = stressedReport.ProtectionStage == model.BudgetProtectionSummarySlow &&
		hasProtectionStage(stressedReport, model.BudgetProtectionSummarySlow)

	stopErr := deps.Pressure.Stop()
	if pressureErr == nil && stopErr != nil {
		return Result{}, stopErr
	}
	if err := harness.trigger(runCtx, false, nil); err != nil {
		return Result{}, err
	}
	if runner.Report().ProtectionStage != model.BudgetProtectionNormal {
		recoveryDeadline := harness.currentMono +
			int64(3*options.RecoveryDuration) +
			int64(2*time.Second)
		if _, err := harness.runUntil(runCtx, recoveryDeadline, func() bool {
			report := runner.Report()
			return report.ProtectionStage == model.BudgetProtectionNormal &&
				report.SamplingTier == model.BaselineSamplingNormal
		}); err != nil {
			return Result{}, err
		}
	}
	finalReport := runner.Report()
	cancel()

	observed.Recovery = finalReport.ProtectionStage == model.BudgetProtectionNormal &&
		finalReport.SamplingTier == model.BaselineSamplingNormal
	replayReport, replayErr := budget.Replay(harness.transcript)
	recoveredByReplay := replayErr == nil &&
		replayReport.Result.ProtectionStage == model.BudgetProtectionNormal &&
		replayReport.Result.SamplingTier == model.BaselineSamplingNormal
	replayConsistent := replayErr == nil &&
		reportsConsistent(finalReport, replayReport.Result)
	pressureStats := deps.Pressure.Stats()

	checks := []Check{
		check("normal_baseline", observed.NormalBaseline, "normal_observed", "normal_not_observed"),
		check(
			"pressure_started",
			pressureStarted && pressureStats.Connections >= options.Pressure.Connections &&
				pressureStats.Templates >= options.Pressure.Templates &&
				pressureStats.ExecutedQueries > 0,
			"pressure_observed",
			"pressure_not_started",
		),
		check("timeout_exit", observed.TimeoutExit, "timeout_observed", "timeout_not_observed"),
		check(
			"budget_downshift",
			observed.HistoryOff && observed.SummarySlow,
			"degrade_observed",
			"degrade_not_observed",
		),
		check(
			"recovery_condition",
			observed.Recovery && recoveredByReplay,
			"recovery_observed",
			"recovery_not_observed",
		),
		check(
			"replay_consistency",
			replayConsistent,
			"replay_consistent",
			"replay_mismatch",
		),
		check(
			"self_overhead_visible",
			selfMetricsVisible(finalReport),
			"self_metrics_visible",
			"self_metrics_missing",
		),
	}
	status := "pass"
	for _, item := range checks {
		if !item.Passed {
			status = "fail"
			break
		}
	}
	result := Result{
		SchemaVersion: SchemaVersion,
		RuleVersion:   RuleVersion,
		EvidenceMode:  EvidenceModeLive,
		Status:        status,
		GeneratedAt:   finalReportTime(finalReport, startWall),
		InstanceID:    options.InstanceID,
		Config: Config{
			Seed:                  options.Seed,
			NormalDurationNS:      int64(options.NormalDuration),
			TriggerTimeoutNS:      int64(options.TriggerTimeout),
			DenseDurationNS:       int64(options.DenseDuration),
			RecoveryDurationNS:    int64(options.RecoveryDuration),
			PressureConnections:   options.Pressure.Connections,
			PressureTemplates:     options.Pressure.Templates,
			PressureIntervalNS:    int64(options.Pressure.Interval),
			PressureTemplateBytes: options.Pressure.TemplateBytes,
			TriggerEvidence:       options.TriggerEvidence,
		},
		Checks:       checks,
		Observed:     observed,
		Pressure:     pressureStats,
		BudgetReport: finalReport,
		ReplayReport: replayReport,
		Transcript:   harness.transcript,
	}
	return result, nil
}

type liveHarness struct {
	runner      *budget.Runner
	clock       budget.Clock
	currentMono int64
	transcript  model.BudgetReplayRecord
}

func (h *liveHarness) setSymptoms(
	ctx context.Context,
	history,
	lock bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	wall, mono := h.clock.Now()
	if mono < h.currentMono {
		mono = h.currentMono
	}
	if err := h.runner.SetSymptoms(mono, budget.Symptoms{
		History: history,
		Lock:    lock,
	}); err != nil {
		return err
	}
	h.currentMono = mono
	h.appendEvent(model.BudgetReplayEvent{
		At:          wall.UTC(),
		MonotonicNS: mono,
		Kind:        model.BudgetReplayEventSymptoms,
		Symptoms: &model.BudgetReplaySymptoms{
			History: history,
			Lock:    lock,
		},
	})
	return nil
}

func (h *liveHarness) trigger(
	ctx context.Context,
	active bool,
	evidence []string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	wall, mono := h.clock.Now()
	if mono < h.currentMono {
		mono = h.currentMono
	}
	trigger := budget.Trigger{
		Active:   active,
		Evidence: append([]string(nil), evidence...),
	}
	if err := h.runner.Trigger(wall.UTC(), mono, trigger); err != nil {
		return err
	}
	h.currentMono = mono
	h.appendEvent(model.BudgetReplayEvent{
		At:          wall.UTC(),
		MonotonicNS: mono,
		Kind:        model.BudgetReplayEventTrigger,
		Trigger: &model.BudgetReplayTrigger{
			Active:   active,
			Evidence: append([]string(nil), evidence...),
		},
	})
	return nil
}

func (h *liveHarness) runUntil(
	ctx context.Context,
	targetMono int64,
	stop func() bool,
) (bool, error) {
	for {
		if stop != nil && stop() {
			return true, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if h.currentMono >= targetMono {
			return false, nil
		}
		next, ok := h.runner.NextWakeup()
		if !ok || next > targetMono {
			next = targetMono
		}
		if next < h.currentMono {
			next = h.currentMono
		}
		_, nowMono := h.clock.Now()
		if nowMono < next {
			timer := time.NewTimer(time.Duration(next - nowMono))
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return false, ctx.Err()
			case <-h.runner.Ready():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				continue
			case <-timer.C:
			}
			_, nowMono = h.clock.Now()
			if nowMono < next {
				continue
			}
		}
		wall, mono := h.clock.Now()
		advanceIndex := h.eventInsertIndex(model.BudgetReplayEvent{
			At:          wall.UTC(),
			MonotonicNS: mono,
			Kind:        model.BudgetReplayEventAdvance,
		})
		h.insertEvent(advanceIndex, model.BudgetReplayEvent{
			At:          wall.UTC(),
			MonotonicNS: mono,
			Kind:        model.BudgetReplayEventAdvance,
		})
		if _, err := h.runner.Step(ctx, wall.UTC(), mono); err != nil {
			return false, err
		}
		h.recordAppliedCompletions(
			h.runner.DrainAppliedCompletions(),
			advanceIndex,
		)
		h.currentMono = mono
		runtime.Gosched()
	}
}

func (h *liveHarness) recordAppliedCompletions(
	completions []budget.AppliedCompletion,
	advanceIndex int,
) {
	advancePosition := advanceIndex
	for _, completion := range completions {
		if completion.Late {
			continue
		}
		h.insertEvent(advancePosition, completionEvent(completion))
		advancePosition++
	}
	for _, completion := range completions {
		if !completion.Late {
			continue
		}
		event := completionEvent(completion)
		if event.MonotonicNS <
			h.transcript.Events[advancePosition].MonotonicNS {
			index := advancePosition
			for index > 0 &&
				h.transcript.Events[index-1].MonotonicNS >
					event.MonotonicNS {
				index--
			}
			h.insertEvent(index, event)
			advancePosition++
			continue
		}
		h.insertEvent(len(h.transcript.Events), event)
	}
}

func completionEvent(completion budget.AppliedCompletion) model.BudgetReplayEvent {
	return model.BudgetReplayEvent{
		At:           completion.CompletedAt.UTC(),
		MonotonicNS:  completion.MonotonicNS,
		Kind:         model.BudgetReplayEventComplete,
		TaskKind:     completion.TaskKind,
		Rows:         completion.Result.Rows,
		Bytes:        completion.Result.Bytes,
		TaskError:    completion.TaskError,
		RowsPresent:  completion.Result.RowsPresent,
		BytesPresent: completion.Result.BytesPresent,
	}
}

func (h *liveHarness) appendEvent(event model.BudgetReplayEvent) {
	index := h.eventInsertIndex(event)
	h.insertEvent(index, event)
}

func (h *liveHarness) eventInsertIndex(event model.BudgetReplayEvent) int {
	index := len(h.transcript.Events)
	for index > 0 &&
		h.transcript.Events[index-1].MonotonicNS > event.MonotonicNS {
		index--
	}
	return index
}

func (h *liveHarness) insertEvent(index int, event model.BudgetReplayEvent) {
	event.At = event.At.UTC()
	h.transcript.Events = append(h.transcript.Events, model.BudgetReplayEvent{})
	copy(h.transcript.Events[index+1:], h.transcript.Events[index:])
	h.transcript.Events[index] = event
	for position := range h.transcript.Events {
		h.transcript.Events[position].Sequence = uint64(position + 1)
	}
}

func check(name string, passed bool, okReason, failReason string) Check {
	reason := failReason
	if passed {
		reason = okReason
	}
	return Check{Name: name, Passed: passed, Reason: reason}
}

func hasProtectionStage(report model.BudgetReport, stage string) bool {
	if report.ProtectionStage == stage {
		return true
	}
	for _, transition := range report.Transitions {
		if transition.ToProtectionStage == stage {
			return true
		}
	}
	return false
}

func reportsConsistent(runner, replayed model.BudgetReport) bool {
	if runner.ProtectionStage != replayed.ProtectionStage ||
		runner.SamplingTier != replayed.SamplingTier ||
		runner.Summary.AttemptCount != replayed.Summary.AttemptCount ||
		runner.Summary.ExecutedCount != replayed.Summary.ExecutedCount ||
		runner.Summary.SkippedCount != replayed.Summary.SkippedCount ||
		runner.Summary.TimedOutCount != replayed.Summary.TimedOutCount ||
		runner.Summary.TotalRows != replayed.Summary.TotalRows ||
		runner.Summary.TotalBytes != replayed.Summary.TotalBytes ||
		len(runner.Transitions) != len(replayed.Transitions) {
		return false
	}
	for index := range runner.Transitions {
		left := runner.Transitions[index]
		right := replayed.Transitions[index]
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

func selfMetricsVisible(report model.BudgetReport) bool {
	for _, attempt := range report.Attempts {
		value := attempt.Agent
		if value.CPUTicks == nil &&
			value.MemoryBytes == nil &&
			value.RSSBytes == nil {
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

func finalReportTime(report model.BudgetReport, fallback time.Time) time.Time {
	if len(report.Attempts) > 0 {
		return report.Attempts[len(report.Attempts)-1].At.UTC()
	}
	return fallback.UTC()
}

func validateReplayResult(report model.BudgetReplayReport, err error) error {
	if err != nil {
		return fmt.Errorf("replay live budget transcript: %w", err)
	}
	if report.Result.ProtectionStage != model.BudgetProtectionNormal {
		return errors.New("live budget replay did not recover")
	}
	return nil
}
