package budget

import (
	"errors"
	"math"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var (
	ErrInvalidOptions = errors.New("invalid budget scheduler options")
	ErrInvalidTime    = errors.New("invalid scheduler time")
	ErrInvalidTrigger = errors.New("invalid trigger")
	ErrUnknownExec    = errors.New("unknown execution")
)

const (
	ActionRun     = "run"
	ActionTimeout = "timeout"
	ActionSkip    = "skip"
)

var taskOrder = []string{
	model.BudgetTaskProcess,
	model.BudgetTaskActivity,
	model.BudgetTaskGlobal,
	model.BudgetTaskDigest,
	model.BudgetTaskHistory,
	model.BudgetTaskLock,
}

type Options struct {
	InstanceID        string
	CaptureGeneration string
	Start             time.Time
	StartMonotonicNS  int64
	Seed              uint64
	DenseDuration     time.Duration
	RecoveryDuration  time.Duration
	AgentMetrics      func() model.BudgetAgentOverhead
	Clock             Clock
	RecordCompletions bool
}

type Clock interface {
	Now() (time.Time, int64)
}

type Symptoms struct {
	History bool
	Lock    bool
}

type Trigger struct {
	Active   bool
	Evidence []string
}

type TaskResult struct {
	Rows         uint64
	Bytes        uint64
	RowsPresent  bool
	BytesPresent bool
}

type Action struct {
	Kind                 string
	TaskKind             string
	ExecutionID          uint64
	ScheduledMonotonicNS int64
	StartedMonotonicNS   int64
	StartedAt            time.Time
	IntervalNS           int64
	TimeoutNS            int64
}

type Scheduler struct {
	options Options

	lastMonotonicNS int64
	nextExecutionID uint64
	inFlight        map[string]inFlightState
	nextDue         map[string]int64
	lastRun         map[string]int64
	interval        map[string]int64
	random          map[string]*deterministicRNG
	tier            string
	triggerActive   bool
	denseStartNS    int64
	denseStarted    bool
	denseExpired    bool
	coolingDown     bool
	cooldownStartNS int64
	symptoms        Symptoms
	firstTrigger    *model.BudgetFirstTriggerScene
	lastWall        time.Time
	denseDurationNS int64
	attempts        []model.BudgetAttempt
	stage           string
	recoveryStartNS *int64
	pendingValid    map[string]struct{}
	consecutiveSlow map[string]int
	transitions     []model.BudgetTransition
	recoveryNS      int64
	lastAgent       *model.BudgetAgentOverhead
	lastAgentMonoNS int64
}

type inFlightState struct {
	executionID uint64
	startedMono int64
	startedWall time.Time
	intervalNS  int64
	deadlineNS  int64
	timedOut    bool
	tier        string
	stage       string
}

func NewScheduler(options Options) (*Scheduler, error) {
	if !record.ValidIdentifier(options.InstanceID) ||
		(options.CaptureGeneration != "" &&
			!record.ValidIdentifier(options.CaptureGeneration)) ||
		options.Start.IsZero() ||
		options.StartMonotonicNS < 0 {
		return nil, ErrInvalidOptions
	}
	if options.DenseDuration < 0 {
		return nil, ErrInvalidOptions
	}
	if options.RecoveryDuration < 0 {
		return nil, ErrInvalidOptions
	}
	if options.DenseDuration == 0 {
		options.DenseDuration = 30 * time.Second
	}
	if options.RecoveryDuration == 0 {
		options.RecoveryDuration = 60 * time.Second
	}
	if options.CaptureGeneration == "" {
		options.CaptureGeneration = "capture-budget"
	}
	options.Start = options.Start.UTC()

	scheduler := &Scheduler{
		options:         options,
		lastMonotonicNS: options.StartMonotonicNS,
		inFlight:        make(map[string]inFlightState),
		nextDue:         make(map[string]int64),
		lastRun:         make(map[string]int64),
		interval:        make(map[string]int64),
		random:          make(map[string]*deterministicRNG),
		tier:            normalTier,
		lastWall:        options.Start.UTC(),
		denseDurationNS: int64(options.DenseDuration),
		stage:           model.BudgetProtectionNormal,
		pendingValid:    make(map[string]struct{}),
		consecutiveSlow: make(map[string]int),
		recoveryNS:      int64(options.RecoveryDuration),
	}
	for _, kind := range taskOrder {
		scheduler.random[kind] = newDeterministicRNG(options.Seed, kind)
	}
	scheduler.rescheduleAll(options.StartMonotonicNS, true)
	return scheduler, nil
}

func (s *Scheduler) SetSymptoms(monotonicNS int64, symptoms Symptoms) error {
	if monotonicNS < s.lastMonotonicNS {
		return ErrInvalidTime
	}
	previous := s.symptoms
	s.symptoms = symptoms
	s.lastMonotonicNS = monotonicNS
	if symptoms.History && !previous.History {
		s.enableSymptomTask(model.BudgetTaskHistory, monotonicNS)
	}
	if symptoms.Lock && !previous.Lock {
		s.enableSymptomTask(model.BudgetTaskLock, monotonicNS)
	}
	return nil
}

func (s *Scheduler) enableSymptomTask(kind string, monotonicNS int64) {
	s.raiseSymptomDue(kind, monotonicNS)
}

func (s *Scheduler) raiseSymptomDue(kind string, monotonicNS int64) {
	minimumSpacingNS := s.syncInterval(kind)
	if minimumSpacingNS < int64(time.Second) {
		minimumSpacingNS = int64(time.Second)
	}
	due, exists := s.nextDue[kind]
	if !exists || due < monotonicNS {
		due = monotonicNS
	}
	if lastRun, ran := s.lastRun[kind]; ran {
		nextAllowed := lastRun + minimumSpacingNS
		if due < nextAllowed {
			due = nextAllowed
		}
	}
	s.nextDue[kind] = due
}

func (s *Scheduler) Trigger(wall time.Time, monotonicNS int64, trigger Trigger) error {
	if wall.IsZero() || monotonicNS < s.lastMonotonicNS {
		return ErrInvalidTime
	}
	for _, evidence := range trigger.Evidence {
		if !validEvidence(evidence) {
			return ErrInvalidTrigger
		}
	}
	s.lastMonotonicNS = monotonicNS
	s.lastWall = wall.UTC()

	hasEvidence := len(trigger.Evidence) > 0
	if !trigger.Active || !hasEvidence {
		if s.triggerActive {
			s.markDenseExpired(monotonicNS)
			s.triggerActive = false
			s.tier = normalTier
			if s.denseStarted {
				s.coolingDown = true
				s.cooldownStartNS = monotonicNS
			}
			s.rescheduleAfterTierChange(monotonicNS)
		}
		return nil
	}
	if s.triggerActive {
		s.expireDenseTier(monotonicNS)
		return nil
	}

	s.markDenseExpired(monotonicNS)
	startNewEpisode := !s.denseStarted ||
		(s.coolingDown && monotonicNS-s.cooldownStartNS >= denseCooldownNS)
	s.triggerActive = true
	s.coolingDown = false
	if startNewEpisode {
		s.denseStarted = true
		s.denseStartNS = monotonicNS
		s.denseExpired = false
		s.tier = elevatedTier
	} else if s.denseExpired {
		s.tier = sustainedTier
	} else {
		s.tier = elevatedTier
	}
	if startNewEpisode {
		s.firstTrigger = &model.BudgetFirstTriggerScene{
			At:          wall.UTC(),
			MonotonicNS: monotonicNS,
			Tier:        s.reportTier(),
			Evidence:    append([]string{}, trigger.Evidence...),
		}
	}
	s.rescheduleAfterTierChange(monotonicNS)
	return nil
}

func (s *Scheduler) Advance(wall time.Time, monotonicNS int64) ([]Action, error) {
	if wall.IsZero() || monotonicNS < s.lastMonotonicNS {
		return nil, ErrInvalidTime
	}
	s.lastMonotonicNS = monotonicNS
	s.lastWall = wall.UTC()
	wall = wall.UTC()

	s.expireDenseTier(monotonicNS)
	actions := make([]Action, 0, len(taskOrder))
	for _, kind := range taskOrder {
		state, running := s.inFlight[kind]
		if !running || state.timedOut || monotonicNS < state.deadlineNS {
			continue
		}
		state.timedOut = true
		s.inFlight[kind] = state
		actions = append(
			actions,
			s.recordTimeout(kind, state, wall, monotonicNS),
		)
	}

	for _, kind := range taskOrder {
		if !s.taskRunnable(kind) {
			continue
		}
		due := s.nextDue[kind]
		if due > monotonicNS {
			continue
		}
		if state, running := s.inFlight[kind]; running {
			s.interruptRecovery(kind)
			intervalNS := s.interval[kind]
			reason := model.BudgetReasonInFlight
			if state.timedOut {
				reason = model.BudgetReasonAfterTimeout
			}
			s.recordAttempt(model.BudgetAttempt{
				TaskKind:        kind,
				Skipped:         true,
				SkipReason:      reason,
				At:              wall,
				MonotonicNS:     monotonicNS,
				IntervalNS:      intervalNS,
				Tier:            s.reportTier(),
				ProtectionStage: s.stage,
				Reasons:         []string{reason},
			})
			actions = append(actions, Action{
				Kind:                 ActionSkip,
				TaskKind:             kind,
				ExecutionID:          state.executionID,
				ScheduledMonotonicNS: due,
				StartedMonotonicNS:   monotonicNS,
				StartedAt:            wall,
				IntervalNS:           intervalNS,
			})
			s.nextDue[kind] = monotonicNS + intervalNS
			continue
		}
		intervalNS := s.interval[kind]
		s.nextExecutionID++
		executionID := s.nextExecutionID
		timeoutNS := intervalNS
		s.inFlight[kind] = inFlightState{
			executionID: executionID,
			startedMono: monotonicNS,
			startedWall: wall,
			intervalNS:  intervalNS,
			deadlineNS:  monotonicNS + timeoutNS,
			tier:        s.reportTier(),
			stage:       s.stage,
		}
		s.lastRun[kind] = monotonicNS
		actions = append(actions, Action{
			Kind:                 ActionRun,
			TaskKind:             kind,
			ExecutionID:          executionID,
			ScheduledMonotonicNS: due,
			StartedMonotonicNS:   monotonicNS,
			StartedAt:            wall,
			IntervalNS:           intervalNS,
			TimeoutNS:            timeoutNS,
		})
		s.scheduleNext(kind, monotonicNS)
	}
	if s.stage != model.BudgetProtectionNormal &&
		s.recoveryStartNS != nil &&
		!s.hasPendingValid() &&
		monotonicNS-*s.recoveryStartNS >= s.recoveryNS {
		s.recoverOneStage(wall, monotonicNS)
	}
	return actions, nil
}

func (s *Scheduler) rescheduleAll(monotonicNS int64, initial bool) {
	for _, kind := range taskOrder {
		if !s.taskRunnable(kind) {
			continue
		}
		intervalNS := s.syncInterval(kind)
		if initial {
			s.nextDue[kind] = monotonicNS
		} else {
			s.nextDue[kind] = monotonicNS + intervalNS
		}
	}
}

func (s *Scheduler) rescheduleAfterTierChange(monotonicNS int64) {
	for _, kind := range taskOrder {
		if !s.taskRunnable(kind) {
			continue
		}
		oldInterval, hadInterval := s.interval[kind]
		newInterval := s.syncInterval(kind)
		due, hasDue := s.nextDue[kind]
		minDue := int64(0)
		hasMinDue := false
		if lastRun, ran := s.lastRun[kind]; ran {
			minDue = lastRun + newInterval
			hasMinDue = true
		}
		if hadInterval && oldInterval == newInterval {
			if !hasDue {
				due = monotonicNS
				if hasMinDue && due < minDue {
					due = minDue
				}
			} else if hasMinDue && due < minDue {
				due = minDue
			}
			s.nextDue[kind] = due
			continue
		}
		candidate := monotonicNS
		if hasMinDue && candidate < minDue {
			candidate = minDue
		}
		if hasDue && due < candidate && (!hasMinDue || due >= minDue) {
			candidate = due
		}
		s.nextDue[kind] = candidate
	}
}

func (s *Scheduler) markDenseExpired(monotonicNS int64) {
	if !s.denseStarted || s.denseExpired {
		return
	}
	if monotonicNS >= s.denseStartNS+s.denseDurationNS {
		s.denseExpired = true
	}
}

func (s *Scheduler) expireDenseTier(monotonicNS int64) {
	s.markDenseExpired(monotonicNS)
	if !s.denseExpired || !s.triggerActive || s.tier != elevatedTier {
		return
	}
	s.tier = sustainedTier
	s.rescheduleAfterTierChange(monotonicNS)
}

func (s *Scheduler) scheduleNext(kind string, monotonicNS int64) {
	intervalNS := s.syncInterval(kind)
	s.nextDue[kind] = monotonicNS + intervalNS
}

func (s *Scheduler) NextWakeup() (int64, bool) {
	var earliest int64
	found := false
	consider := func(value int64) {
		if !found || value < earliest {
			earliest = value
			found = true
		}
	}
	for _, kind := range taskOrder {
		if s.taskRunnable(kind) {
			consider(s.nextDue[kind])
		}
	}
	for _, state := range s.inFlight {
		if !state.timedOut {
			consider(state.deadlineNS)
		}
	}
	if s.tier == elevatedTier && s.triggerActive && !s.denseExpired {
		consider(s.denseStartNS + s.denseDurationNS)
	}
	if s.stage != model.BudgetProtectionNormal && s.recoveryStartNS != nil {
		consider(*s.recoveryStartNS + s.recoveryNS)
	}
	if found && earliest < s.lastMonotonicNS {
		earliest = s.lastMonotonicNS
	}
	return earliest, found
}

func (s *Scheduler) Complete(
	executionID uint64,
	wall time.Time,
	monotonicNS int64,
	result TaskResult,
) error {
	return s.complete(executionID, wall, monotonicNS, result, nil)
}

func (s *Scheduler) CompleteWithError(
	executionID uint64,
	wall time.Time,
	monotonicNS int64,
	result TaskResult,
	taskErr error,
) error {
	return s.complete(executionID, wall, monotonicNS, result, taskErr)
}

func (s *Scheduler) completionBeforeDeadline(executionID uint64, monotonicNS int64) bool {
	for _, state := range s.inFlight {
		if state.executionID == executionID {
			return !state.timedOut && monotonicNS < state.deadlineNS
		}
	}
	return false
}

func (s *Scheduler) validateCompletionTime(
	executionID uint64,
	wall time.Time,
	monotonicNS int64,
) error {
	if wall.IsZero() || monotonicNS < 0 {
		return ErrInvalidTime
	}
	for _, state := range s.inFlight {
		if state.executionID == executionID && monotonicNS < state.startedMono {
			return ErrInvalidTime
		}
	}
	return nil
}

func (s *Scheduler) complete(
	executionID uint64,
	wall time.Time,
	monotonicNS int64,
	result TaskResult,
	taskErr error,
) error {
	if err := s.validateCompletionTime(executionID, wall, monotonicNS); err != nil {
		return ErrInvalidTime
	}
	for kind, state := range s.inFlight {
		if state.executionID == executionID {
			delete(s.inFlight, kind)
			if monotonicNS > s.lastMonotonicNS {
				s.lastMonotonicNS = monotonicNS
				s.lastWall = wall.UTC()
			}
			if state.timedOut {
				return nil
			}
			if monotonicNS >= state.deadlineNS {
				s.recordTimeout(kind, state, wall, monotonicNS)
				return nil
			}
			durationNS := monotonicNS - state.startedMono
			slow := durationNS > state.intervalNS/4
			var rows, bytes *uint64
			if taskErr == nil {
				rows = result.rowsPointer()
				bytes = result.bytesPointer()
			}
			reasons := []string{}
			if taskErr != nil {
				reasons = append(reasons, model.BudgetReasonTaskError)
			} else if rows == nil || bytes == nil {
				reasons = append(reasons, model.BudgetReasonMetricsMissing)
			}
			if slow {
				reasons = append(reasons, model.BudgetReasonSlowPair)
			}
			s.recordAttempt(model.BudgetAttempt{
				TaskKind:           kind,
				Executed:           true,
				At:                 wall.UTC(),
				MonotonicNS:        monotonicNS,
				StartedAt:          timePointer(state.startedWall),
				StartedMonotonicNS: int64Pointer(state.startedMono),
				DurationNS:         int64Pointer(durationNS),
				Rows:               rows,
				Bytes:              bytes,
				IntervalNS:         state.intervalNS,
				Tier:               state.tier,
				ProtectionStage:    state.stage,
				Reasons:            reasons,
			})
			if slow {
				s.noteSlow(wall.UTC(), monotonicNS, kind)
			} else if taskErr != nil || rows == nil || bytes == nil {
				s.noteUnavailable(kind)
			} else {
				s.clearPendingValid(kind, monotonicNS)
				s.consecutiveSlow[kind] = 0
				s.noteHealthy(monotonicNS)
			}
			return nil
		}
	}
	return ErrUnknownExec
}

func (s *Scheduler) recordTimeout(
	kind string,
	state inFlightState,
	wall time.Time,
	monotonicNS int64,
) Action {
	durationNS := state.deadlineNS - state.startedMono
	s.recordAttempt(model.BudgetAttempt{
		TaskKind:           kind,
		Executed:           true,
		TimedOut:           true,
		At:                 wall.UTC(),
		MonotonicNS:        state.deadlineNS,
		StartedAt:          timePointer(state.startedWall),
		StartedMonotonicNS: int64Pointer(state.startedMono),
		DurationNS:         int64Pointer(durationNS),
		IntervalNS:         state.intervalNS,
		Tier:               state.tier,
		ProtectionStage:    state.stage,
		Reasons:            []string{model.BudgetReasonTaskTimeout},
	})
	s.interruptRecovery(kind)
	s.noteTimeout(wall.UTC(), monotonicNS)
	minimumRetryNS := state.deadlineNS + s.interval[kind]
	if s.nextDue[kind] < minimumRetryNS {
		s.nextDue[kind] = minimumRetryNS
	}
	return Action{
		Kind:                 ActionTimeout,
		TaskKind:             kind,
		ExecutionID:          state.executionID,
		ScheduledMonotonicNS: state.deadlineNS,
		StartedMonotonicNS:   state.startedMono,
		StartedAt:            state.startedWall,
		IntervalNS:           state.intervalNS,
		TimeoutNS:            durationNS,
	}
}

func (result TaskResult) rowsPointer() *uint64 {
	if !result.RowsPresent && result.Rows == 0 {
		return nil
	}
	rows := result.Rows
	return &rows
}

func (result TaskResult) bytesPointer() *uint64 {
	if !result.BytesPresent && result.Bytes == 0 {
		return nil
	}
	bytes := result.Bytes
	return &bytes
}

func (s *Scheduler) Report() model.BudgetReport {
	report := model.BudgetReport{
		SchemaVersion:     model.BudgetSchemaVersion,
		RuleVersion:       model.BudgetRuleVersion,
		InstanceID:        s.options.InstanceID,
		CaptureGeneration: s.options.CaptureGeneration,
		SamplingTier:      s.reportTier(),
		ProtectionStage:   s.stage,
		DegradeReasons:    degradeReasonsForStage(s.stage),
		EvidenceLimits:    EvidenceLimitsFor(s.reportTier(), s.stage),
		Transitions:       append([]model.BudgetTransition{}, s.transitions...),
		Attempts:          cloneAttempts(s.attempts),
	}
	if s.firstTrigger != nil {
		scene := *s.firstTrigger
		scene.Evidence = append([]string{}, s.firstTrigger.Evidence...)
		report.FirstTriggerScene = &scene
	}
	report.Summary = summarizeAttempts(report.Attempts)
	return report
}

func (s *Scheduler) reportTier() string {
	return tierForStage(s.tier, s.stage)
}

func tierForStage(tier, stage string) string {
	if stage != model.BudgetProtectionNormal {
		return degradedTier
	}
	return tier
}

func (s *Scheduler) noteTimeout(wall time.Time, monotonicNS int64) {
	s.recoveryStartNS = nil
	s.consecutiveSlow = make(map[string]int)
	s.degrade(wall, monotonicNS, model.BudgetReasonTaskTimeout)
}

func (s *Scheduler) noteSlow(wall time.Time, monotonicNS int64, kind string) {
	s.interruptRecovery(kind)
	s.consecutiveSlow[kind]++
	if s.consecutiveSlow[kind] < 2 {
		return
	}
	s.consecutiveSlow = make(map[string]int)
	s.degrade(wall, monotonicNS, model.BudgetReasonSlowPair)
}

func (s *Scheduler) noteUnavailable(kind string) {
	s.interruptRecovery(kind)
	s.consecutiveSlow[kind] = 0
}

func (s *Scheduler) noteHealthy(monotonicNS int64) {
	if s.stage == model.BudgetProtectionNormal ||
		s.recoveryStartNS != nil ||
		s.hasPendingValid() {
		return
	}
	start := monotonicNS
	s.recoveryStartNS = &start
}

func (s *Scheduler) degrade(wall time.Time, monotonicNS int64, reason string) {
	fromStage := s.stage
	toStage := fromStage
	switch fromStage {
	case model.BudgetProtectionNormal:
		toStage = model.BudgetProtectionHistoryOff
	case model.BudgetProtectionHistoryOff:
		toStage = model.BudgetProtectionSummarySlow
	case model.BudgetProtectionSummarySlow:
		return
	}
	s.stage = toStage
	s.refreshIntervalsForStage(monotonicNS)
	s.recordTransition(wall, monotonicNS, fromStage, toStage, reason)
}

func (s *Scheduler) recoverOneStage(wall time.Time, monotonicNS int64) {
	fromStage := s.stage
	toStage := model.BudgetProtectionNormal
	switch fromStage {
	case model.BudgetProtectionSummarySlow:
		toStage = model.BudgetProtectionHistoryOff
	case model.BudgetProtectionHistoryOff:
		toStage = model.BudgetProtectionNormal
	default:
		return
	}
	s.stage = toStage
	s.refreshIntervalsForStage(monotonicNS)
	s.recordTransition(
		wall,
		monotonicNS,
		fromStage,
		toStage,
		model.BudgetReasonBudgetRecovered,
	)
	if toStage == model.BudgetProtectionNormal {
		s.recoveryStartNS = nil
		return
	}
	if s.hasPendingValid() {
		s.recoveryStartNS = nil
		return
	}
	start := monotonicNS
	s.recoveryStartNS = &start
}

func (s *Scheduler) interruptRecovery(kind string) {
	s.recoveryStartNS = nil
	s.pendingValid[kind] = struct{}{}
	if !s.validationTrialEnabled(kind) {
		return
	}
	intervalNS := s.syncInterval(kind)
	if lastRun, ran := s.lastRun[kind]; ran {
		s.nextDue[kind] = lastRun + intervalNS
	}
}

func (s *Scheduler) clearPendingValid(kind string, completedMono int64) {
	if _, pending := s.pendingValid[kind]; !pending {
		return
	}
	delete(s.pendingValid, kind)
	if !isValidationTrialTask(kind) {
		return
	}
	intervalNS := s.syncInterval(kind)
	anchor := completedMono
	if lastRun, ran := s.lastRun[kind]; ran {
		anchor = lastRun
	}
	regularDue := anchor + intervalNS
	if regularDue < completedMono {
		regularDue = completedMono
	}
	if due, exists := s.nextDue[kind]; exists && due > regularDue {
		regularDue = due
	}
	s.nextDue[kind] = regularDue
}

func (s *Scheduler) hasPendingValid() bool {
	return len(s.pendingValid) > 0
}

func (s *Scheduler) refreshIntervalsForStage(monotonicNS int64) {
	for _, kind := range taskOrder {
		if !s.taskRunnable(kind) {
			continue
		}
		oldInterval, hadInterval := s.interval[kind]
		newInterval := s.syncInterval(kind)
		if kind == model.BudgetTaskProcess {
			due, hasDue := s.nextDue[kind]
			if !hasDue || due > monotonicNS+newInterval {
				s.nextDue[kind] = monotonicNS + newInterval
			}
			if s.nextDue[kind] < monotonicNS {
				s.nextDue[kind] = monotonicNS
			}
			continue
		}
		if !hadInterval || oldInterval != newInterval || kind == model.BudgetTaskHistory {
			s.nextDue[kind] = monotonicNS + newInterval
		}
	}
}

func (s *Scheduler) recordTransition(
	wall time.Time,
	monotonicNS int64,
	fromStage string,
	toStage string,
	reason string,
) {
	s.transitions = append(s.transitions, model.BudgetTransition{
		Sequence:            uint64(len(s.transitions) + 1),
		At:                  wall.UTC(),
		MonotonicNS:         monotonicNS,
		FromTier:            tierForStage(s.tier, fromStage),
		ToTier:              tierForStage(s.tier, toStage),
		FromProtectionStage: fromStage,
		ToProtectionStage:   toStage,
		Reason:              reason,
	})
}

func (s *Scheduler) recordAttempt(attempt model.BudgetAttempt) {
	attempt.Sequence = uint64(len(s.attempts) + 1)
	if attempt.Reasons == nil {
		attempt.Reasons = []string{}
	}
	attempt.At = attempt.At.UTC()
	attempt.Agent = s.snapshotAgent(attempt.MonotonicNS)
	s.attempts = append(s.attempts, attempt)
}

func (s *Scheduler) snapshotAgent(monotonicNS int64) model.BudgetAgentOverhead {
	if s.options.AgentMetrics == nil {
		return model.BudgetAgentOverhead{
			Missing: []string{model.BudgetAgentMetricsUnavailable},
		}
	}
	snapshot := cloneAgentOverhead(s.options.AgentMetrics())
	snapshot.Missing = normalizeAgentMissingReasons(snapshot.Missing)
	if snapshot.CPUTicks == nil || snapshot.ClockTicksPerSecond == nil {
		snapshot.CPUCores = nil
	} else if s.lastAgent != nil &&
		s.lastAgent.CPUTicks != nil &&
		s.lastAgent.ClockTicksPerSecond != nil &&
		*snapshot.ClockTicksPerSecond > 0 &&
		*snapshot.CPUTicks >= *s.lastAgent.CPUTicks &&
		monotonicNS > s.lastAgentMonoNS {
		elapsedSeconds := float64(monotonicNS-s.lastAgentMonoNS) / float64(time.Second)
		cpuSeconds := float64(*snapshot.CPUTicks-*s.lastAgent.CPUTicks) /
			float64(*snapshot.ClockTicksPerSecond)
		cores := cpuSeconds / elapsedSeconds
		if !math.IsInf(cores, 0) && !math.IsNaN(cores) {
			snapshot.CPUCores = &cores
		} else {
			snapshot.CPUCores = nil
		}
	} else {
		snapshot.CPUCores = nil
	}
	if monotonicNS >= s.lastAgentMonoNS {
		stored := cloneAgentOverhead(snapshot)
		s.lastAgent = &stored
		s.lastAgentMonoNS = monotonicNS
	}
	return snapshot
}

func normalizeAgentMissingReasons(values []string) []string {
	if len(values) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(values))
	normalized := make([]string, 0, len(values))
	for _, value := range values {
		if !validAgentMissingReason(value) {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
	}
	if len(normalized) == 0 {
		return []string{model.BudgetAgentMetricsUnavailable}
	}
	sort.Strings(normalized)
	return normalized
}

func validAgentMissingReason(value string) bool {
	switch value {
	case model.BudgetAgentCPUUnavailable,
		model.BudgetAgentCPUInvalid,
		model.BudgetAgentClockTicksUnavailable,
		model.BudgetAgentClockTicksInvalid,
		model.BudgetAgentMemoryUnavailable,
		model.BudgetAgentMemoryInvalid,
		model.BudgetAgentRSSUnavailable,
		model.BudgetAgentRSSInvalid,
		model.BudgetAgentMetricsUnavailable:
		return true
	default:
		return false
	}
}

func cloneAgentOverhead(value model.BudgetAgentOverhead) model.BudgetAgentOverhead {
	output := value
	output.Missing = append([]string{}, value.Missing...)
	output.CPUTicks = cloneUint64Pointer(value.CPUTicks)
	output.ClockTicksPerSecond = cloneUint64Pointer(value.ClockTicksPerSecond)
	output.CPUCores = cloneFloat64Pointer(value.CPUCores)
	output.MemoryBytes = cloneUint64Pointer(value.MemoryBytes)
	output.RSSBytes = cloneUint64Pointer(value.RSSBytes)
	return output
}

func cloneUint64Pointer(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneFloat64Pointer(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func summarizeAttempts(attempts []model.BudgetAttempt) model.BudgetSummary {
	summary := model.BudgetSummary{AttemptCount: uint64(len(attempts))}
	for _, attempt := range attempts {
		if attempt.Skipped {
			summary.SkippedCount++
		}
		if attempt.Executed {
			summary.ExecutedCount++
		}
		if attempt.TimedOut {
			summary.TimedOutCount++
		}
		if attempt.DurationNS != nil {
			summary.TotalDurationNS += *attempt.DurationNS
		}
		if attempt.Rows != nil {
			summary.TotalRows += *attempt.Rows
		}
		if attempt.Bytes != nil {
			summary.TotalBytes += *attempt.Bytes
		}
	}
	total := summary.ExecutedCount + summary.SkippedCount
	if total > 0 {
		rate := float64(summary.SkippedCount) / float64(total)
		summary.SkipRate = &rate
	}
	return summary
}

func cloneAttempts(values []model.BudgetAttempt) []model.BudgetAttempt {
	output := make([]model.BudgetAttempt, len(values))
	for index, value := range values {
		output[index] = value
		output[index].Reasons = append([]string{}, value.Reasons...)
		if value.StartedAt != nil {
			output[index].StartedAt = timePointer(*value.StartedAt)
		}
		if value.StartedMonotonicNS != nil {
			output[index].StartedMonotonicNS = int64Pointer(*value.StartedMonotonicNS)
		}
		if value.DurationNS != nil {
			output[index].DurationNS = int64Pointer(*value.DurationNS)
		}
		if value.Rows != nil {
			output[index].Rows = uint64Pointer(*value.Rows)
		}
		if value.Bytes != nil {
			output[index].Bytes = uint64Pointer(*value.Bytes)
		}
		output[index].Agent = cloneAgentOverhead(value.Agent)
	}
	return output
}

func timePointer(value time.Time) *time.Time {
	copyValue := value.UTC()
	return &copyValue
}

func int64Pointer(value int64) *int64 {
	copyValue := value
	return &copyValue
}

func uint64Pointer(value uint64) *uint64 {
	copyValue := value
	return &copyValue
}

const (
	normalTier      = model.BaselineSamplingNormal
	elevatedTier    = model.BaselineSamplingElevated
	sustainedTier   = model.BaselineSamplingSustained
	degradedTier    = model.BaselineSamplingDegraded
	denseCooldownNS = int64(30 * time.Second)
	jitterPermille  = int64(1500)
	jitterScale     = int64(10000)
)

func (s *Scheduler) taskEnabled(kind string) bool {
	switch kind {
	case model.BudgetTaskHistory:
		return s.symptoms.History && s.stage == model.BudgetProtectionNormal
	case model.BudgetTaskLock:
		return s.symptoms.Lock
	case model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest:
		return true
	default:
		return false
	}
}

func (s *Scheduler) taskRunnable(kind string) bool {
	return s.taskEnabled(kind) || s.validationTrialEnabled(kind)
}

func isValidationTrialTask(kind string) bool {
	switch kind {
	case model.BudgetTaskHistory, model.BudgetTaskLock:
		return true
	default:
		return false
	}
}

func (s *Scheduler) validationTrialEnabled(kind string) bool {
	if !isValidationTrialTask(kind) {
		return false
	}
	if s.stage == model.BudgetProtectionNormal {
		return false
	}
	_, pending := s.pendingValid[kind]
	return pending
}

func validEvidence(value string) bool {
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

func (s *Scheduler) effectiveInterval(kind string) int64 {
	if isValidationTrialTask(kind) && s.validationTrialEnabled(kind) {
		return int64(time.Second)
	}
	var base time.Duration
	if s.stage == model.BudgetProtectionSummarySlow {
		switch kind {
		case model.BudgetTaskActivity:
			return s.jittered(int64(time.Second), kind)
		case model.BudgetTaskGlobal:
			return int64(5 * time.Second)
		case model.BudgetTaskDigest:
			return int64(10 * time.Second)
		case model.BudgetTaskLock:
			return int64(5 * time.Second)
		}
	}
	switch kind {
	case model.BudgetTaskProcess:
		base = time.Second
	case model.BudgetTaskActivity:
		switch s.tier {
		case elevatedTier:
			base = 200 * time.Millisecond
		default:
			base = time.Second
		}
	case model.BudgetTaskGlobal:
		if s.tier == elevatedTier || s.tier == sustainedTier {
			base = time.Second
		} else {
			base = 5 * time.Second
		}
	case model.BudgetTaskDigest:
		if s.tier == elevatedTier || s.tier == sustainedTier {
			base = 2 * time.Second
		} else {
			base = 10 * time.Second
		}
	case model.BudgetTaskHistory, model.BudgetTaskLock:
		base = time.Second
	default:
		base = time.Second
	}
	intervalNS := int64(base)
	if kind == model.BudgetTaskActivity {
		return s.jittered(intervalNS, kind)
	}
	return intervalNS
}

func (s *Scheduler) syncInterval(kind string) int64 {
	intervalNS := s.effectiveInterval(kind)
	s.interval[kind] = intervalNS
	return intervalNS
}

func (s *Scheduler) jittered(baseNS int64, kind string) int64 {
	rng := s.random[kind]
	span := jitterPermille*2 + 1
	offset := int64(rng.next()%uint64(span)) - jitterPermille
	delta := baseNS * offset / jitterScale
	if delta < 0 {
		return baseNS + delta
	}
	return baseNS + delta
}

type deterministicRNG struct {
	state uint64
}

func newDeterministicRNG(seed uint64, kind string) *deterministicRNG {
	state := seed ^ 0x9e3779b97f4a7c15
	for i := 0; i < len(kind); i++ {
		state ^= uint64(kind[i]) + 0x9e3779b97f4a7c15 + (state << 6) + (state >> 2)
	}
	return &deterministicRNG{state: state}
}

func (r *deterministicRNG) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	value := r.state
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}
