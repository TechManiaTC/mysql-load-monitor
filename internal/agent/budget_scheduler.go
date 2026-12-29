package agent

import (
	"hash/fnv"
	"time"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

type schedulerBudget struct {
	scheduler *budget.Scheduler
	pending   map[string]budget.Action
}

func newSchedulerBudget(
	instanceID string,
	captureGeneration string,
	start time.Time,
	startMonotonicNS int64,
) (*schedulerBudget, error) {
	if instanceID == "" {
		instanceID = "loadmon-agent"
	}
	if captureGeneration == "" {
		captureGeneration = "budget-capture"
	}
	seed := uint64(0)
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(instanceID))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write([]byte(captureGeneration))
	seed = hash.Sum64()
	scheduler, err := budget.NewScheduler(budget.Options{
		InstanceID:        instanceID,
		CaptureGeneration: captureGeneration,
		Start:             start,
		StartMonotonicNS:  startMonotonicNS,
		Seed:              seed,
		AgentMetrics:      linuxproc.NewSelfMetricsReader().Read,
	})
	if err != nil {
		return nil, err
	}
	if err := scheduler.SetSymptoms(startMonotonicNS, budget.Symptoms{
		History: true,
		Lock:    true,
	}); err != nil {
		return nil, err
	}
	return &schedulerBudget{
		scheduler: scheduler,
		pending:   make(map[string]budget.Action),
	}, nil
}

func (b *schedulerBudget) Plan(
	now time.Time,
	monotonicNS int64,
) (BudgetDecision, error) {
	actions, err := b.scheduler.Advance(now, monotonicNS)
	if err != nil {
		return BudgetDecision{}, err
	}
	decision := BudgetDecision{
		Tasks: []string{},
		State: protocolBudgetState(b.scheduler.Report()),
	}
	clear(b.pending)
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
		decision.Sleep = 250 * time.Millisecond
	}
	if decision.State.NextIntervalNS == 0 && decision.Sleep > 0 {
		decision.State.NextIntervalNS = int64(decision.Sleep)
	}
	return decision, nil
}

func (b *schedulerBudget) Complete(
	outcomes []BudgetOutcome,
	now time.Time,
	monotonicNS int64,
) (protocol.BudgetState, error) {
	for _, outcome := range outcomes {
		action, ok := b.pending[outcome.Task]
		if !ok {
			continue
		}
		result := budget.TaskResult{
			Rows:         outcome.Rows,
			Bytes:        outcome.Bytes,
			RowsPresent:  outcome.RowsPresent,
			BytesPresent: outcome.BytesPresent,
		}
		if err := b.scheduler.CompleteWithError(
			action.ExecutionID,
			now,
			monotonicNS,
			result,
			outcome.Err,
		); err != nil {
			return protocol.BudgetState{}, err
		}
	}
	clear(b.pending)
	return protocolBudgetState(b.scheduler.Report()), nil
}

func protocolBudgetState(report model.BudgetReport) protocol.BudgetState {
	state := protocol.BudgetState{
		Status:          protocol.BudgetStatusNormal,
		SamplingTier:    report.SamplingTier,
		ProtectionStage: report.ProtectionStage,
		StoppedTasks:    []string{},
		Reasons:         append([]string{}, report.DegradeReasons...),
	}
	switch report.SamplingTier {
	case protocol.BudgetTierNormal,
		protocol.BudgetTierElevated,
		protocol.BudgetTierSustained,
		protocol.BudgetTierDegraded:
	default:
		state.SamplingTier = protocol.BudgetTierDegraded
	}
	switch report.ProtectionStage {
	case protocol.BudgetProtectionNormal:
		state.Degraded = report.SamplingTier == protocol.BudgetTierDegraded
	case protocol.BudgetProtectionHistoryOff,
		protocol.BudgetProtectionSummarySlow:
		state.Status = protocol.BudgetStatusDownshifted
		state.Degraded = true
		state.Stopped = true
		state.StoppedTasks = []string{model.BudgetTaskHistory}
		if len(report.Transitions) > 0 {
			last := report.Transitions[len(report.Transitions)-1]
			if last.Reason != protocol.BudgetReasonExhausted {
				state.Reasons = appendUniqueString(state.Reasons, last.Reason)
			}
		}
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
