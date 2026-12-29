package budget

import (
	"errors"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidReplay = errors.New("invalid budget replay event sequence")

func Replay(value model.BudgetReplayRecord) (model.BudgetReplayReport, error) {
	if err := record.ValidateBudgetReplay(value); err != nil {
		return model.BudgetReplayReport{}, err
	}
	config := value.Config
	if config.DenseDurationNS == 0 {
		config.DenseDurationNS = int64(30 * time.Second)
	}
	if config.RecoveryDurationNS == 0 {
		config.RecoveryDurationNS = int64(60 * time.Second)
	}

	scheduler, err := NewScheduler(Options{
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		Start:             value.Events[0].At,
		StartMonotonicNS:  value.Events[0].MonotonicNS,
		Seed:              config.Seed,
		DenseDuration:     time.Duration(config.DenseDurationNS),
		RecoveryDuration:  time.Duration(config.RecoveryDurationNS),
	})
	if err != nil {
		return model.BudgetReplayReport{}, err
	}

	actions := make([]model.BudgetReplayAction, 0)
	inFlight := make(map[string]uint64)
	for _, event := range value.Events {
		switch event.Kind {
		case model.BudgetReplayEventTrigger:
			if event.Trigger == nil {
				return model.BudgetReplayReport{}, ErrInvalidReplay
			}
			if err := scheduler.Trigger(event.At, event.MonotonicNS, Trigger{
				Active:   event.Trigger.Active,
				Evidence: append([]string{}, event.Trigger.Evidence...),
			}); err != nil {
				return model.BudgetReplayReport{}, err
			}
		case model.BudgetReplayEventSymptoms:
			if event.Symptoms == nil {
				return model.BudgetReplayReport{}, ErrInvalidReplay
			}
			if err := scheduler.SetSymptoms(event.MonotonicNS, Symptoms{
				History: event.Symptoms.History,
				Lock:    event.Symptoms.Lock,
			}); err != nil {
				return model.BudgetReplayReport{}, err
			}
		case model.BudgetReplayEventAdvance:
			advanced, err := scheduler.Advance(event.At, event.MonotonicNS)
			if err != nil {
				return model.BudgetReplayReport{}, err
			}
			for _, action := range advanced {
				actions = append(actions, model.BudgetReplayAction{
					Kind:                 action.Kind,
					TaskKind:             action.TaskKind,
					ExecutionID:          action.ExecutionID,
					ScheduledMonotonicNS: action.ScheduledMonotonicNS,
					StartedMonotonicNS:   action.StartedMonotonicNS,
					IntervalNS:           action.IntervalNS,
					TimeoutNS:            action.TimeoutNS,
				})
				if action.Kind == ActionRun {
					inFlight[action.TaskKind] = action.ExecutionID
				}
			}
		case model.BudgetReplayEventComplete:
			executionID, ok := inFlight[event.TaskKind]
			if !ok {
				return model.BudgetReplayReport{}, ErrInvalidReplay
			}
			result := TaskResult{
				Rows:         event.Rows,
				Bytes:        event.Bytes,
				RowsPresent:  event.RowsPresent || event.Rows != 0,
				BytesPresent: event.BytesPresent || event.Bytes != 0,
			}
			var completeErr error
			if event.TaskError {
				completeErr = errors.New(model.BudgetReasonTaskError)
			}
			if err := scheduler.CompleteWithError(
				executionID,
				event.At,
				event.MonotonicNS,
				result,
				completeErr,
			); err != nil {
				return model.BudgetReplayReport{}, err
			}
			delete(inFlight, event.TaskKind)
		default:
			return model.BudgetReplayReport{}, ErrInvalidReplay
		}
	}

	return model.BudgetReplayReport{
		SchemaVersion:     model.BudgetSchemaVersion,
		RuleVersion:       model.BudgetRuleVersion,
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		Config:            config,
		Actions:           actions,
		Result:            scheduler.Report(),
	}, nil
}
