package budget

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/model"
)

type Task func(ctx context.Context) (TaskResult, error)

type TaskSpec struct {
	Run Task
}

type AppliedCompletion struct {
	TaskKind    string
	CompletedAt time.Time
	MonotonicNS int64
	Result      TaskResult
	TaskError   bool
	Late        bool
}

type Runner struct {
	mu                  sync.Mutex
	scheduler           *Scheduler
	tasks               map[string]TaskSpec
	pending             map[uint64]context.CancelFunc
	clock               Clock
	completions         chan runnerCompletion
	completionReady     chan struct{}
	recordCompletions   bool
	appliedCompletions  []AppliedCompletion
	bufferedCompletions []runnerCompletion
}

type runnerCompletion struct {
	executionID          uint64
	taskKind             string
	completedAt          time.Time
	completedMonotonicNS int64
	result               TaskResult
	err                  error
}

func NewRunner(options Options, tasks map[string]TaskSpec) (*Runner, error) {
	scheduler, err := NewScheduler(options)
	if err != nil {
		return nil, err
	}
	clock := options.Clock
	if clock == nil {
		clock = capture.NewSystemClock()
	}
	normalized := make(map[string]TaskSpec, len(taskOrder))
	for _, kind := range taskOrder {
		spec := tasks[kind]
		if spec.Run == nil {
			return nil, ErrInvalidOptions
		}
		normalized[kind] = spec
	}
	return &Runner{
		scheduler:         scheduler,
		tasks:             normalized,
		pending:           make(map[uint64]context.CancelFunc),
		clock:             clock,
		completions:       make(chan runnerCompletion, 64),
		completionReady:   make(chan struct{}, 1),
		recordCompletions: options.RecordCompletions,
	}, nil
}

func (r *Runner) Trigger(
	wall time.Time,
	monotonicNS int64,
	trigger Trigger,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scheduler.Trigger(wall, monotonicNS, trigger)
}

func (r *Runner) SetSymptoms(monotonicNS int64, symptoms Symptoms) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scheduler.SetSymptoms(monotonicNS, symptoms)
}

func (r *Runner) Step(
	ctx context.Context,
	wall time.Time,
	monotonicNS int64,
) ([]Action, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if wall.IsZero() || monotonicNS < r.scheduler.lastMonotonicNS {
		return nil, ErrInvalidTime
	}
	validCompletions, lateCompletions, readyCount, err :=
		r.prepareReadyCompletions(monotonicNS)
	if err != nil {
		return nil, err
	}
	if err := r.applyCompletions(validCompletions, false); err != nil {
		return nil, err
	}
	actions, err := r.scheduler.Advance(wall, monotonicNS)
	if err != nil {
		return nil, err
	}
	if err := r.applyCompletions(lateCompletions, true); err != nil {
		return nil, err
	}
	r.discardReadyCompletions(readyCount)
	for _, action := range actions {
		switch action.Kind {
		case ActionRun:
			taskCtx, cancel := context.WithCancel(ctx)
			r.pending[action.ExecutionID] = cancel
			spec := r.tasks[action.TaskKind]
			executionID := action.ExecutionID
			taskKind := action.TaskKind
			go func() {
				result, runErr := spec.Run(taskCtx)
				completedAt, completedMonotonicNS := r.clock.Now()
				r.completions <- runnerCompletion{
					executionID:          executionID,
					taskKind:             taskKind,
					completedAt:          completedAt.UTC(),
					completedMonotonicNS: completedMonotonicNS,
					result:               result,
					err:                  runErr,
				}
				select {
				case r.completionReady <- struct{}{}:
				default:
				}
			}()
		case ActionTimeout:
			if cancel, ok := r.pending[action.ExecutionID]; ok {
				cancel()
			}
		}
	}
	return actions, nil
}

func (r *Runner) prepareReadyCompletions(
	monotonicNS int64,
) ([]runnerCompletion, []runnerCompletion, int, error) {
	r.pollCompletions()
	sort.SliceStable(r.bufferedCompletions, func(i, j int) bool {
		return r.bufferedCompletions[i].completedMonotonicNS <
			r.bufferedCompletions[j].completedMonotonicNS
	})
	readyCount := 0
	for readyCount < len(r.bufferedCompletions) &&
		r.bufferedCompletions[readyCount].completedMonotonicNS <= monotonicNS {
		readyCount++
	}
	ready := r.bufferedCompletions[:readyCount]
	for _, completion := range ready {
		if err := r.scheduler.validateCompletionTime(
			completion.executionID,
			completion.completedAt,
			completion.completedMonotonicNS,
		); err != nil {
			return nil, nil, 0, err
		}
	}
	valid := make([]runnerCompletion, 0, len(ready))
	late := make([]runnerCompletion, 0, len(ready))
	for _, completion := range ready {
		if r.scheduler.completionBeforeDeadline(
			completion.executionID,
			completion.completedMonotonicNS,
		) {
			valid = append(valid, completion)
		} else {
			late = append(late, completion)
		}
	}
	return valid, late, readyCount, nil
}

func (r *Runner) discardReadyCompletions(count int) {
	r.bufferedCompletions = append(
		[]runnerCompletion(nil),
		r.bufferedCompletions[count:]...,
	)
}

func (r *Runner) applyCompletions(
	completions []runnerCompletion,
	late bool,
) error {
	for _, completion := range completions {
		result := completion.result
		completeErr := r.scheduler.CompleteWithError(
			completion.executionID,
			completion.completedAt,
			completion.completedMonotonicNS,
			result,
			completion.err,
		)
		if completeErr != nil && !errors.Is(completeErr, ErrUnknownExec) {
			return completeErr
		}
		if completeErr == nil && r.recordCompletions {
			r.appliedCompletions = append(
				r.appliedCompletions,
				AppliedCompletion{
					TaskKind:    completion.taskKind,
					CompletedAt: completion.completedAt,
					MonotonicNS: completion.completedMonotonicNS,
					Result:      result,
					TaskError:   completion.err != nil,
					Late:        late,
				},
			)
		}
		cancel := r.pending[completion.executionID]
		delete(r.pending, completion.executionID)
		if cancel != nil {
			cancel()
		}
	}
	return nil
}

func (r *Runner) pollCompletions() {
	for {
		select {
		case completion := <-r.completions:
			r.bufferedCompletions = append(r.bufferedCompletions, completion)
		default:
			return
		}
	}
}

func (r *Runner) NextWakeup() (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pollCompletions()
	current := r.scheduler.lastMonotonicNS
	next, ok := r.scheduler.NextWakeup()
	for _, completion := range r.bufferedCompletions {
		completedAt := completion.completedMonotonicNS
		if completedAt < current {
			completedAt = current
		}
		if !ok || completedAt < next {
			next = completedAt
			ok = true
		}
	}
	if ok && next < current {
		next = current
	}
	return next, ok
}

func (r *Runner) Ready() <-chan struct{} {
	return r.completionReady
}

func (r *Runner) DrainAppliedCompletions() []AppliedCompletion {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.appliedCompletions) == 0 {
		return nil
	}
	completions := append(
		[]AppliedCompletion(nil),
		r.appliedCompletions...,
	)
	r.appliedCompletions = nil
	return completions
}

func (r *Runner) Report() model.BudgetReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.scheduler.Report()
}
