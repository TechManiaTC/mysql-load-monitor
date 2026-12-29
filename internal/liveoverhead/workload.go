package liveoverhead

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mysql-load-monitor/internal/measure"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/workload"
)

type workloadCycleRunner struct {
	loadDSN     string
	database    string
	rows        int
	concurrency int
	truthDir    string
	now         func() time.Time
}

func newWorkloadCycleRunner(
	options Options,
) (*workloadCycleRunner, error) {
	database := strings.TrimSpace(options.Database)
	target := workload.Target{Database: database, Confirmed: true}
	if !record.ValidIdentifier(database) ||
		options.Rows < 1 ||
		options.Concurrency < 1 ||
		options.TargetPID < 1 ||
		strings.TrimSpace(options.TruthDir) == "" {
		return nil, measure.ErrInvalidConfig
	}
	if err := target.Validate(); err != nil {
		return nil, measure.ErrInvalidConfig
	}
	if err := workload.ValidateMySQLDSN(options.LoadDSN, database); err != nil {
		return nil, measure.ErrInvalidConfig
	}
	if err := os.MkdirAll(options.TruthDir, 0o755); err != nil {
		return nil, measure.ErrInvalidConfig
	}
	return &workloadCycleRunner{
		loadDSN:     options.LoadDSN,
		database:    database,
		rows:        options.Rows,
		concurrency: options.Concurrency,
		truthDir:    options.TruthDir,
		now:         time.Now,
	}, nil
}

func (r *workloadCycleRunner) Run(
	ctx context.Context,
	spec measure.RoundSpec,
	active func() (func() error, error),
) ([]measure.RequestObservation, error) {
	if spec.Workload != string(workload.ScenarioIndexed) ||
		spec.DataState != fmt.Sprintf("indexed-%d-v1", r.rows) ||
		spec.CacheState != "warm" {
		return nil, measure.ErrInvalidConfig
	}
	rate := int(math.Round(spec.ArrivalRate))
	if rate < 1 ||
		math.Abs(float64(rate)-spec.ArrivalRate) > 1e-9 ||
		spec.DurationNS <= 0 {
		return nil, measure.ErrInvalidConfig
	}
	cfg := workload.Config{
		Scenario:    workload.ScenarioIndexed,
		Seed:        int64(spec.Seed),
		Rate:        rate,
		Concurrency: r.concurrency,
		Duration:    time.Duration(spec.DurationNS),
		Rows:        r.rows,
		Table:       "loadgen_data",
	}
	if err := cfg.Validate(); err != nil {
		return nil, measure.ErrInvalidConfig
	}
	target := workload.Target{Database: r.database, Confirmed: true}
	backend, err := workload.NewMySQLBackend(r.loadDSN, target, cfg)
	if err != nil {
		return nil, measure.ErrInvalidConfig
	}
	plan := workload.BuildPlan(cfg)
	if len(plan.Operations) == 0 {
		return nil, measure.ErrInvalidConfig
	}
	window := &activeWindowBackend{
		delegate:     backend,
		expectedOpen: cfg.Concurrency,
		expectedOps:  len(plan.Operations),
		now:          r.now,
		allOpened:    make(chan struct{}),
		permit:       make(chan struct{}),
		allDone:      make(chan struct{}),
		warmCache:    r.warmCache,
	}
	truthPath := filepath.Join(
		r.truthDir,
		fmt.Sprintf("cycle-%03d-%s.truth.json", spec.Sequence, spec.Mode),
	)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	type result struct {
		truth workload.Truth
		err   error
	}
	done := make(chan result, 1)
	go func() {
		truth, runErr := workload.Run(
			runCtx,
			cfg,
			target,
			window,
			truthPath,
		)
		done <- result{truth: truth, err: runErr}
	}()

	select {
	case <-window.allOpened:
	case outcome := <-done:
		cancelRun()
		if outcome.err != nil {
			return nil, outcome.err
		}
		return nil, measure.ErrInvalidSample
	}

	stop, err := active()
	if err != nil {
		cancelRun()
		outcome := <-done
		return nil, errors.Join(err, outcome.err)
	}
	close(window.permit)

	var outcome result
	var stopErr error
	select {
	case <-window.allDone:
		stopErr = stop()
		outcome = <-done
	case outcome = <-done:
		stopErr = stop()
	}
	cancelRun()
	if outcome.err != nil {
		return nil, outcome.err
	}
	if stopErr != nil {
		return nil, stopErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return window.recordedRequests(), nil
}

func (r *workloadCycleRunner) warmCache(ctx context.Context) error {
	db, err := mysqlro.Open(r.loadDSN)
	if err != nil {
		return err
	}
	defer db.Close()
	rows, err := db.QueryContext(
		ctx,
		"SELECT id, value FROM `"+r.database+"`.`loadgen_data`",
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, value int64
		if err := rows.Scan(&id, &value); err != nil {
			return err
		}
	}
	return rows.Err()
}

type activeWindowBackend struct {
	delegate     workload.Backend
	expectedOpen int
	expectedOps  int
	now          func() time.Time
	warmCache    func(context.Context) error

	opens     atomic.Int64
	openOnce  sync.Once
	allOpened chan struct{}

	permit chan struct{}

	remaining atomic.Int64
	doneOnce  sync.Once
	allDone   chan struct{}

	mu       sync.Mutex
	requests []measure.RequestObservation
}

var errTemplateDigestResolverUnavailable = errors.New(
	"workload backend does not provide a template digest resolver",
)

var _ workload.TemplateDigestResolver = (*activeWindowBackend)(nil)

func (b *activeWindowBackend) Prepare(
	ctx context.Context,
	spec workload.DataSpec,
) error {
	if err := b.delegate.Prepare(ctx, spec); err != nil {
		return err
	}
	b.remaining.Store(int64(b.expectedOps))
	if b.warmCache != nil {
		return b.warmCache(ctx)
	}
	return nil
}

func (b *activeWindowBackend) Open(
	ctx context.Context,
) (workload.Connection, error) {
	connection, err := b.delegate.Open(ctx)
	if err != nil {
		return nil, err
	}
	if b.opens.Add(1) == int64(b.expectedOpen) {
		b.openOnce.Do(func() {
			close(b.allOpened)
		})
	}
	return &activeWindowConnection{
		delegate: connection,
		parent:   b,
	}, nil
}

func (b *activeWindowBackend) Cleanup(ctx context.Context) error {
	return b.delegate.Cleanup(ctx)
}

func (b *activeWindowBackend) Close() error {
	return b.delegate.Close()
}

func (b *activeWindowBackend) ResolveTemplateDigests(
	ctx context.Context,
	templateIDs []workload.TemplateID,
) (map[workload.TemplateID]string, error) {
	resolver, ok := b.delegate.(workload.TemplateDigestResolver)
	if !ok {
		return nil, errTemplateDigestResolverUnavailable
	}
	return resolver.ResolveTemplateDigests(ctx, templateIDs)
}

func (b *activeWindowBackend) addRequest(observation measure.RequestObservation) {
	b.mu.Lock()
	b.requests = append(b.requests, observation)
	b.mu.Unlock()
}

func (b *activeWindowBackend) completeOne() {
	if b.remaining.Add(-1) == 0 {
		b.doneOnce.Do(func() {
			close(b.allDone)
		})
	}
}

func (b *activeWindowBackend) recordedRequests() []measure.RequestObservation {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]measure.RequestObservation(nil), b.requests...)
}

type activeWindowConnection struct {
	delegate workload.Connection
	parent   *activeWindowBackend
}

func (c *activeWindowConnection) ID(ctx context.Context) (int64, error) {
	return c.delegate.ID(ctx)
}

func (c *activeWindowConnection) Run(
	ctx context.Context,
	operation workload.Operation,
) error {
	select {
	case <-c.parent.permit:
	default:
		select {
		case <-c.parent.permit:
		case <-ctx.Done():
			c.parent.completeOne()
			return ctx.Err()
		}
	}
	started := c.parent.now()
	err := c.delegate.Run(ctx, operation)
	elapsed := c.parent.now().Sub(started).Nanoseconds()
	if elapsed < 0 {
		elapsed = 0
	}
	c.parent.addRequest(measure.RequestObservation{
		LatencyNS: elapsed,
		Error:     err != nil,
	})
	c.parent.completeOne()
	return err
}

func (c *activeWindowConnection) Close() error {
	return c.delegate.Close()
}
