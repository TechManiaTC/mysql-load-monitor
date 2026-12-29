package agent

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"mysql-load-monitor/internal/capability"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/protocol"
)

type RuntimeCollector struct {
	dsn   string
	pid   int
	clock Clock
	db    *sql.DB

	cpuReader      capture.CPUReader
	digestReader   capture.DigestReader
	sourceReader   capture.SourceReader
	activityReader capture.ActivityReader
	signalReader   capture.SignalReader
	threadReader   capture.ThreadReader
	visibility     mysqlro.ThreadVisibilityChecker
}

func NewRuntimeCollector(
	dsn string,
	pid int,
	clock Clock,
) (*RuntimeCollector, error) {
	if _, err := mysqlro.TargetDatabaseFromDSN(dsn); err != nil {
		return nil, &Error{Code: "invalid_dsn"}
	}
	if pid <= 0 || clock == nil {
		return nil, ErrInvalidRunnerOptions
	}
	collector := &RuntimeCollector{
		dsn:          dsn,
		pid:          pid,
		clock:        clock,
		cpuReader:    linuxproc.NewCPUReader(),
		threadReader: linuxproc.NewThreadReader(),
		visibility:   linuxproc.NewThreadVisibilityChecker(),
	}
	return collector, nil
}

func openRuntimeDB(dsn string) (*sql.DB, error) {
	db, err := mysqlro.Open(dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	return db, nil
}

func (c *RuntimeCollector) connect() error {
	if c.db != nil {
		return nil
	}
	db, err := openRuntimeDB(c.dsn)
	if err != nil {
		return err
	}
	c.db = db
	c.digestReader = mysqlro.NewDigestReader(db)
	c.sourceReader = mysqlro.NewSourceReader(db)
	c.activityReader = mysqlro.NewActivityReader(db)
	c.signalReader = mysqlro.NewSignalReader(db)
	return nil
}

func (c *RuntimeCollector) Probe(
	ctx context.Context,
	targetDatabase string,
) (model.CapabilityReport, error) {
	if err := c.connect(); err != nil {
		return model.CapabilityReport{}, err
	}
	report, err := capability.Check(
		ctx,
		runtimeCapabilityCollector{
			db:         c.db,
			visibility: c.visibility,
		},
		model.CapabilityMetadata{
			InstanceID:     "agent-local",
			TargetDatabase: targetDatabase,
			CapturedAt:     nowFromClock(c.clock),
		},
	)
	if err != nil {
		return model.CapabilityReport{}, err
	}
	return report, nil
}

type runtimeCapabilityCollector struct {
	db         *sql.DB
	visibility mysqlro.ThreadVisibilityChecker
}

func (c runtimeCapabilityCollector) Collect(
	ctx context.Context,
	targetDatabase string,
) (model.ProbeSnapshot, error) {
	return mysqlro.Probe(ctx, c.db, targetDatabase, c.visibility)
}

func (c *RuntimeCollector) Collect(
	ctx context.Context,
	request CollectionRequest,
) (Collection, error) {
	if err := c.connect(); err != nil {
		return Collection{}, err
	}
	tasks := make(map[string]struct{}, len(request.Tasks))
	for _, task := range request.Tasks {
		tasks[task] = struct{}{}
	}
	if len(tasks) == 0 {
		return Collection{}, nil
	}
	targetDatabase := request.TargetDatabase

	clock := runtimeCaptureClock{base: c.clock}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type streamResult struct {
		collection Collection
		err        error
	}
	results := make([]streamResult, 5)
	var workers sync.WaitGroup
	run := func(index int, collect func(int) error) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := collect(index); err != nil {
				results[index].err = err
			}
		}()
	}
	if _, enabled := tasks[model.BudgetTaskProcess]; enabled {
		run(0, func(index int) error {
			record, err := capture.CaptureCPU(
				runCtx,
				c.cpuReader,
				clock,
				capture.CPUOptions{
					InstanceID:        "agent-local",
					PID:               c.pid,
					CaptureGeneration: "resident-capture",
					SampleInterval:    time.Second,
					Samples:           1,
				},
			)
			if err != nil {
				return err
			}
			sample := record.Samples[0]
			results[index].collection.CPU = &sample
			return nil
		})
	}
	if _, enabled := tasks[model.BudgetTaskDigest]; enabled {
		run(1, func(index int) error {
			record, err := capture.CaptureDigest(
				runCtx,
				c.digestReader,
				clock,
				capture.DigestOptions{
					InstanceID:        "agent-local",
					TargetDatabase:    targetDatabase,
					CaptureGeneration: "resident-capture",
					SampleInterval:    time.Second,
					Samples:           1,
				},
			)
			if err != nil {
				return err
			}
			sample := record.Samples[0]
			results[index].collection.Digest = &sample
			return nil
		})
	}
	if _, enabled := tasks[model.BudgetTaskHistory]; enabled {
		run(2, func(index int) error {
			record, err := capture.CaptureSource(
				runCtx,
				c.sourceReader,
				clock,
				capture.SourceOptions{
					InstanceID:        "agent-local",
					TargetDatabase:    targetDatabase,
					CaptureGeneration: "resident-capture",
					SampleInterval:    time.Second,
					Samples:           1,
				},
			)
			if err != nil {
				return err
			}
			sample := record.Samples[0]
			results[index].collection.Source = &sample
			return nil
		})
	}
	if _, global := tasks[model.BudgetTaskGlobal]; global {
		run(3, func(index int) error {
			return c.collectSignal(runCtx, clock, &results[index].collection)
		})
	} else if _, lock := tasks[model.BudgetTaskLock]; lock {
		run(3, func(index int) error {
			return c.collectSignal(runCtx, clock, &results[index].collection)
		})
	}
	if _, enabled := tasks[model.BudgetTaskActivity]; enabled {
		run(4, func(index int) error {
			record, err := capture.CaptureAttribution(
				runCtx,
				c.threadReader,
				c.activityReader,
				clock,
				capture.AttributionOptions{
					InstanceID:        "agent-local",
					PID:               c.pid,
					CaptureGeneration: "resident-capture",
					SampleInterval:    time.Second,
					Samples:           1,
				},
			)
			if err != nil {
				return err
			}
			round := record.Rounds[0]
			results[index].collection.Attribution = &round
			return nil
		})
	}
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return Collection{}, err
	}

	var collection Collection
	for _, result := range results {
		if result.err == nil {
			mergeCollection(&collection, result.collection)
			continue
		}
		var mysqlError *mysqlro.Error
		if errors.As(result.err, &mysqlError) {
			switch mysqlError.Code {
			case mysqlro.ErrorConnectionFailed,
				mysqlro.ErrorAuthenticationFailed,
				mysqlro.ErrorPermissionDenied,
				mysqlro.ErrorTimeout,
				mysqlro.ErrorProbeFailed:
				return Collection{}, result.err
			}
		}
		collection.Truncated = true
	}
	return trimCollection(collection), nil
}

func (c *RuntimeCollector) warm(
	ctx context.Context,
	targetDatabase string,
) error {
	_, err := c.Collect(ctx, CollectionRequest{
		TargetDatabase: targetDatabase,
		Tasks:          normalizeCollectionTasks(nil),
	})
	return err
}

func (c *RuntimeCollector) collectSignal(
	ctx context.Context,
	clock capture.Clock,
	collection *Collection,
) error {
	record, err := capture.CaptureSignal(
		ctx,
		c.signalReader,
		clock,
		capture.SignalOptions{
			InstanceID:        "agent-local",
			CaptureGeneration: "resident-capture",
			SampleInterval:    time.Second,
			Samples:           1,
		},
	)
	if err != nil {
		return err
	}
	sample := record.Samples[0]
	collection.Signal = &sample
	return nil
}

func (c *RuntimeCollector) Reconnect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.db != nil {
		_ = c.db.Close()
		c.db = nil
		c.digestReader = nil
		c.sourceReader = nil
		c.activityReader = nil
		c.signalReader = nil
	}
	return c.connect()
}

func (c *RuntimeCollector) Close() error {
	if c.db == nil {
		return nil
	}
	db := c.db
	c.db = nil
	return db.Close()
}

type runtimeCaptureClock struct {
	base Clock
}

func (c runtimeCaptureClock) Now() (time.Time, int64) {
	return c.base.Now()
}

func (c runtimeCaptureClock) Wait(ctx context.Context, interval time.Duration) error {
	if waiter, ok := c.base.(capture.Clock); ok {
		return waiter.Wait(ctx, interval)
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nowFromClock(clock Clock) time.Time {
	now, _ := clock.Now()
	return now.UTC()
}

func mergeCollection(target *Collection, source Collection) {
	if source.CPU != nil {
		target.CPU = source.CPU
	}
	if source.Digest != nil {
		target.Digest = source.Digest
	}
	if source.Source != nil {
		target.Source = source.Source
	}
	if source.Signal != nil {
		target.Signal = source.Signal
	}
	if source.Attribution != nil {
		target.Attribution = source.Attribution
	}
	target.Truncated = target.Truncated || source.Truncated
}

func trimCollection(collection Collection) Collection {
	if collection.Digest != nil &&
		len(collection.Digest.Entries) > protocol.MaxDigestObservationEntries {
		collection.Digest.Entries = collection.Digest.Entries[:protocol.MaxDigestObservationEntries]
		collection.Truncated = true
	}
	if collection.Source != nil &&
		len(collection.Source.Observations) > protocol.MaxSourceObservations {
		collection.Source.Observations = collection.Source.Observations[:protocol.MaxSourceObservations]
		collection.Truncated = true
	}
	if collection.Signal != nil {
		signal := collection.Signal
		if len(signal.Transactions) > protocol.MaxSignalTransactions {
			signal.Transactions = signal.Transactions[:protocol.MaxSignalTransactions]
			collection.Truncated = true
		}
		if len(signal.RowLockWaits) > protocol.MaxSignalLockWaits {
			signal.RowLockWaits = signal.RowLockWaits[:protocol.MaxSignalLockWaits]
			collection.Truncated = true
		}
		if len(signal.MetadataLocks) > protocol.MaxSignalMetadataLocks {
			signal.MetadataLocks = signal.MetadataLocks[:protocol.MaxSignalMetadataLocks]
			collection.Truncated = true
		}
		for index := range signal.MetadataLocks {
			object := &signal.MetadataLocks[index]
			if len(object.Pending) > protocol.MaxSignalMetadataCounts {
				object.Pending = object.Pending[:protocol.MaxSignalMetadataCounts]
				collection.Truncated = true
			}
			if len(object.Granted) > protocol.MaxSignalMetadataCounts {
				object.Granted = object.Granted[:protocol.MaxSignalMetadataCounts]
				collection.Truncated = true
			}
		}
	}
	if collection.Attribution != nil {
		round := collection.Attribution
		if len(round.Pre.Threads) > protocol.MaxAttributionThreads {
			round.Pre.Threads = round.Pre.Threads[:protocol.MaxAttributionThreads]
			collection.Truncated = true
		}
		if len(round.Post.Threads) > protocol.MaxAttributionThreads {
			round.Post.Threads = round.Post.Threads[:protocol.MaxAttributionThreads]
			collection.Truncated = true
		}
		if len(round.Activity.Threads) > protocol.MaxAttributionThreads {
			round.Activity.Threads = round.Activity.Threads[:protocol.MaxAttributionThreads]
			collection.Truncated = true
		}
		for index := range round.Activity.Threads {
			thread := &round.Activity.Threads[index]
			if len(thread.Statements) > protocol.MaxAttributionStatements {
				thread.Statements = thread.Statements[:protocol.MaxAttributionStatements]
				collection.Truncated = true
			}
			if len(thread.History) > protocol.MaxAttributionStatements {
				thread.History = thread.History[:protocol.MaxAttributionStatements]
				collection.Truncated = true
			}
		}
	}
	return collection
}
