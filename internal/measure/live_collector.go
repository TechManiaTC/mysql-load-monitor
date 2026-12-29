package measure

import (
	"context"
	"errors"
	"sync"
	"time"

	"mysql-load-monitor/internal/capture"
)

type ProcessSnapshot struct {
	ClockTicksPerSecond   *uint64
	MysqldCPUTicks        *uint64
	AgentCPUTicks         *uint64
	ApplicationCPUTicks   *uint64
	MysqldRSSBytes        *uint64
	AgentRSSBytes         *uint64
	ApplicationRSSBytes   *uint64
	ReadBytes             *uint64
	WriteBytes            *uint64
	MysqldReadBytes       *uint64
	MysqldWriteBytes      *uint64
	AgentReadBytes        *uint64
	AgentWriteBytes       *uint64
	ApplicationReadBytes  *uint64
	ApplicationWriteBytes *uint64
	Missing               []string
}

type ProcessSnapshotReader interface {
	Read(ctx context.Context, targetPID int) ProcessSnapshot
}

type LiveCycleRunner interface {
	Run(
		ctx context.Context,
		spec RoundSpec,
		active func() (func() error, error),
	) ([]RequestObservation, error)
}

type LiveDatabaseService interface {
	Begin(ctx context.Context) error
	StartCapture(ctx context.Context, mode Mode) (func() error, error)
	End(ctx context.Context) (QueryAuditRecord, error)
	Close() error
}

type LiveOverheadCollectorOptions struct {
	TargetPID      int
	SampleInterval time.Duration
	Clock          CycleClock
}

type LiveOverheadCollectorDependencies struct {
	Runner   LiveCycleRunner
	Metrics  ProcessSnapshotReader
	Database LiveDatabaseService
}

type LiveOverheadCollector struct {
	options LiveOverheadCollectorOptions
	deps    LiveOverheadCollectorDependencies
	mu      sync.Mutex
	audits  []QueryAuditRecord
}

func NewLiveOverheadCollector(
	options LiveOverheadCollectorOptions,
	dependencies LiveOverheadCollectorDependencies,
) (*LiveOverheadCollector, error) {
	if options.TargetPID <= 0 ||
		dependencies.Runner == nil ||
		dependencies.Metrics == nil ||
		dependencies.Database == nil {
		return nil, ErrInvalidConfig
	}
	if options.SampleInterval <= 0 {
		options.SampleInterval = 100 * time.Millisecond
	}
	if options.Clock == nil {
		options.Clock = NewSystemCycleClock()
	}
	return &LiveOverheadCollector{
		options: options,
		deps:    dependencies,
		audits:  []QueryAuditRecord{},
	}, nil
}

func (c *LiveOverheadCollector) Collect(
	ctx context.Context,
	spec RoundSpec,
) (CycleObservation, error) {
	var (
		beginErr         = c.deps.Database.Begin(ctx)
		startSnapshot    ProcessSnapshot
		endSnapshot      ProcessSnapshot
		mysqldRSSSamples = []uint64{}
		agentRSSSamples  = []uint64{}
		stopActive       func() error
		activeStarted    bool
		activeStartMono  int64
		activeEndMono    int64
	)
	active := func() (func() error, error) {
		if activeStarted {
			return nil, ErrInvalidSample
		}
		activeStarted = true
		startSnapshot = c.deps.Metrics.Read(ctx, c.options.TargetPID)
		_, activeStartMono = c.options.Clock.Now()
		captureCtx, cancelCapture := context.WithCancel(ctx)
		stopCapture, err := c.deps.Database.StartCapture(captureCtx, spec.Mode)
		if err != nil {
			cancelCapture()
			return nil, err
		}
		samplerDone := make(chan struct{})
		go func() {
			defer close(samplerDone)
			ticker := time.NewTicker(c.options.SampleInterval)
			defer ticker.Stop()
			for {
				select {
				case <-captureCtx.Done():
					return
				case <-ticker.C:
					snapshot := c.deps.Metrics.Read(captureCtx, c.options.TargetPID)
					if snapshot.MysqldRSSBytes != nil {
						mysqldRSSSamples = append(
							mysqldRSSSamples,
							*snapshot.MysqldRSSBytes,
						)
					}
					if snapshot.AgentRSSBytes != nil {
						agentRSSSamples = append(
							agentRSSSamples,
							*snapshot.AgentRSSBytes,
						)
					}
				}
			}
		}()

		var stopOnce sync.Once
		var stopErr error
		stopActive = func() error {
			stopOnce.Do(func() {
				cancelCapture()
				<-samplerDone
				if stopCapture != nil {
					stopErr = errors.Join(stopErr, stopCapture())
				}
				endSnapshot = c.deps.Metrics.Read(ctx, c.options.TargetPID)
				_, activeEndMono = c.options.Clock.Now()
			})
			return stopErr
		}
		return stopActive, nil
	}

	requests, runErr := c.deps.Runner.Run(ctx, spec, active)
	if stopActive != nil {
		runErr = errors.Join(runErr, stopActive())
	}
	if runErr != nil {
		return CycleObservation{}, runErr
	}
	if !activeStarted {
		return CycleObservation{}, ErrInvalidSample
	}

	var audit QueryAuditRecord
	if beginErr != nil {
		audit = conservativeAuditRecord()
	} else {
		audit, runErr = c.deps.Database.End(ctx)
		if runErr != nil {
			audit = conservativeAuditRecord()
		}
	}
	c.appendAudit(audit)
	return buildLiveObservation(
		requests,
		startSnapshot,
		endSnapshot,
		mysqldRSSSamples,
		agentRSSSamples,
		activeEndMono-activeStartMono,
	), nil
}

func conservativeAuditRecord() QueryAuditRecord {
	record, _ := AuditQueryBatch(QueryAuditInput{
		RequireServerEvidence: true,
		Evidence: []RawAuditLine{{
			Source: AuditSourcePerformanceSchema,
			Error:  true,
		}},
	})
	return record
}

func (c *LiveOverheadCollector) appendAudit(record QueryAuditRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.audits = append(c.audits, record)
}

func (c *LiveOverheadCollector) AuditRecords() []QueryAuditRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]QueryAuditRecord(nil), c.audits...)
}

func (c *LiveOverheadCollector) Close() error {
	return c.deps.Database.Close()
}

func buildLiveObservation(
	requests []RequestObservation,
	start ProcessSnapshot,
	end ProcessSnapshot,
	periodicMysqldRSS []uint64,
	periodicAgentRSS []uint64,
	activeDurationNS int64,
) CycleObservation {
	observation := CycleObservation{
		Requests:           append([]RequestObservation(nil), requests...),
		ObservedDurationNS: activeDurationNS,
		CPU: CycleCPUCounters{
			ClockTicksPerSecond: firstUint64Pointer(
				start.ClockTicksPerSecond,
				end.ClockTicksPerSecond,
			),
			MysqldTicksStart: cloneUint64Pointer(start.MysqldCPUTicks),
			MysqldTicksEnd:   cloneUint64Pointer(end.MysqldCPUTicks),
			AgentTicksStart:  cloneUint64Pointer(start.AgentCPUTicks),
			AgentTicksEnd:    cloneUint64Pointer(end.AgentCPUTicks),
		},
		Memory: CycleMemorySamples{
			MysqldRSSBytes: []uint64{},
			AgentRSSBytes:  []uint64{},
		},
		IO: CycleIOCounters{
			ReadBytesStart:  cloneUint64Pointer(start.ReadBytes),
			ReadBytesEnd:    cloneUint64Pointer(end.ReadBytes),
			WriteBytesStart: cloneUint64Pointer(start.WriteBytes),
			WriteBytesEnd:   cloneUint64Pointer(end.WriteBytes),
		},
		Missing: sortedUniqueStrings(append(
			append([]string{}, start.Missing...),
			end.Missing...,
		)),
	}
	if start.MysqldRSSBytes != nil {
		observation.Memory.MysqldRSSBytes = append(
			observation.Memory.MysqldRSSBytes,
			*start.MysqldRSSBytes,
		)
	}
	observation.Memory.MysqldRSSBytes = append(
		observation.Memory.MysqldRSSBytes,
		periodicMysqldRSS...,
	)
	if end.MysqldRSSBytes != nil {
		observation.Memory.MysqldRSSBytes = append(
			observation.Memory.MysqldRSSBytes,
			*end.MysqldRSSBytes,
		)
	}
	if start.AgentRSSBytes != nil {
		observation.Memory.AgentRSSBytes = append(
			observation.Memory.AgentRSSBytes,
			*start.AgentRSSBytes,
		)
	}
	observation.Memory.AgentRSSBytes = append(
		observation.Memory.AgentRSSBytes,
		periodicAgentRSS...,
	)
	if end.AgentRSSBytes != nil {
		observation.Memory.AgentRSSBytes = append(
			observation.Memory.AgentRSSBytes,
			*end.AgentRSSBytes,
		)
	}
	return observation
}

type SystemCycleClock struct {
	clock *capture.SystemClock
}

func NewSystemCycleClock() *SystemCycleClock {
	return &SystemCycleClock{clock: capture.NewSystemClock()}
}

func (c *SystemCycleClock) Now() (time.Time, int64) {
	return c.clock.Now()
}

func firstUint64Pointer(values ...*uint64) *uint64 {
	for _, value := range values {
		if value != nil {
			return cloneUint64Pointer(value)
		}
	}
	return nil
}

func cloneUint64Pointer(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}
