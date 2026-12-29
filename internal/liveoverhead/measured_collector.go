package liveoverhead

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/measure"
)

type MultiProcessPIDs struct {
	Mysqld      int
	Agent       int
	Application int
}

type MultiProcessSnapshotReader interface {
	ReadProcesses(ctx context.Context, pids MultiProcessPIDs) measure.ProcessSnapshot
}

type MeasuredAgentState struct {
	AppliedMonotonicNS int64
	AcceptedBatches    uint64
}

type MeasuredAgentControl interface {
	PID() int
	SetMode(
		ctx context.Context,
		requestID uint64,
		mode measure.Mode,
		scope string,
	) (MeasuredAgentState, error)
	MetricAttempts(fromMonotonicNS, toMonotonicNS int64) []measure.MetricRequestObservation
}

type MeasuredAgentCollectorOptions struct {
	MysqldPID      int
	ApplicationPID int
	SampleInterval time.Duration
	Clock          measure.CycleClock
}

type MeasuredAgentCollectorDependencies struct {
	Runner   measure.LiveCycleRunner
	Metrics  MultiProcessSnapshotReader
	Database measure.LiveDatabaseService
	Agent    MeasuredAgentControl
}

type MeasuredAgentOverheadCollector struct {
	options    MeasuredAgentCollectorOptions
	deps       MeasuredAgentCollectorDependencies
	request    atomic.Uint64
	closeAgent func() error

	mu           sync.Mutex
	audits       []measure.QueryAuditRecord
	observations map[int]measure.CycleObservation
}

func NewMeasuredAgentOverheadCollector(
	options MeasuredAgentCollectorOptions,
	dependencies MeasuredAgentCollectorDependencies,
) (*MeasuredAgentOverheadCollector, error) {
	if options.MysqldPID <= 0 ||
		dependencies.Runner == nil ||
		dependencies.Metrics == nil ||
		dependencies.Database == nil ||
		dependencies.Agent == nil ||
		dependencies.Agent.PID() <= 0 {
		return nil, measure.ErrInvalidConfig
	}
	if options.SampleInterval <= 0 {
		options.SampleInterval = 100 * time.Millisecond
	}
	if options.Clock == nil {
		options.Clock = measure.NewSystemCycleClock()
	}
	return &MeasuredAgentOverheadCollector{
		options:      options,
		deps:         dependencies,
		audits:       []measure.QueryAuditRecord{},
		observations: make(map[int]measure.CycleObservation),
	}, nil
}

type MeasuredAgentRunOptions struct {
	LoadDSN        string
	CollectorDSN   string
	Database       string
	Rows           int
	Concurrency    int
	TruthDir       string
	MysqldPID      int
	ApplicationPID int
	SampleInterval time.Duration
	Clock          measure.CycleClock
	Agent          CommandMeasuredAgentOptions
}

func NewMeasuredAgentRun(
	ctx context.Context,
	options MeasuredAgentRunOptions,
) (*MeasuredAgentOverheadCollector, error) {
	runner, err := newWorkloadCycleRunner(Options{
		LoadDSN:     options.LoadDSN,
		Database:    options.Database,
		TargetPID:   options.MysqldPID,
		Rows:        options.Rows,
		Concurrency: options.Concurrency,
		TruthDir:    options.TruthDir,
		Clock:       options.Clock,
	})
	if err != nil {
		return nil, err
	}
	database, err := newSQLDatabaseService(
		options.CollectorDSN,
		options.Database,
	)
	if err != nil {
		return nil, err
	}
	agent, err := NewCommandMeasuredAgent(options.Agent)
	if err != nil {
		_ = database.Close()
		return nil, err
	}
	if err := agent.Start(ctx); err != nil {
		_ = database.Close()
		return nil, err
	}
	collector, err := NewMeasuredAgentOverheadCollector(
		MeasuredAgentCollectorOptions{
			MysqldPID:      options.MysqldPID,
			ApplicationPID: options.ApplicationPID,
			SampleInterval: options.SampleInterval,
			Clock:          options.Clock,
		},
		MeasuredAgentCollectorDependencies{
			Runner:   runner,
			Metrics:  newOSMultiProcessSnapshotReader(),
			Database: database,
			Agent:    agent,
		},
	)
	if err != nil {
		_ = agent.Close()
		_ = database.Close()
		return nil, err
	}
	collector.closeAgent = agent.Close
	return collector, nil
}

func (c *MeasuredAgentOverheadCollector) Collect(
	ctx context.Context,
	spec measure.RoundSpec,
) (measure.CycleObservation, error) {
	requestID := c.request.Add(1)
	if _, err := c.deps.Agent.SetMode(
		ctx,
		requestID,
		measure.ModeOff,
		"full",
	); err != nil {
		return measure.CycleObservation{}, err
	}
	beginErr := c.deps.Database.Begin(ctx)

	var (
		startState      MeasuredAgentState
		stopState       MeasuredAgentState
		startSnapshot   measure.ProcessSnapshot
		endSnapshot     measure.ProcessSnapshot
		mysqldRSS       []uint64
		agentRSS        []uint64
		applicationRSS  []uint64
		stopActive      func() error
		activeStarted   bool
		activeStartMono int64
		activeEndMono   int64
		metricAttempts  []measure.MetricRequestObservation
		acceptedBatches uint64
	)

	active := func() (func() error, error) {
		if activeStarted {
			return nil, measure.ErrInvalidSample
		}
		activeStarted = true
		requestID = c.request.Add(1)
		state, err := c.deps.Agent.SetMode(
			ctx,
			requestID,
			spec.Mode,
			spec.Scope,
		)
		if err != nil {
			return nil, err
		}
		startState = state
		startSnapshot = c.deps.Metrics.ReadProcesses(ctx, MultiProcessPIDs{
			Mysqld:      c.options.MysqldPID,
			Agent:       c.deps.Agent.PID(),
			Application: c.options.ApplicationPID,
		})
		_, activeStartMono = c.options.Clock.Now()

		sampleCtx, cancelSample := context.WithCancel(ctx)
		samplerDone := make(chan struct{})
		go func() {
			defer close(samplerDone)
			ticker := time.NewTicker(c.options.SampleInterval)
			defer ticker.Stop()
			for {
				select {
				case <-sampleCtx.Done():
					return
				case <-ticker.C:
					snapshot := c.deps.Metrics.ReadProcesses(
						sampleCtx,
						MultiProcessPIDs{
							Mysqld:      c.options.MysqldPID,
							Agent:       c.deps.Agent.PID(),
							Application: c.options.ApplicationPID,
						},
					)
					if snapshot.MysqldRSSBytes != nil {
						mysqldRSS = append(mysqldRSS, *snapshot.MysqldRSSBytes)
					}
					if snapshot.AgentRSSBytes != nil {
						agentRSS = append(agentRSS, *snapshot.AgentRSSBytes)
					}
					if snapshot.ApplicationRSSBytes != nil {
						applicationRSS = append(
							applicationRSS,
							*snapshot.ApplicationRSSBytes,
						)
					}
				}
			}
		}()

		var stopOnce sync.Once
		var stopErr error
		stopActive = func() error {
			stopOnce.Do(func() {
				cancelSample()
				<-samplerDone
				endSnapshot = c.deps.Metrics.ReadProcesses(
					ctx,
					MultiProcessPIDs{
						Mysqld:      c.options.MysqldPID,
						Agent:       c.deps.Agent.PID(),
						Application: c.options.ApplicationPID,
					},
				)
				_, activeEndMono = c.options.Clock.Now()
				requestID = c.request.Add(1)
				state, err := c.deps.Agent.SetMode(
					ctx,
					requestID,
					measure.ModeOff,
					"full",
				)
				if err != nil {
					stopErr = errors.Join(stopErr, err)
					return
				}
				stopState = state
				if spec.Mode == measure.ModeDatabaseAndApp ||
					spec.Mode == measure.ModeDatabaseHigh {
					if waiter, ok := c.deps.Agent.(interface {
						WaitMetricIdle(context.Context, time.Duration) error
					}); ok {
						stopErr = errors.Join(
							stopErr,
							waiter.WaitMetricIdle(ctx, 2*time.Second),
						)
					} else if acceptedAfter(startState, stopState) > 0 {
						settle := time.NewTimer(150 * time.Millisecond)
						select {
						case <-ctx.Done():
							if !settle.Stop() {
								<-settle.C
							}
						case <-settle.C:
						}
					}
				}
				metricWindowStart := activeStartMono
				if spec.Mode == measure.ModeDatabaseAndApp ||
					spec.Mode == measure.ModeDatabaseHigh {
					metricWindowStart -= int64(500 * time.Millisecond)
				}
				metricAttempts = c.deps.Agent.MetricAttempts(
					metricWindowStart,
					activeEndMono,
				)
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
		return measure.CycleObservation{}, runErr
	}
	if !activeStarted {
		return measure.CycleObservation{}, measure.ErrInvalidSample
	}
	if stopState.AcceptedBatches >= startState.AcceptedBatches {
		acceptedBatches = stopState.AcceptedBatches - startState.AcceptedBatches
	}

	var audit measure.QueryAuditRecord
	if beginErr != nil {
		audit = measuredConservativeAuditRecord()
	} else {
		audit, runErr = c.deps.Database.End(ctx)
		if runErr != nil {
			audit = measuredConservativeAuditRecord()
		}
	}
	c.appendAudit(audit)
	observation := buildMeasuredAgentObservation(
		requests,
		startSnapshot,
		endSnapshot,
		mysqldRSS,
		agentRSS,
		applicationRSS,
		metricAttempts,
		activeEndMono-activeStartMono,
		acceptedBatches,
	)
	c.mu.Lock()
	c.observations[spec.Sequence] = observation
	c.mu.Unlock()
	return observation, nil
}

func acceptedAfter(start, end MeasuredAgentState) uint64 {
	if end.AcceptedBatches < start.AcceptedBatches {
		return 0
	}
	return end.AcceptedBatches - start.AcceptedBatches
}

func (c *MeasuredAgentOverheadCollector) appendAudit(
	record measure.QueryAuditRecord,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.audits = append(c.audits, record)
}

func (c *MeasuredAgentOverheadCollector) AuditRecords() []measure.QueryAuditRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]measure.QueryAuditRecord(nil), c.audits...)
}

func (c *MeasuredAgentOverheadCollector) RawObservations() map[int]measure.CycleObservation {
	c.mu.Lock()
	defer c.mu.Unlock()
	output := make(map[int]measure.CycleObservation, len(c.observations))
	for sequence, observation := range c.observations {
		output[sequence] = observation
	}
	return output
}

func (c *MeasuredAgentOverheadCollector) Close() error {
	var err error
	if c.closeAgent != nil {
		err = errors.Join(err, c.closeAgent())
	}
	err = errors.Join(err, c.deps.Database.Close())
	return err
}

func buildMeasuredAgentObservation(
	requests []measure.RequestObservation,
	start measure.ProcessSnapshot,
	end measure.ProcessSnapshot,
	periodicMysqldRSS []uint64,
	periodicAgentRSS []uint64,
	periodicApplicationRSS []uint64,
	metricAttempts []measure.MetricRequestObservation,
	activeDurationNS int64,
	acceptedBatches uint64,
) measure.CycleObservation {
	observation := measure.CycleObservation{
		Requests:             append([]measure.RequestObservation(nil), requests...),
		ObservedDurationNS:   activeDurationNS,
		ApplicationMetrics:   append([]measure.MetricRequestObservation(nil), metricAttempts...),
		AgentAcceptedBatches: acceptedBatches,
		CPU: measure.CycleCPUCounters{
			ClockTicksPerSecond: firstClonedUint64(
				start.ClockTicksPerSecond,
				end.ClockTicksPerSecond,
			),
			MysqldTicksStart:      cloneUint64Pointer(start.MysqldCPUTicks),
			MysqldTicksEnd:        cloneUint64Pointer(end.MysqldCPUTicks),
			AgentTicksStart:       cloneUint64Pointer(start.AgentCPUTicks),
			AgentTicksEnd:         cloneUint64Pointer(end.AgentCPUTicks),
			ApplicationTicksStart: cloneUint64Pointer(start.ApplicationCPUTicks),
			ApplicationTicksEnd:   cloneUint64Pointer(end.ApplicationCPUTicks),
		},
		Memory: measure.CycleMemorySamples{
			MysqldRSSBytes:      []uint64{},
			AgentRSSBytes:       []uint64{},
			ApplicationRSSBytes: []uint64{},
		},
		IO: measure.CycleIOCounters{
			ReadBytesStart:             cloneUint64Pointer(start.ReadBytes),
			ReadBytesEnd:               cloneUint64Pointer(end.ReadBytes),
			WriteBytesStart:            cloneUint64Pointer(start.WriteBytes),
			WriteBytesEnd:              cloneUint64Pointer(end.WriteBytes),
			MysqldReadBytesStart:       cloneUint64Pointer(start.MysqldReadBytes),
			MysqldReadBytesEnd:         cloneUint64Pointer(end.MysqldReadBytes),
			MysqldWriteBytesStart:      cloneUint64Pointer(start.MysqldWriteBytes),
			MysqldWriteBytesEnd:        cloneUint64Pointer(end.MysqldWriteBytes),
			AgentReadBytesStart:        cloneUint64Pointer(start.AgentReadBytes),
			AgentReadBytesEnd:          cloneUint64Pointer(end.AgentReadBytes),
			AgentWriteBytesStart:       cloneUint64Pointer(start.AgentWriteBytes),
			AgentWriteBytesEnd:         cloneUint64Pointer(end.AgentWriteBytes),
			ApplicationReadBytesStart:  cloneUint64Pointer(start.ApplicationReadBytes),
			ApplicationReadBytesEnd:    cloneUint64Pointer(end.ApplicationReadBytes),
			ApplicationWriteBytesStart: cloneUint64Pointer(start.ApplicationWriteBytes),
			ApplicationWriteBytesEnd:   cloneUint64Pointer(end.ApplicationWriteBytes),
		},
		Missing: measureSortedMissing(start.Missing, end.Missing),
	}
	observation.Memory.MysqldRSSBytes = appendRSS(
		start.MysqldRSSBytes,
		periodicMysqldRSS,
		end.MysqldRSSBytes,
	)
	observation.Memory.AgentRSSBytes = appendRSS(
		start.AgentRSSBytes,
		periodicAgentRSS,
		end.AgentRSSBytes,
	)
	observation.Memory.ApplicationRSSBytes = appendRSS(
		start.ApplicationRSSBytes,
		periodicApplicationRSS,
		end.ApplicationRSSBytes,
	)
	return observation
}

func appendRSS(start *uint64, periodic []uint64, end *uint64) []uint64 {
	values := make([]uint64, 0, len(periodic)+2)
	if start != nil {
		values = append(values, *start)
	}
	values = append(values, periodic...)
	if end != nil {
		values = append(values, *end)
	}
	return values
}

func firstClonedUint64(values ...*uint64) *uint64 {
	for _, value := range values {
		if value != nil {
			return cloneUint64Pointer(value)
		}
	}
	return nil
}

func measuredConservativeAuditRecord() measure.QueryAuditRecord {
	record, _ := measure.AuditQueryBatch(measure.QueryAuditInput{
		RequireServerEvidence: true,
		Evidence: []measure.RawAuditLine{{
			Source: measure.AuditSourcePerformanceSchema,
			Error:  true,
		}},
	})
	return record
}

func measureSortedMissing(groups ...[]string) []string {
	seen := make(map[string]bool)
	output := make([]string, 0)
	for _, group := range groups {
		for _, value := range group {
			if value == "" || seen[value] {
				continue
			}
			seen[value] = true
			output = append(output, value)
		}
	}
	for left := 0; left < len(output); left++ {
		for right := left + 1; right < len(output); right++ {
			if output[right] < output[left] {
				output[left], output[right] = output[right], output[left]
			}
		}
	}
	return output
}

type osMultiProcessSnapshotReader struct {
	cpu      linuxproc.CPUReader
	pageSize uint64
}

func newOSMultiProcessSnapshotReader() *osMultiProcessSnapshotReader {
	pageSize := os.Getpagesize()
	if pageSize < 0 {
		pageSize = 0
	}
	return &osMultiProcessSnapshotReader{
		cpu:      linuxproc.NewCPUReader(),
		pageSize: uint64(pageSize),
	}
}

func (r *osMultiProcessSnapshotReader) ReadProcesses(
	_ context.Context,
	pids MultiProcessPIDs,
) measure.ProcessSnapshot {
	snapshot := measure.ProcessSnapshot{Missing: []string{}}
	r.readProcess(
		pids.Mysqld,
		"mysqld",
		true,
		&snapshot,
		&snapshot.MysqldCPUTicks,
		&snapshot.MysqldRSSBytes,
		&snapshot.MysqldReadBytes,
		&snapshot.MysqldWriteBytes,
	)
	r.readProcess(
		pids.Agent,
		"agent",
		true,
		&snapshot,
		&snapshot.AgentCPUTicks,
		&snapshot.AgentRSSBytes,
		&snapshot.AgentReadBytes,
		&snapshot.AgentWriteBytes,
	)
	r.readProcess(
		pids.Application,
		"application",
		pids.Application > 0,
		&snapshot,
		&snapshot.ApplicationCPUTicks,
		&snapshot.ApplicationRSSBytes,
		&snapshot.ApplicationReadBytes,
		&snapshot.ApplicationWriteBytes,
	)
	snapshot.ReadBytes = sumUint64Pointers(
		snapshot.MysqldReadBytes,
		snapshot.AgentReadBytes,
		snapshot.ApplicationReadBytes,
	)
	snapshot.WriteBytes = sumUint64Pointers(
		snapshot.MysqldWriteBytes,
		snapshot.AgentWriteBytes,
		snapshot.ApplicationWriteBytes,
	)
	return snapshot
}

func (r *osMultiProcessSnapshotReader) readProcess(
	pid int,
	name string,
	required bool,
	snapshot *measure.ProcessSnapshot,
	cpuTarget **uint64,
	rssTarget **uint64,
	readTarget **uint64,
	writeTarget **uint64,
) {
	if pid <= 0 {
		if required {
			snapshot.Missing = append(snapshot.Missing, name+"_pid_missing")
		}
		return
	}
	observation, err := r.cpu.ReadCPU(pid)
	if err == nil {
		if snapshot.ClockTicksPerSecond == nil {
			snapshot.ClockTicksPerSecond = cloneUint64Pointer(
				observation.Host.ClockTicksPerSecond,
			)
		}
		*cpuTarget = cloneUint64Pointer(observation.Target.CPUTicks)
	} else {
		snapshot.Missing = append(snapshot.Missing, name+"_cpu_unavailable")
	}
	rss, ok := readResidentSetBytes(
		filepath.Join(procRoot(), strconv.Itoa(pid), "statm"),
		r.pageSize,
	)
	if ok {
		*rssTarget = &rss
	} else {
		snapshot.Missing = append(snapshot.Missing, name+"_rss_unavailable")
	}
	readBytes, writeBytes, ioOK := readProcessIO(
		filepath.Join(procRoot(), strconv.Itoa(pid), "io"),
	)
	if ioOK {
		*readTarget = &readBytes
		*writeTarget = &writeBytes
	} else {
		snapshot.Missing = append(snapshot.Missing, name+"_io_unavailable")
	}
}

func sumUint64Pointers(values ...*uint64) *uint64 {
	var total uint64
	found := false
	for _, value := range values {
		if value == nil {
			continue
		}
		found = true
		total += *value
	}
	if !found {
		return nil
	}
	return &total
}
