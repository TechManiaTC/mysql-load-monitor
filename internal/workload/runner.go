package workload

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/privacy"
)

const cleanupTimeout = 5 * time.Second
const digestProbeTimeout = 15 * time.Second

type openedConnection struct {
	slot int
	conn Connection
}

func Run(
	ctx context.Context,
	cfg Config,
	target Target,
	backend Backend,
	truthPath string,
) (truth Truth, resultErr error) {
	if err := cfg.Validate(); err != nil {
		return Truth{}, err
	}
	if err := target.Validate(); err != nil {
		return Truth{}, err
	}
	if backend == nil {
		return Truth{}, ErrBackendRequired
	}
	if strings.TrimSpace(truthPath) == "" {
		return Truth{}, ErrTruthPathRequired
	}
	target.Database = strings.TrimSpace(target.Database)

	plan := BuildPlan(cfg)
	templates := workloadTemplates(cfg, target)
	truth = initializeTruth(cfg, target, plan, templates)

	opened := make([]openedConnection, 0, cfg.Concurrency)
	defer func() {
		finished := time.Now()
		if truth.FinishedAtUTC.IsZero() {
			truth.FinishedAtUTC = finished.UTC()
			started := truth.StartedAtUTC
			if started.IsZero() {
				truth.ElapsedNS = 0
			} else {
				truth.PhaseWindows = buildPhaseWindows(
					started,
					truth.FinishedAtUTC,
					cfg.StartDelay,
				)
				truth.ElapsedNS = phaseWindowsElapsed(truth.PhaseWindows)
			}
		}
		if truth.StopReason == "" {
			truth.StopReason = StopSetupError
		}

		for _, entry := range opened {
			closeErr := entry.conn.Close()
			closedAt := time.Now().UTC()
			truth.Connections[entry.slot-1].ClosedAtUTC = closedAt
			if closeErr != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("close workload connection: %w", closeErr))
			}
		}

		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancelCleanup()

		truth.Cleanup.Attempted = true
		if cleanupErr := backend.Cleanup(cleanupCtx); cleanupErr != nil {
			truth.Cleanup.ErrorClass = "cleanup_failed"
			resultErr = errors.Join(resultErr, fmt.Errorf("cleanup workload data: %w", cleanupErr))
		} else {
			truth.Cleanup.Succeeded = true
		}
		if closeErr := backend.Close(); closeErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close workload backend: %w", closeErr))
		}
		if writeErr := writeTruth(truthPath, truth); writeErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("write workload truth: %w", writeErr))
		}
	}()

	if cfg.Scenario != ScenarioLong {
		spec := DataSpec{Database: target.Database, Table: cfg.Table, Rows: cfg.Rows}
		if err := backend.Prepare(ctx, spec); err != nil {
			truth.StopReason = StopSetupError
			return truth, fmt.Errorf("prepare workload data: %w", err)
		}
	}
	if err := resolveWorkloadTemplateDigests(
		ctx,
		&truth,
		templates,
		backend,
	); err != nil {
		truth.StopReason = StopSetupError
		return truth, err
	}
	for slot := 1; slot <= cfg.Concurrency; slot++ {
		conn, err := backend.Open(ctx)
		if err != nil {
			truth.StopReason = StopSetupError
			return truth, fmt.Errorf("open workload connection %d: %w", slot, err)
		}
		opened = append(opened, openedConnection{slot: slot, conn: conn})
		connectionID, err := conn.ID(ctx)
		if err != nil {
			truth.StopReason = StopSetupError
			return truth, fmt.Errorf("read connection identity %d: %w", slot, err)
		}
		truth.Connections[slot-1].MySQLConnectionID = connectionID
		for index := range truth.Executions {
			if truth.Executions[index].ConnectionSlot == slot {
				truth.Executions[index].MySQLConnectionID = connectionID
			}
		}
	}

	runStart := time.Now()
	_, startedMonotonicNS := capture.NewSystemClock().Now()
	truth.StartedAtUTC = runStart.UTC()
	truth.StartedMonotonicNS = int64Pointer(startedMonotonicNS)
	phaseBoundary := runStart.Add(cfg.StartDelay)
	runCtx, cancelRun := context.WithTimeout(ctx, cfg.StartDelay+cfg.Duration)
	defer cancelRun()

	var (
		mu       sync.Mutex
		fatalErr error
		fatal    = make(chan struct{}, 1)
	)
	signalFatal := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if fatalErr == nil {
			fatalErr = err
			select {
			case fatal <- struct{}{}:
			default:
			}
			cancelRun()
		}
	}
	recordStart := func(recordIndex int, phase string, at time.Time) {
		mu.Lock()
		defer mu.Unlock()
		execution := &truth.Executions[recordIndex]
		execution.Started++
		elapsedNS := at.Sub(runStart).Nanoseconds()
		if elapsedNS < 0 {
			elapsedNS = 0
		}
		if execution.FirstStartedAtUTC == nil {
			execution.FirstStartedAtUTC = timePointer(at.UTC())
		}
		if execution.FirstStartedElapsedNS == nil {
			execution.FirstStartedElapsedNS = int64Pointer(elapsedNS)
		}
		connection := &truth.Connections[execution.ConnectionSlot-1]
		connection.Started++
		template := &truth.Templates[templateIndex(templates, execution.TemplateID)]
		template.Started++
		phaseCounts := workloadPhaseCounts(template, phase)
		phaseCounts.Started++
		truth.Actual.Started++
	}
	recordFinish := func(
		recordIndex int,
		phase string,
		startedAt time.Time,
		at time.Time,
		runErr error,
	) {
		mu.Lock()
		defer mu.Unlock()
		execution := &truth.Executions[recordIndex]
		execution.LastFinishedAtUTC = timePointer(at.UTC())
		elapsedNS := at.Sub(runStart).Nanoseconds()
		if elapsedNS < 0 {
			elapsedNS = 0
		}
		execution.LastFinishedElapsedNS = int64Pointer(elapsedNS)
		connection := &truth.Connections[execution.ConnectionSlot-1]
		template := &truth.Templates[templateIndex(templates, execution.TemplateID)]
		phaseCounts := workloadPhaseCounts(template, phase)
		switch {
		case runErr == nil:
			execution.Completed++
			connection.Completed++
			template.Completed++
			phaseCounts.Completed++
			duration := at.Sub(startedAt)
			if duration < 0 {
				duration = 0
			}
			durationNS := duration.Nanoseconds()
			phaseCounts.CompletedDurationNS += durationNS
			if durationNS > phaseCounts.MaxCompletedDurationNS {
				phaseCounts.MaxCompletedDurationNS = durationNS
			}
			truth.Actual.Completed++
		case runCtx.Err() != nil:
			execution.Canceled++
			connection.Canceled++
			template.Canceled++
			phaseCounts.Canceled++
			truth.Actual.Canceled++
		default:
			execution.Failed++
			connection.Failed++
			template.Failed++
			phaseCounts.Failed++
			truth.Actual.Failed++
		}
	}

	bySlot := make([][]Operation, cfg.Concurrency+1)
	for _, operation := range plan.Operations {
		bySlot[operation.ConnectionSlot] = append(bySlot[operation.ConnectionSlot], operation)
	}

	var workers sync.WaitGroup
	for slot := 1; slot <= cfg.Concurrency; slot++ {
		slot := slot
		workers.Add(1)
		go func() {
			defer workers.Done()
			conn := opened[slot-1].conn
			for _, operation := range bySlot[slot] {
				if !waitUntil(runCtx, runStart.Add(operation.Offset)) {
					return
				}
				recordIndex := executionIndex(truth.Executions, slot, operation.Template)
				startedAt := time.Now()
				phase := actualWorkloadPhase(startedAt, phaseBoundary)
				recordStart(recordIndex, phase, startedAt)
				runErr := conn.Run(runCtx, operation)
				recordFinish(recordIndex, phase, startedAt, time.Now(), runErr)
				if runErr != nil {
					if runCtx.Err() == nil {
						signalFatal(fmt.Errorf("execute %s on connection %d: %w",
							operation.Template, slot, runErr))
					}
					return
				}
			}
			select {
			case <-runCtx.Done():
			case <-fatal:
			}
		}()
	}
	workers.Wait()

	finished := time.Now()
	truth.FinishedAtUTC = finished.UTC()
	truth.ElapsedNS = finished.Sub(runStart).Nanoseconds()
	truth.PhaseWindows = buildPhaseWindows(
		runStart,
		finished,
		cfg.StartDelay,
	)

	mu.Lock()
	runError := fatalErr
	mu.Unlock()

	if runError != nil {
		truth.StopReason = StopExecutionError
		return truth, runError
	}
	if ctx.Err() != nil {
		truth.StopReason = StopInterrupted
		return truth, ctx.Err()
	}
	truth.StopReason = StopCompleted
	return truth, nil
}

func resolveWorkloadTemplateDigests(
	ctx context.Context,
	truth *Truth,
	templates []templateDefinition,
	backend Backend,
) error {
	resolver, ok := backend.(TemplateDigestResolver)
	if !ok {
		truth.DigestFailure = DigestFailureResolverUnavailable
		return fmt.Errorf(
			"%w: %s",
			ErrTemplateDigestUnavailable,
			truth.DigestFailure,
		)
	}
	templateIDs := make([]TemplateID, 0, len(templates))
	for _, template := range templates {
		templateIDs = append(templateIDs, template.id)
	}
	probeCtx, cancel := context.WithTimeout(ctx, digestProbeTimeout)
	defer cancel()
	resolved, err := resolver.ResolveTemplateDigests(probeCtx, templateIDs)
	if err != nil {
		truth.DigestFailure = DigestFailureResolutionFailed
		return fmt.Errorf(
			"%w: %s",
			ErrTemplateDigestUnavailable,
			truth.DigestFailure,
		)
	}
	normalized := make(map[TemplateID]string, len(templateIDs))
	incomplete := false
	invalid := false
	for _, templateID := range templateIDs {
		raw, exists := resolved[templateID]
		if !exists || strings.TrimSpace(raw) == "" {
			incomplete = true
			continue
		}
		digest, valid := privacy.NormalizeMySQLDigest(raw)
		if !valid {
			invalid = true
			continue
		}
		normalized[templateID] = digest
	}
	switch {
	case incomplete:
		truth.DigestFailure = DigestFailureIncomplete
	case invalid:
		truth.DigestFailure = DigestFailureInvalid
	default:
		for index := range truth.Templates {
			digest := normalized[truth.Templates[index].TemplateID]
			truth.Templates[index].MySQLDigest = &digest
		}
		truth.DigestValid = true
		truth.DigestFailure = ""
		return nil
	}
	return fmt.Errorf(
		"%w: %s",
		ErrTemplateDigestUnavailable,
		truth.DigestFailure,
	)
}

func initializeTruth(
	cfg Config,
	target Target,
	plan Plan,
	templates []templateDefinition,
) Truth {
	truth := Truth{
		SchemaVersion:       TruthSchemaVersion,
		RuleVersion:         TruthRuleVersion,
		Target:              Target{Database: target.Database},
		Scenario:            cfg.Scenario,
		Seed:                cfg.Seed,
		PlanSHA256:          plan.PlanSHA256,
		PlannedOperations:   len(plan.Operations),
		Rows:                cfg.Rows,
		Table:               cfg.Table,
		LongIterations:      cfg.LongIterations,
		Rate:                cfg.Rate,
		AffectedRate:        cfg.AffectedRate,
		Concurrency:         cfg.Concurrency,
		StartDelayNS:        cfg.StartDelay.Nanoseconds(),
		PhaseOffsetNS:       cfg.PhaseOffset.Nanoseconds(),
		DurationNS:          cfg.Duration.Nanoseconds(),
		PrimaryTemplateIDs:  make([]TemplateID, 0, 1),
		AffectedTemplateIDs: make([]TemplateID, 0, 1),
		Connections:         make([]ConnectionRecord, cfg.Concurrency),
		Templates:           make([]TemplateRecord, len(templates)),
		Executions:          make([]ExecutionRecord, 0, cfg.Concurrency*len(templates)),
	}
	openedAt := time.Now().UTC()
	for slot := 1; slot <= cfg.Concurrency; slot++ {
		truth.Connections[slot-1] = ConnectionRecord{
			Slot:        slot,
			OpenedAtUTC: openedAt,
		}
	}
	for index, template := range templates {
		truth.Templates[index] = TemplateRecord{
			TemplateID:  template.id,
			Role:        template.role,
			SQLTemplate: template.sql,
		}
		switch template.role {
		case RolePrimary:
			truth.PrimaryTemplateIDs = append(truth.PrimaryTemplateIDs, template.id)
		case RoleAffected:
			truth.AffectedTemplateIDs = append(truth.AffectedTemplateIDs, template.id)
		case RolePeer:
			truth.PeerTemplateIDs = append(truth.PeerTemplateIDs, template.id)
		}
	}
	for slot := 1; slot <= cfg.Concurrency; slot++ {
		for _, template := range templates {
			truth.Executions = append(truth.Executions, ExecutionRecord{
				ConnectionSlot:    slot,
				MySQLConnectionID: 0,
				TemplateID:        template.id,
				Role:              template.role,
			})
		}
	}
	return truth
}

func waitUntil(ctx context.Context, target time.Time) bool {
	delay := time.Until(target)
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func templateIndex(templates []templateDefinition, id TemplateID) int {
	for index, template := range templates {
		if template.id == id {
			return index
		}
	}
	return 0
}

func workloadPhaseCounts(
	template *TemplateRecord,
	phase string,
) *PhaseCounts {
	if phase == PhaseBaseline {
		return &template.PhaseStats.Baseline
	}
	return &template.PhaseStats.Anomaly
}

func executionIndex(records []ExecutionRecord, slot int, id TemplateID) int {
	for index := range records {
		if records[index].ConnectionSlot == slot && records[index].TemplateID == id {
			return index
		}
	}
	return 0
}

func timePointer(value time.Time) *time.Time {
	return &value
}

func int64Pointer(value int64) *int64 {
	return &value
}

func actualWorkloadPhase(startedAt, phaseBoundary time.Time) string {
	if startedAt.Before(phaseBoundary) {
		return PhaseBaseline
	}
	return PhaseAnomaly
}

func buildPhaseWindows(
	startedAt time.Time,
	finishedAt time.Time,
	startDelay time.Duration,
) []PhaseWindow {
	if startedAt.IsZero() {
		return nil
	}
	if finishedAt.Before(startedAt) {
		finishedAt = startedAt
	}
	boundary := startedAt.Add(startDelay)
	if boundary.Before(startedAt) {
		boundary = startedAt
	}
	if boundary.After(finishedAt) {
		boundary = finishedAt
	}
	baselineElapsed := boundary.Sub(startedAt)
	if baselineElapsed < 0 {
		baselineElapsed = 0
	}
	anomalyElapsed := finishedAt.Sub(boundary)
	if anomalyElapsed < 0 {
		anomalyElapsed = 0
	}
	return []PhaseWindow{
		{
			Phase:        PhaseBaseline,
			StartedAtUTC: startedAt.UTC(),
			EndedAtUTC:   boundary.UTC(),
			ElapsedNS:    baselineElapsed.Nanoseconds(),
		},
		{
			Phase:        PhaseAnomaly,
			StartedAtUTC: boundary.UTC(),
			EndedAtUTC:   finishedAt.UTC(),
			ElapsedNS:    anomalyElapsed.Nanoseconds(),
		},
	}
}

func phaseWindowsElapsed(windows []PhaseWindow) int64 {
	var total int64
	for _, window := range windows {
		total += window.ElapsedNS
	}
	return total
}
