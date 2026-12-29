package replay

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
	recordpkg "mysql-load-monitor/internal/record"
)

type attributionExecKey struct {
	threadID          uint64
	eventID           uint64
	osTID             int
	threadStartTicks  uint64
	processStartTicks uint64
}

type attributionMapping struct {
	status            model.MappingStatus
	threadStartTicks  *uint64
	activity          model.ActivityThread
	activeStatement   *model.StatementActivity
	nestedAmbiguity   bool
	processStartTicks uint64
}

type attributionRoundAnalysis struct {
	round    model.AttributionRound
	mappings map[int]attributionMapping
	byThread map[uint64]attributionMapping
	ended    map[attributionExecKey]model.ActivityThread
}

type attributionExecutionState struct {
	reportIndex    int
	firstMonotonic int64
}

func ReplayAttribution(value model.AttributionReplayRecord) (model.AttributionReplayReport, error) {
	if err := recordpkg.ValidateAttribution(value); err != nil {
		return model.AttributionReplayReport{}, err
	}
	report := model.AttributionReplayReport{
		SchemaVersion:       value.SchemaVersion,
		RuleVersion:         value.RuleVersion,
		InstanceID:          value.InstanceID,
		CaptureGeneration:   value.CaptureGeneration,
		RequestedIntervalNS: value.RequestedIntervalNS,
		Rounds:              make([]model.AttributionRoundReport, 0, len(value.Rounds)),
		Intervals:           make([]model.AttributionIntervalReport, 0, max(0, len(value.Rounds)-1)),
		Executions:          []model.ExecutionAttributionReport{},
	}

	analyses := make([]attributionRoundAnalysis, 0, len(value.Rounds))
	states := make(map[attributionExecKey]attributionExecutionState)
	previousActive := make(map[attributionExecKey]int)
	backfilledTemplates := make(map[int]string)

	for _, round := range value.Rounds {
		analysis := analyzeAttributionRound(round)
		roundReport := model.AttributionRoundReport{
			Sequence:         round.Sequence,
			CapturedAt:       round.Activity.CapturedAt.UTC(),
			MonotonicNS:      round.Activity.MonotonicNS,
			Access:           round.Activity.Access,
			WaitAccess:       round.Activity.WaitAccess,
			Complete:         round.Activity.Complete,
			ActiveExecutions: []model.ActiveExecutionObservation{},
			Quality:          analysisQuality(round),
		}

		currentActive := make(map[attributionExecKey]int)
		matchedEnded := make(map[attributionExecKey]struct{})
		var threads []model.ActivityThread
		if diagnosis.AttributionActivityUsable(round.Activity) {
			threads = sortedActivityThreads(round.Activity.Threads)
		}
		for _, thread := range threads {
			mapping := analysis.byThread[thread.ThreadID]
			if mapping.activeStatement == nil {
				continue
			}
			if mapping.activity.Collector ||
				mapping.activity.Type != model.ActivityThreadForeground {
				continue
			}
			executionID, elapsedNS, reportIndex := "", (*int64)(nil), -1
			if mapping.status == model.MappingStatusConfirmed && !mapping.nestedAmbiguity {
				key := confirmedKey(thread.ThreadID, mapping)
				if existingIndex, ok := previousActive[key]; ok {
					reportIndex = existingIndex
					existingState := states[key]
					elapsed := round.Activity.MonotonicNS - existingState.firstMonotonic
					if elapsed >= 0 {
						elapsedNS = &elapsed
					} else {
						report.Executions[reportIndex].Quality.Flags = normalizeStrings(append(
							report.Executions[reportIndex].Quality.Flags,
							model.FlagMonotonicRegression,
						))
						markAttributionPartial(&report.Executions[reportIndex].Quality)
					}
					executionID = report.Executions[reportIndex].ExecutionID
					updateExecutionActive(
						&report.Executions[reportIndex],
						thread,
						mapping,
						round.Activity.CapturedAt,
						elapsedNS,
					)
					states[key] = existingState
					currentActive[key] = reportIndex
				} else {
					now := round.Activity.CapturedAt.UTC()
					zero := int64(0)
					executionID = executionIdentifier(report.CaptureGeneration, round.Sequence, thread.ThreadID, mapping.activeStatement.EventID, mapping)
					elapsedNS = &zero
					reportIndex = len(report.Executions)
					report.Executions = append(report.Executions, model.ExecutionAttributionReport{
						ExecutionID:       executionID,
						ThreadID:          thread.ThreadID,
						EventID:           mapping.activeStatement.EventID,
						TemplateID:        mapping.activeStatement.TemplateID,
						Status:            model.ExecutionStatusActive,
						MappingStatus:     model.MappingStatusConfirmed,
						FirstObservedAt:   now,
						LastObservedAt:    now,
						ObservedElapsedNS: elapsedNS,
						WaitState:         thread.Wait.State,
						WaitEventTemplate: thread.Wait.EventTemplate,
						LockWaitNS:        cloneAttributionUint64(mapping.activeStatement.LockWaitNS),
						Quality:           newAttributionQuality(),
					})
					states[key] = attributionExecutionState{
						reportIndex:    reportIndex,
						firstMonotonic: round.Activity.MonotonicNS,
					}
					currentActive[key] = reportIndex
				}
			} else {
				now := round.Activity.CapturedAt.UTC()
				zero := int64(0)
				executionID = unconfirmedExecutionIdentifier(report.CaptureGeneration, round.Sequence, thread.ThreadID, mapping.activeStatement.EventID)
				elapsedNS = &zero
				reportIndex = len(report.Executions)
				quality := newAttributionQuality()
				quality.Status = model.QualityPartial
				if mapping.nestedAmbiguity {
					quality.Flags = append(quality.Flags, model.AttributionFlagNestedAmbiguity)
				}
				report.Executions = append(report.Executions, model.ExecutionAttributionReport{
					ExecutionID:       executionID,
					ThreadID:          thread.ThreadID,
					EventID:           mapping.activeStatement.EventID,
					TemplateID:        mapping.activeStatement.TemplateID,
					Status:            model.ExecutionStatusUnconfirmed,
					MappingStatus:     mapping.status,
					FirstObservedAt:   now,
					LastObservedAt:    now,
					ObservedElapsedNS: elapsedNS,
					WaitState:         thread.Wait.State,
					WaitEventTemplate: thread.Wait.EventTemplate,
					LockWaitNS:        cloneAttributionUint64(mapping.activeStatement.LockWaitNS),
					Quality:           quality,
				})
			}
			roundReport.ActiveExecutions = append(roundReport.ActiveExecutions, model.ActiveExecutionObservation{
				ExecutionID:       executionID,
				ThreadID:          thread.ThreadID,
				EventID:           mapping.activeStatement.EventID,
				TemplateID:        mapping.activeStatement.TemplateID,
				ObservedElapsedNS: elapsedNS,
				MappingStatus:     mapping.status,
				WaitState:         thread.Wait.State,
				WaitEventTemplate: thread.Wait.EventTemplate,
				LockWaitNS:        cloneAttributionUint64(mapping.activeStatement.LockWaitNS),
			})
		}

		for key := range analysis.ended {
			if reportIndex, ok := previousActive[key]; ok {
				report.Executions[reportIndex].Status = model.ExecutionStatusCompleted
				matchedEnded[key] = struct{}{}
				if templateID, ok := endedDigestTemplate(
					analysis.ended[key],
					key.eventID,
				); ok {
					backfilledTemplates[reportIndex] = templateID
				}
			}
		}
		for key, reportIndex := range previousActive {
			if _, ok := currentActive[key]; ok {
				continue
			}
			if _, ok := matchedEnded[key]; ok {
				continue
			}
			if !diagnosis.AttributionActivityUsable(round.Activity) {
				report.Executions[reportIndex].Status = model.ExecutionStatusInterrupted
				report.Executions[reportIndex].Quality.Flags = normalizeStrings(append(
					report.Executions[reportIndex].Quality.Flags,
					model.AttributionFlagActivitySnapshotMissing,
				))
				markAttributionPartial(&report.Executions[reportIndex].Quality)
			} else {
				report.Executions[reportIndex].Status = model.ExecutionStatusEndedOrChanged
			}
		}

		previousActive = currentActive
		report.Rounds = append(report.Rounds, roundReport)
		analyses = append(analyses, analysis)
	}

	for index := 1; index < len(analyses); index++ {
		interval := replayAttributionInterval(
			analyses[index-1],
			analyses[index],
			value.RequestedIntervalNS,
		)
		intervalReport := interval.report
		for _, link := range interval.attributions {
			state, ok := states[link.key]
			if !ok {
				continue
			}
			updateExecutionAttribution(&report.Executions[state.reportIndex], link)
			intervalReport.Attributions = append(
				intervalReport.Attributions,
				model.ExecutionCPUAttribution{
					ExecutionID: report.Executions[state.reportIndex].ExecutionID,
					ThreadID:    link.threadID,
					EventID:     link.eventID,
					TemplateID:  link.templateID,
					CPUTimeNS:   link.cpuTimeNS,
					Cores:       link.cores,
				},
			)
		}
		report.Intervals = append(report.Intervals, intervalReport)
	}
	applyBackfilledAttributionTemplates(&report, backfilledTemplates)
	return report, nil
}

func endedDigestTemplate(
	thread model.ActivityThread,
	eventID uint64,
) (string, bool) {
	matches := map[string]struct{}{}
	for _, statements := range [][]model.StatementActivity{
		thread.Statements,
		thread.History,
	} {
		for _, statement := range statements {
			if statement.EventID != eventID ||
				statement.EndEventID == nil ||
				!strings.HasPrefix(statement.TemplateID, "mysql-digest:") ||
				!privacy.ValidTemplate(statement.TemplateID) {
				continue
			}
			matches[statement.TemplateID] = struct{}{}
		}
	}
	if len(matches) != 1 {
		return "", false
	}
	for templateID := range matches {
		return templateID, true
	}
	return "", false
}

func applyBackfilledAttributionTemplates(
	report *model.AttributionReplayReport,
	backfilled map[int]string,
) {
	if len(backfilled) == 0 {
		return
	}
	indexByExecutionID := make(map[string]int, len(report.Executions))
	for index := range report.Executions {
		if templateID, ok := backfilled[index]; ok {
			report.Executions[index].TemplateID = templateID
		}
		indexByExecutionID[report.Executions[index].ExecutionID] = index
	}
	for intervalIndex := range report.Intervals {
		attributions := report.Intervals[intervalIndex].Attributions
		for attributionIndex := range attributions {
			executionID := attributions[attributionIndex].ExecutionID
			executionIndex, ok := indexByExecutionID[executionID]
			if !ok {
				continue
			}
			if templateID, ok := backfilled[executionIndex]; ok {
				attributions[attributionIndex].TemplateID = templateID
			}
		}
	}
}

func analyzeAttributionRound(
	round model.AttributionRound,
) attributionRoundAnalysis {
	shared := diagnosis.AnalyzeAttributionRound(round)
	analysis := attributionRoundAnalysis{
		round:    shared.Round,
		mappings: make(map[int]attributionMapping, len(shared.Mappings)),
		byThread: make(map[uint64]attributionMapping, len(shared.ByThread)),
		ended:    make(map[attributionExecKey]model.ActivityThread, len(shared.Ended)),
	}
	for tid, mapping := range shared.Mappings {
		analysis.mappings[tid] = attributionMapping{
			status:            mapping.MappingStatus,
			threadStartTicks:  mapping.ThreadStartTicks,
			activity:          mapping.Activity,
			activeStatement:   mapping.ActiveStatement,
			nestedAmbiguity:   mapping.NestedAmbiguity,
			processStartTicks: mapping.ProcessStartTicks,
		}
	}
	for threadID, mapping := range shared.ByThread {
		analysis.byThread[threadID] = attributionMapping{
			status:            mapping.MappingStatus,
			threadStartTicks:  mapping.ThreadStartTicks,
			activity:          mapping.Activity,
			activeStatement:   mapping.ActiveStatement,
			nestedAmbiguity:   mapping.NestedAmbiguity,
			processStartTicks: mapping.ProcessStartTicks,
		}
	}
	for key, thread := range shared.Ended {
		analysis.ended[attributionExecKey{
			threadID:          key.ThreadID,
			eventID:           key.EventID,
			osTID:             key.OSTID,
			threadStartTicks:  key.ThreadStartTicks,
			processStartTicks: key.ProcessStartTicks,
		}] = thread
	}
	return analysis
}

type attributionIntervalResult struct {
	report       model.AttributionIntervalReport
	attributions []attributionIntervalLink
}

type attributionIntervalLink struct {
	key        attributionExecKey
	threadID   uint64
	eventID    uint64
	templateID string
	cpuTimeNS  uint64
	cores      float64
}

func replayAttributionInterval(
	previous attributionRoundAnalysis,
	current attributionRoundAnalysis,
	requestedIntervalNS int64,
) attributionIntervalResult {
	report := model.AttributionIntervalReport{
		Sequence:     current.round.Sequence,
		StartAt:      previous.round.Post.CapturedAt.UTC(),
		EndAt:        current.round.Pre.CapturedAt.UTC(),
		Attributions: []model.ExecutionCPUAttribution{},
		Quality: mergeAttributionQuality(
			mergeAttributionQuality(newAttributionQuality(), previous.round.Post.Quality),
			current.round.Pre.Quality,
		),
	}
	result := attributionIntervalResult{report: report}
	if previous.round.Post.MonotonicNS < 0 ||
		current.round.Pre.MonotonicNS <= previous.round.Post.MonotonicNS {
		result.report.Quality.Status = model.QualityInvalid
		result.report.Quality.Flags = append(result.report.Quality.Flags, model.FlagMonotonicRegression)
		return result
	}
	intervalNS := current.round.Pre.MonotonicNS - previous.round.Post.MonotonicNS
	result.report.ActualIntervalNS = &intervalNS
	if requestedIntervalNS > 0 &&
		intervalNS > requestedIntervalNS &&
		intervalNS-requestedIntervalNS > requestedIntervalNS {
		gapNS := intervalNS - requestedIntervalNS
		result.report.Quality.GapNS = &gapNS
		result.report.Quality.Flags = append(result.report.Quality.Flags, model.FlagSamplingGap)
		markAttributionPartial(&result.report.Quality)
	}
	continuity := diagnosis.AnalyzeAttributionContinuity(
		previous.round,
		current.round,
	)
	if continuity.NoOSTID {
		result.report.Quality.Flags = append(
			result.report.Quality.Flags,
			model.AttributionFlagNoOSTID,
		)
		markAttributionPartial(&result.report.Quality)
	}
	if continuity.MappingDrift {
		result.report.Quality.Flags = append(
			result.report.Quality.Flags,
			model.AttributionFlagMappingDrift,
		)
		markAttributionPartial(&result.report.Quality)
	}
	activitiesComplete := !continuity.ActivitySnapshotMissing
	if !activitiesComplete {
		result.report.Quality.Flags = append(
			result.report.Quality.Flags,
			model.AttributionFlagActivitySnapshotMissing,
		)
		result.report.Quality = mergeAttributionQuality(
			result.report.Quality,
			previous.round.Activity.Quality,
		)
		result.report.Quality = mergeAttributionQuality(
			result.report.Quality,
			current.round.Activity.Quality,
		)
		markAttributionPartial(&result.report.Quality)
	}

	processContinuous := previous.round.Post.PID == current.round.Pre.PID &&
		previous.round.Post.ProcessStartTimeTicks != nil &&
		current.round.Pre.ProcessStartTimeTicks != nil &&
		*previous.round.Post.ProcessStartTimeTicks == *current.round.Pre.ProcessStartTimeTicks
	processCounterRegression := previous.round.Post.ProcessCPUTicks != nil &&
		current.round.Pre.ProcessCPUTicks != nil &&
		*current.round.Pre.ProcessCPUTicks < *previous.round.Post.ProcessCPUTicks
	if !processContinuous {
		if previous.round.Post.ProcessStartTimeTicks != nil &&
			current.round.Pre.ProcessStartTimeTicks != nil &&
			*previous.round.Post.ProcessStartTimeTicks != *current.round.Pre.ProcessStartTimeTicks {
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.FlagProcessRestarted,
			)
		} else if previous.round.Post.ProcessStartTimeTicks == nil ||
			current.round.Pre.ProcessStartTimeTicks == nil {
			result.report.Quality.Missing = append(
				result.report.Quality.Missing,
				model.ReasonTargetProcessUnavailable,
			)
		} else if previous.round.Post.PID != current.round.Pre.PID {
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.FlagProcessRestarted,
			)
		}
		markAttributionPartial(&result.report.Quality)
	}

	var processTotalNS *uint64
	if processContinuous &&
		!processCounterRegression &&
		previous.round.Post.ClockTicksPerSecond != nil &&
		current.round.Pre.ClockTicksPerSecond != nil &&
		*previous.round.Post.ClockTicksPerSecond == *current.round.Pre.ClockTicksPerSecond &&
		*previous.round.Post.ClockTicksPerSecond > 0 &&
		previous.round.Post.ProcessCPUTicks != nil &&
		current.round.Pre.ProcessCPUTicks != nil &&
		*current.round.Pre.ProcessCPUTicks >= *previous.round.Post.ProcessCPUTicks {
		clockTicks := *previous.round.Post.ClockTicksPerSecond
		deltaTicks := *current.round.Pre.ProcessCPUTicks - *previous.round.Post.ProcessCPUTicks
		if cpuNS, ok := attributionTicksToNanos(deltaTicks, clockTicks); ok {
			processTotalNS = &cpuNS
			cores := coresFromNS(cpuNS, intervalNS)
			result.report.ProcessTotalCPUTimeNS = &cpuNS
			result.report.ProcessTotalCores = &cores
			quantization := uint64(1_000_000_000) / clockTicks
			result.report.ProcessTotalQuantizationNS = &quantization
		}
	} else if processCounterRegression {
		result.report.Quality.Flags = append(result.report.Quality.Flags, model.FlagProcessCounterRegression)
		markAttributionPartial(&result.report.Quality)
	}

	sustainedNS := uint64(0)
	sustainedSet := false
	backgroundNS := uint64(0)
	backgroundSet := false
	collectorNS := uint64(0)
	collectorSet := false
	previousThreads := threadSnapshotMap(previous.round.Post.Threads)
	currentThreads := threadSnapshotMap(current.round.Pre.Threads)
	tids := make([]int, 0, len(previousThreads))
	for tid := range previousThreads {
		tids = append(tids, tid)
	}
	sort.Ints(tids)
	for _, tid := range tids {
		if !processContinuous || !activitiesComplete {
			break
		}
		before := previousThreads[tid]
		after, ok := currentThreads[tid]
		if !ok {
			continue
		}
		deltaNS, cpuStatus := diagnosis.CompareAttributionThreadCPU(before, after)
		switch cpuStatus {
		case diagnosis.AttributionThreadCPUIdentityChanged:
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.AttributionFlagThreadIdentityChanged,
			)
			markAttributionPartial(&result.report.Quality)
			continue
		case diagnosis.AttributionThreadCPUUnavailable:
			continue
		case diagnosis.AttributionThreadCPURegression:
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.AttributionFlagThreadCounterRegression,
			)
			markAttributionPartial(&result.report.Quality)
			continue
		}
		updateThreadQuantization(&result.report, before.QuantizationNS, after.QuantizationNS)
		previousMapping, hasPrevious := previous.mappings[tid]
		currentMapping, hasCurrent := current.mappings[tid]
		if !hasPrevious || !hasCurrent {
			continue
		}
		if previousMapping.status != model.MappingStatusConfirmed ||
			currentMapping.status != model.MappingStatusConfirmed {
			continue
		}
		threadContinuity, ok := continuity.Threads[tid]
		if !ok || !threadContinuity.Continuous {
			continue
		}
		if previousMapping.activity.Collector {
			collectorNS += deltaNS
			collectorSet = true
			continue
		}
		if previousMapping.activity.Type == model.ActivityThreadBackground {
			backgroundNS += deltaNS
			backgroundSet = true
			continue
		}
		if currentMapping.activity.Type != model.ActivityThreadForeground ||
			previousMapping.activity.Type != model.ActivityThreadForeground {
			continue
		}
		if previousMapping.nestedAmbiguity || currentMapping.nestedAmbiguity {
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.AttributionFlagNestedAmbiguity,
			)
			markAttributionPartial(&result.report.Quality)
			continue
		}
		if processCounterRegression {
			continue
		}
		if previousMapping.activeStatement == nil || currentMapping.activeStatement == nil {
			continue
		}
		if previousMapping.activeStatement.EventID != currentMapping.activeStatement.EventID {
			result.report.Quality.Flags = append(
				result.report.Quality.Flags,
				model.AttributionFlagEventChanged,
			)
			markAttributionPartial(&result.report.Quality)
			continue
		}
		cores := coresFromNS(deltaNS, intervalNS)
		key := confirmedKey(previousMapping.activity.ThreadID, previousMapping)
		result.attributions = append(result.attributions, attributionIntervalLink{
			key:        key,
			threadID:   previousMapping.activity.ThreadID,
			eventID:    previousMapping.activeStatement.EventID,
			templateID: currentMapping.activeStatement.TemplateID,
			cpuTimeNS:  deltaNS,
			cores:      cores,
		})
		sustainedNS += deltaNS
		sustainedSet = true
	}
	if result.report.ThreadQuantizationNS != nil {
		result.report.Quality.Flags = append(
			result.report.Quality.Flags,
			model.AttributionFlagThreadStatFallback,
		)
		markAttributionPartial(&result.report.Quality)
	}

	zero := uint64(0)
	result.report.SustainedCPUTimeNS = &zero
	result.report.BackgroundCPUTimeNS = &zero
	result.report.CollectorCPUTimeNS = &zero
	result.report.SustainedCores = pointerFloat(0)
	result.report.BackgroundCores = pointerFloat(0)
	result.report.CollectorCores = pointerFloat(0)
	if sustainedSet {
		result.report.SustainedCPUTimeNS = &sustainedNS
		cores := coresFromNS(sustainedNS, intervalNS)
		result.report.SustainedCores = &cores
	}
	if backgroundSet {
		result.report.BackgroundCPUTimeNS = &backgroundNS
		cores := coresFromNS(backgroundNS, intervalNS)
		result.report.BackgroundCores = &cores
	}
	if collectorSet {
		result.report.CollectorCPUTimeNS = &collectorNS
		cores := coresFromNS(collectorNS, intervalNS)
		result.report.CollectorCores = &cores
	}
	if processTotalNS != nil {
		knownNS := sustainedNS + backgroundNS + collectorNS
		if knownNS <= *processTotalNS {
			unattributedNS := *processTotalNS - knownNS
			result.report.UnattributedCPUTimeNS = &unattributedNS
			unattributedCores := coresFromNS(unattributedNS, intervalNS)
			result.report.UnattributedCores = &unattributedCores
			if *processTotalNS > 0 {
				ratio := float64(knownNS) / float64(*processTotalNS)
				result.report.ExplainedRatio = &ratio
			}
		} else {
			errorNS := knownNS - *processTotalNS
			errorCores := coresFromNS(errorNS, intervalNS)
			result.report.ReconciliationErrorNS = &errorNS
			result.report.ReconciliationErrorCores = &errorCores
			result.report.Quality.Flags = append(result.report.Quality.Flags, model.FlagAccountingMismatch)
			markAttributionPartial(&result.report.Quality)
		}
	}
	result.report.Quality.Flags = normalizeStrings(result.report.Quality.Flags)
	result.report.Quality.Missing = normalizeStrings(result.report.Quality.Missing)
	return result
}

func updateExecutionActive(
	execution *model.ExecutionAttributionReport,
	thread model.ActivityThread,
	mapping attributionMapping,
	capturedAt time.Time,
	elapsedNS *int64,
) {
	execution.Status = model.ExecutionStatusActive
	execution.LastObservedAt = capturedAt.UTC()
	execution.ObservedElapsedNS = cloneSigned(elapsedNS)
	execution.WaitState = thread.Wait.State
	execution.WaitEventTemplate = thread.Wait.EventTemplate
	if mapping.activeStatement != nil {
		execution.TemplateID = mapping.activeStatement.TemplateID
		execution.LockWaitNS = cloneAttributionUint64(mapping.activeStatement.LockWaitNS)
	}
}

func updateExecutionAttribution(
	execution *model.ExecutionAttributionReport,
	link attributionIntervalLink,
) {
	total := link.cpuTimeNS
	if execution.AttributedCPUTimeNS != nil {
		total += *execution.AttributedCPUTimeNS
	}
	execution.AttributedCPUTimeNS = &total
	execution.AttributionIntervals++
	cores := link.cores
	execution.LatestAttributedCores = &cores
	execution.TemplateID = link.templateID
}

func analysisQuality(round model.AttributionRound) model.AttributionQuality {
	quality := newAttributionQuality()
	for _, item := range []model.AttributionQuality{
		round.Pre.Quality,
		round.Activity.Quality,
		round.Post.Quality,
	} {
		quality = mergeAttributionQuality(quality, item)
	}
	return quality
}

func mergeAttributionQuality(
	base, added model.AttributionQuality,
) model.AttributionQuality {
	base.Flags = normalizeStrings(append(base.Flags, added.Flags...))
	base.Missing = normalizeStrings(append(base.Missing, added.Missing...))
	switch added.Status {
	case model.QualityInvalid:
		base.Status = model.QualityInvalid
	case model.QualityUnavailable:
		if base.Status != model.QualityInvalid {
			base.Status = model.QualityUnavailable
		}
	case model.QualityPartial:
		if base.Status == model.QualityOK || base.Status == "" {
			base.Status = model.QualityPartial
		}
	}
	if added.GapNS != nil && (base.GapNS == nil || *added.GapNS > *base.GapNS) {
		gap := *added.GapNS
		base.GapNS = &gap
	}
	return base
}

func newAttributionQuality() model.AttributionQuality {
	return model.AttributionQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
}

func markAttributionPartial(quality *model.AttributionQuality) {
	if quality.Status != model.QualityInvalid && quality.Status != model.QualityUnavailable {
		quality.Status = model.QualityPartial
	}
}

func threadSnapshotMap(
	threads []model.ThreadCPUSnapshot,
) map[int]model.ThreadCPUSnapshot {
	result := make(map[int]model.ThreadCPUSnapshot, len(threads))
	for _, thread := range threads {
		result[thread.TID] = thread
	}
	return result
}

func sortedActivityThreads(
	threads []model.ActivityThread,
) []model.ActivityThread {
	result := append([]model.ActivityThread{}, threads...)
	sort.Slice(result, func(i, j int) bool {
		return result[i].ThreadID < result[j].ThreadID
	})
	return result
}

func confirmedKey(
	threadID uint64,
	mapping attributionMapping,
) attributionExecKey {
	osTID := 0
	if mapping.activity.OSTID != nil {
		osTID = *mapping.activity.OSTID
	}
	start := uint64(0)
	if mapping.threadStartTicks != nil {
		start = *mapping.threadStartTicks
	}
	eventID := uint64(0)
	if mapping.activeStatement != nil {
		eventID = mapping.activeStatement.EventID
	}
	return attributionExecKey{
		threadID:          threadID,
		eventID:           eventID,
		osTID:             osTID,
		threadStartTicks:  start,
		processStartTicks: mapping.processStartTicks,
	}
}

func executionIdentifier(
	captureGeneration string,
	sequence uint64,
	threadID uint64,
	eventID uint64,
	mapping attributionMapping,
) string {
	start := uint64(0)
	if mapping.threadStartTicks != nil {
		start = *mapping.threadStartTicks
	}
	return fmt.Sprintf(
		"exec:%s:r%d:p%d:t%d:e%d:s%d",
		captureGeneration,
		sequence,
		mapping.processStartTicks,
		threadID,
		eventID,
		start,
	)
}

func unconfirmedExecutionIdentifier(
	captureGeneration string,
	sequence uint64,
	threadID uint64,
	eventID uint64,
) string {
	return fmt.Sprintf(
		"exec:%s:r%d:t%d:e%d:s0",
		captureGeneration,
		sequence,
		threadID,
		eventID,
	)
}

func attributionTicksToNanos(ticks, clockTicks uint64) (uint64, bool) {
	if clockTicks == 0 {
		return 0, false
	}
	seconds := ticks / clockTicks
	remainder := ticks % clockTicks
	if seconds > ^uint64(0)/1_000_000_000 {
		return 0, false
	}
	return seconds*1_000_000_000 + (remainder*1_000_000_000)/clockTicks, true
}

func coresFromNS(deltaNS uint64, intervalNS int64) float64 {
	return float64(deltaNS) / float64(intervalNS)
}

func cloneAttributionUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneSigned(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func pointerFloat(value float64) *float64 {
	return &value
}

func updateMaxQuantization(current **uint64, value uint64) {
	if value == 0 {
		return
	}
	if *current == nil || value > **current {
		copyValue := value
		*current = &copyValue
	}
}

func updateThreadQuantization(
	report *model.AttributionIntervalReport,
	groups ...*uint64,
) {
	for _, quantization := range groups {
		if quantization != nil {
			updateMaxQuantization(&report.ThreadQuantizationNS, *quantization)
		}
	}
}
