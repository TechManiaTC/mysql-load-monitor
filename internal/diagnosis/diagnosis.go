package diagnosis

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
)

type DiagnosisInput struct {
	Focus       *EventFocus
	Baseline    model.BaselineReplayReport
	Ranking     model.RankingReplayReport
	Attribution *model.AttributionReplayReport
	Source      *model.SourceReplayReport
	Timebase    DiagnosisTimebase
}

type DiagnosisTimebase struct {
	CPUIntervals    []DiagnosisTimeRange
	TemplateWindows []DiagnosisTimeRange
	Signals         []DiagnosisTimeRange
	Attribution     []DiagnosisTimeRange
	Sources         []DiagnosisTimeRange
	Branches        []DiagnosisBranchTiming
}

type DiagnosisTimeRange struct {
	ID          string
	StartMonoNS int64
	EndMonoNS   int64
}

type DiagnosisBranchTiming struct {
	BranchID        string
	StartedMonoNS   *int64
	ConfirmedMonoNS *int64
	EndedMonoNS     *int64
	RecoveredMonoNS *int64
}

func BuildDiagnosis(input DiagnosisInput) model.DiagnosisReplayReport {
	report := model.DiagnosisReplayReport{
		SchemaVersion:     model.DiagnosisSchemaVersion,
		RuleVersion:       model.DiagnosisRuleVersion,
		InstanceID:        input.Baseline.InstanceID,
		CaptureGeneration: input.Baseline.CaptureGeneration,
		Events:            []model.DiagnosisEventAssessment{},
		Assessments:       []model.DiagnosisAssessment{},
	}
	branchesByID := make(map[string]model.BaselineBranch, len(input.Baseline.Branches))
	for _, branch := range input.Baseline.Branches {
		branchesByID[branch.ID] = branch
	}
	for _, event := range input.Baseline.Events {
		assessment := model.DiagnosisEventAssessment{
			EventID:           event.ID,
			State:             event.State,
			StartedAt:         event.StartedAt.UTC(),
			ConfirmedAt:       event.ConfirmedAt.UTC(),
			RecoveredAt:       cloneDiagnosisTime(event.RecoveredAt),
			BranchIDs:         append([]string{}, event.BranchIDs...),
			SignalSnapshotIDs: []string{},
			AssessmentIDs:     []string{},
			Evidence: model.DiagnosisEvidenceSet{
				Facts:           []model.DiagnosisEvidenceItem{},
				Inferences:      []model.DiagnosisEvidenceItem{},
				Counterevidence: []model.DiagnosisEvidenceItem{},
				Missing:         []string{},
			},
		}
		hasCPU := false
		hasLock := false
		hasConnection := false
		hasIO := false
		for _, branchID := range event.BranchIDs {
			branch, ok := branchesByID[branchID]
			if !ok {
				continue
			}
			switch branch.Kind {
			case model.BaselineBranchCPU:
				hasCPU = true
			case model.BaselineBranchLock:
				hasLock = true
			case model.BaselineBranchConnection:
				hasConnection = true
			case model.BaselineBranchIO:
				hasIO = true
			}
			assessment.Evidence.Missing = appendUniqueDiagnosisString(
				assessment.Evidence.Missing,
				branch.Missing...,
			)
			for _, item := range branch.Evidence {
				appendDiagnosisBaselineEvidence(
					&assessment.Evidence,
					event.ID,
					branchID,
					item,
				)
			}
		}
		if !hasCPU && hasLock {
			assessment.Evidence.Facts = append(
				assessment.Evidence.Facts,
				model.DiagnosisEvidenceItem{
					Code:    model.DiagnosisFactLockEventIndependentOfCPU,
					EventID: event.ID,
				},
			)
		}
		if !hasCPU && hasConnection {
			assessment.Evidence.Facts = append(
				assessment.Evidence.Facts,
				model.DiagnosisEvidenceItem{
					Code:    model.DiagnosisFactConnectionEventIndependentOfCPU,
					EventID: event.ID,
				},
			)
		}
		if !hasCPU && hasIO {
			assessment.Evidence.Facts = append(
				assessment.Evidence.Facts,
				model.DiagnosisEvidenceItem{
					Code:    model.DiagnosisFactIOEventIndependentOfCPU,
					EventID: event.ID,
				},
			)
		}
		assessment.IndependentOfCPU = !hasCPU &&
			(hasLock || hasConnection || hasIO)
		linkDiagnosisEventSignals(input, event, &assessment)
		report.Events = append(report.Events, assessment)
	}
	buildDiagnosisCPUAssessments(input, &report)
	buildDiagnosisNewWorkAssessments(input, &report)
	applyDiagnosisRecoveryRecompute(input, &report)
	applyDiagnosisCPUTimeCounterevidence(input, &report)
	applyDiagnosisCoMovementCounterevidence(input, &report)
	for i := range report.Assessments {
		a := &report.Assessments[i]
		if a.Role == model.DiagnosisRolePressureSource && a.Confidence == model.DiagnosisConfidenceUnknown {
			a.Role = model.DiagnosisRoleUnknown
		}
	}
	buildDiagnosisAffectedAssessments(input, &report)
	attachDiagnosisSources(&report, input.Source)
	return report
}

func appendDiagnosisBaselineEvidence(
	evidence *model.DiagnosisEvidenceSet,
	eventID string,
	branchID string,
	item model.BaselineEvidenceItem,
) {
	evidence.Missing = appendUniqueDiagnosisString(
		evidence.Missing,
		item.Missing...,
	)
	converted := model.DiagnosisEvidenceItem{
		Code:     item.Code,
		Metric:   item.Metric,
		Value:    cloneDiagnosisFloat(item.Observed),
		EventID:  eventID,
		BranchID: branchID,
		Template: diagnosisBaselineEvidenceTemplate(item.Template),
	}
	switch item.Role {
	case "fact":
		evidence.Facts = append(evidence.Facts, converted)
	case "inference":
		evidence.Inferences = append(evidence.Inferences, converted)
	case "counterevidence":
		evidence.Counterevidence = append(
			evidence.Counterevidence,
			converted,
		)
	}
}

func diagnosisBaselineEvidenceTemplate(
	identity *model.BaselineTemplateIdentity,
) *model.RankingTemplateIdentity {
	if identity == nil {
		return nil
	}
	digest := identity.Digest
	return &model.RankingTemplateIdentity{
		Scope:          identity.Scope,
		Database:       cloneRankingString(identity.Database),
		Digest:         &digest,
		Template:       cloneRankingString(identity.Template),
		TemplateStatus: identity.TemplateStatus,
	}
}

func linkDiagnosisEventSignals(
	input DiagnosisInput,
	event model.BaselineEvent,
	assessment *model.DiagnosisEventAssessment,
) {
	eventRange, ok := diagnosisEventMonoRange(input, event)
	if !ok {
		return
	}
	for _, snapshot := range input.Baseline.SignalSnapshots {
		signalRange, ok := diagnosisRangeByID(
			input.Timebase.Signals,
			snapshot.ID,
		)
		if !ok && snapshot.Signal.MonotonicNS >= 0 {
			signalRange = diagnosisPointRange(
				snapshot.Signal.MonotonicNS,
			)
			ok = true
		}
		if !ok || !diagnosisTimeRangesIntersect(signalRange, eventRange) {
			continue
		}
		assessment.SignalSnapshotIDs = appendUniqueDiagnosisString(
			assessment.SignalSnapshotIDs,
			snapshot.ID,
		)
		for _, code := range snapshot.Signal.Evidence.Facts {
			appendDiagnosisEventEvidence(
				&assessment.Evidence.Facts,
				model.DiagnosisEvidenceItem{Code: code, EventID: event.ID},
			)
		}
		for _, code := range snapshot.Signal.Evidence.Inferences {
			appendDiagnosisEventEvidence(
				&assessment.Evidence.Inferences,
				model.DiagnosisEvidenceItem{Code: code, EventID: event.ID},
			)
		}
		for _, code := range snapshot.Signal.Evidence.Counterevidence {
			appendDiagnosisEventEvidence(
				&assessment.Evidence.Counterevidence,
				model.DiagnosisEvidenceItem{Code: code, EventID: event.ID},
			)
		}
		assessment.Evidence.Missing = appendUniqueDiagnosisString(
			assessment.Evidence.Missing,
			snapshot.Signal.Evidence.Missing...,
		)
		assessment.Evidence.Missing = appendUniqueDiagnosisString(
			assessment.Evidence.Missing,
			snapshot.Signal.Quality.Missing...,
		)
	}
}

func diagnosisEventMonoRange(
	input DiagnosisInput,
	event model.BaselineEvent,
) (DiagnosisTimeRange, bool) {
	var start, end int64
	found := false
	for _, branchID := range event.BranchIDs {
		timing, ok := diagnosisBranchTimingByID(
			input.Timebase.Branches,
			branchID,
		)
		if !ok {
			continue
		}
		for _, value := range []*int64{
			timing.StartedMonoNS,
			timing.ConfirmedMonoNS,
			timing.EndedMonoNS,
			timing.RecoveredMonoNS,
		} {
			if value == nil || *value < 0 {
				continue
			}
			if !found {
				start = *value
				end = *value
				found = true
				continue
			}
			if *value < start {
				start = *value
			}
			if *value > end {
				end = *value
			}
		}
	}
	if !found {
		return DiagnosisTimeRange{}, false
	}
	if event.State == model.BaselineEventActive &&
		event.RecoveredAt == nil {
		if latest, ok := diagnosisLatestEvidenceMono(input); ok &&
			latest > end {
			end = latest
		}
	}
	return DiagnosisTimeRange{StartMonoNS: start, EndMonoNS: end}, true
}

func diagnosisLatestEvidenceMono(input DiagnosisInput) (int64, bool) {
	latest := int64(-1)
	found := false
	add := func(value int64) {
		if value < 0 {
			return
		}
		if !found || value > latest {
			latest = value
			found = true
		}
	}
	addRanges := func(values []DiagnosisTimeRange) {
		for _, value := range values {
			if value.StartMonoNS < 0 ||
				value.EndMonoNS < value.StartMonoNS {
				continue
			}
			add(value.EndMonoNS)
		}
	}
	addRanges(input.Timebase.CPUIntervals)
	addRanges(input.Timebase.TemplateWindows)
	addRanges(input.Timebase.Signals)
	addRanges(input.Timebase.Attribution)
	addRanges(input.Timebase.Sources)
	for _, branch := range input.Timebase.Branches {
		for _, value := range []*int64{
			branch.StartedMonoNS,
			branch.ConfirmedMonoNS,
			branch.EndedMonoNS,
			branch.RecoveredMonoNS,
		} {
			if value != nil {
				add(*value)
			}
		}
	}
	for _, snapshot := range input.Baseline.SignalSnapshots {
		add(snapshot.Signal.MonotonicNS)
	}
	if input.Attribution != nil {
		for _, round := range input.Attribution.Rounds {
			add(round.MonotonicNS)
		}
	}
	return latest, found
}

func diagnosisTimeRangesIntersect(
	left DiagnosisTimeRange,
	right DiagnosisTimeRange,
) bool {
	return diagnosisRangesOverlapOrPoint(left, right) ||
		diagnosisRangesOverlapOrPoint(right, left)
}

func appendDiagnosisEventEvidence(
	values *[]model.DiagnosisEvidenceItem,
	item model.DiagnosisEvidenceItem,
) {
	for _, existing := range *values {
		if existing.Code == item.Code {
			return
		}
	}
	*values = append(*values, item)
}

func buildDiagnosisNewWorkAssessments(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	for _, candidate := range input.Ranking.NewWork.Candidates {
		evidence := newDiagnosisEvidenceSet()
		firstWindowID := ""
		if candidate.FirstAnomalyWindow != nil {
			firstWindowID = candidate.FirstAnomalyWindow.ID
		}
		for _, dimension := range candidate.Dimensions {
			value := cloneDiagnosisFloat(dimension.PositiveIncrement)
			if value == nil && dimension.CurrentRate > 0 {
				value = cloneDiagnosisFloat(&dimension.CurrentRate)
			}
			evidence.Facts = append(
				evidence.Facts,
				model.DiagnosisEvidenceItem{
					Code:     model.DiagnosisFactWorkloadGrowth,
					Metric:   dimension.Metric,
					Value:    value,
					WindowID: firstWindowID,
				},
			)
		}
		if len(candidate.Dimensions) == 0 && candidate.CurrentValue != nil {
			evidence.Facts = append(
				evidence.Facts,
				model.DiagnosisEvidenceItem{
					Code:     model.DiagnosisFactWorkloadGrowth,
					Metric:   candidate.Metric,
					Value:    cloneDiagnosisFloat(candidate.CurrentValue),
					WindowID: firstWindowID,
				},
			)
		}
		copyRankingEvidence(&evidence, candidate.Evidence)
		confidence := normalizeDiagnosisConfidence(candidate.EvidenceLevel)
		primaryMetric, primaryValue := diagnosisPrimaryWorkload(
			candidate,
		)
		reasons := append([]string{}, candidate.ReasonCodes...)
		reasons = appendDiagnosisUnique(
			reasons,
			model.DiagnosisReasonWorkloadGrowthCandidate,
		)
		if firstWindowID == "" {
			confidence = model.DiagnosisConfidenceUnknown
			evidence.Missing = appendUniqueDiagnosisString(
				evidence.Missing,
				model.DiagnosisReasonPriorValueUnavailable,
			)
			reasons = appendDiagnosisUnique(
				reasons,
				model.DiagnosisReasonPriorValueUnavailable,
			)
		}
		if firstWindowID != "" {
			windowRange, hasRange := diagnosisRangeByID(
				input.Timebase.TemplateWindows,
				firstWindowID,
			)
			if !hasRange {
				evidence.Missing = appendUniqueDiagnosisString(
					evidence.Missing,
					model.DiagnosisReasonTemporalOrderUnavailable,
				)
				reasons = appendDiagnosisUnique(
					reasons,
					model.DiagnosisReasonTemporalOrderUnavailable,
				)
			}
			earlier, overlap := diagnosisEarlierOverload(
				input,
				windowRange,
				hasRange,
			)
			if hasRange && earlier && !overlap {
				evidence.Inferences = append(
					evidence.Inferences,
					model.DiagnosisEvidenceItem{
						Code:     model.DiagnosisInferenceAfterExistingOverload,
						WindowID: firstWindowID,
					},
				)
				reasons = appendDiagnosisUnique(
					reasons,
					model.DiagnosisReasonPostOverloadAmplifier,
				)
				removePressureSourceAssessments(report, candidate.Template)
				assessment := diagnosisRankingAssessment(
					len(report.Assessments)+1,
					candidate,
					model.DiagnosisRoleAmplifier,
					amplifierConfidence(confidence),
					primaryMetric,
					primaryValue,
					evidence,
					reasons,
				)
				report.Assessments = append(report.Assessments, assessment)
				continue
			}
			if overlap {
				evidence.Missing = appendUniqueDiagnosisString(
					evidence.Missing,
					model.DiagnosisReasonTemporalOrderOverlap,
				)
			}
		}
		if confidence == model.DiagnosisConfidenceLow &&
			!lowConfidencePressureEvidenceSufficient(candidate) {
			confidence = model.DiagnosisConfidenceUnknown
			evidence.Missing = appendUniqueDiagnosisString(evidence.Missing, model.RankingReasonBusySupportInsufficient)
			reasons = appendDiagnosisUnique(reasons, model.RankingReasonBusySupportInsufficient)
		}
		role := model.DiagnosisRolePressureSource
		if confidence == model.DiagnosisConfidenceUnknown ||
			candidate.Tied {
			role = model.DiagnosisRoleUnknown
		}
		if candidate.Tied {
			confidence = model.DiagnosisConfidenceUnknown
		}
		report.Assessments = append(
			report.Assessments,
			diagnosisRankingAssessment(
				len(report.Assessments)+1,
				candidate,
				role,
				confidence,
				primaryMetric,
				primaryValue,
				evidence,
				reasons,
			),
		)
	}
	applyDiagnosisIndistinguishability(input, report)
}

func lowConfidencePressureEvidenceSufficient(
	candidate model.RankingCandidate,
) bool {
	for _, reason := range candidate.ReasonCodes {
		if reason == rankingReasonBusyThreadSupportConfirmed {
			return true
		}
	}
	for _, dimension := range candidate.Dimensions {
		if dimension.Metric != model.RankingMetricCompletions ||
			!dimension.Significant {
			continue
		}
		if dimension.PositiveIncrement != nil &&
			*dimension.PositiveIncrement > 0 {
			return true
		}
		if dimension.PositiveIncrement == nil &&
			dimension.CurrentRate > 0 {
			return true
		}
	}
	return false
}

func diagnosisPrimaryWorkload(
	candidate model.RankingCandidate,
) (string, *float64) {
	if len(candidate.Dimensions) > 0 {
		primary := candidate.Dimensions[0]
		for _, dimension := range candidate.Dimensions[1:] {
			if dimension.PositiveIncrementShare != nil &&
				(primary.PositiveIncrementShare == nil ||
					*dimension.PositiveIncrementShare >
						*primary.PositiveIncrementShare) {
				primary = dimension
			}
		}
		if primary.PositiveIncrement != nil {
			return primary.Metric, cloneDiagnosisFloat(primary.PositiveIncrement)
		}
		if primary.CurrentRate > 0 {
			value := primary.CurrentRate
			return primary.Metric, &value
		}
		return primary.Metric, nil
	}
	return candidate.Metric, cloneDiagnosisFloat(candidate.CurrentValue)
}

func diagnosisRankingAssessment(
	index int,
	candidate model.RankingCandidate,
	role string,
	confidence string,
	metric string,
	value *float64,
	evidence model.DiagnosisEvidenceSet,
	reasons []string,
) model.DiagnosisAssessment {
	assessment := model.DiagnosisAssessment{
		ID:                      diagnosisAssessmentID(index),
		Template:                candidate.Template,
		Role:                    role,
		Confidence:              confidence,
		Metric:                  metric,
		Value:                   value,
		Rank:                    candidate.Rank,
		InTopThree:              candidate.InTopThree,
		Tied:                    candidate.Tied,
		TieGroup:                candidate.TieGroup,
		TieSize:                 candidate.TieSize,
		CrossesTopThreeBoundary: candidate.CrossesTopThreeBoundary,
		Evidence:                evidence,
		ReasonCodes:             reasons,
	}
	return assessment
}

type diagnosisNewWorkFingerprint struct {
	FirstWindow       *model.RankingWindowReference
	FirstWindowRange  *DiagnosisTimeRange
	Metric            string
	CurrentValue      *float64
	EvidenceLevel     string
	Dimensions        []model.RankingWorkloadDimension
	BusyThreadSeconds *uint64
	BusyThreadSupport *model.RankingBusyThreadSupport
	Evidence          model.RankingEvidenceSet
}

func applyDiagnosisIndistinguishability(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	groups := map[string][]int{}
	order := []string{}
	for _, candidate := range input.Ranking.NewWork.Candidates {
		index, ok := diagnosisNewWorkAssessmentIndex(
			*report,
			candidate.Template,
		)
		if !ok {
			continue
		}
		assessment := report.Assessments[index]
		if assessment.Role == model.DiagnosisRoleAmplifier ||
			diagnosisHasDirectCPUAssessment(*report, candidate.Template) {
			continue
		}
		fingerprint, ok := diagnosisNewWorkFingerprintJSON(
			candidate,
			input.Timebase,
		)
		if !ok {
			continue
		}
		if _, exists := groups[fingerprint]; !exists {
			order = append(order, fingerprint)
		}
		groups[fingerprint] = append(groups[fingerprint], index)
	}
	tieGroupNumber := 0
	for _, fingerprint := range order {
		indices := groups[fingerprint]
		if len(indices) < 2 {
			continue
		}
		tieGroupNumber++
		tieGroup := "tie-" + strconv.Itoa(tieGroupNumber)
		for _, index := range indices {
			assessment := &report.Assessments[index]
			assessment.Role = model.DiagnosisRoleUnknown
			assessment.Confidence = model.DiagnosisConfidenceUnknown
			assessment.Tied = true
			assessment.TieGroup = tieGroup
			assessment.TieSize = len(indices)
			assessment.Evidence.Missing = appendUniqueDiagnosisString(
				assessment.Evidence.Missing,
				model.DiagnosisReasonIndistinguishable,
			)
			assessment.ReasonCodes = appendDiagnosisUnique(
				assessment.ReasonCodes,
				model.DiagnosisReasonIndistinguishable,
			)
		}
	}
}

func diagnosisNewWorkAssessmentIndex(
	report model.DiagnosisReplayReport,
	identity model.RankingTemplateIdentity,
) (int, bool) {
	key := diagnosisTemplateIdentityKey(identity)
	for index := len(report.Assessments) - 1; index >= 0; index-- {
		assessment := report.Assessments[index]
		if diagnosisTemplateIdentityKey(assessment.Template) != key {
			continue
		}
		if assessment.Role == model.DiagnosisRolePressureSource ||
			assessment.Role == model.DiagnosisRoleUnknown ||
			assessment.Role == model.DiagnosisRoleAmplifier {
			return index, true
		}
	}
	return -1, false
}

func diagnosisHasDirectCPUAssessment(
	report model.DiagnosisReplayReport,
	identity model.RankingTemplateIdentity,
) bool {
	key := diagnosisTemplateIdentityKey(identity)
	for _, assessment := range report.Assessments {
		if diagnosisTemplateIdentityKey(assessment.Template) != key ||
			assessment.Role != model.DiagnosisRolePressureSource ||
			assessment.Metric != model.RankingMetricCPUCores {
			continue
		}
		for _, fact := range assessment.Evidence.Facts {
			if fact.Code == model.DiagnosisFactSustainedExecutionCPU ||
				fact.Code == model.DiagnosisFactDirectExecutionCPU {
				return true
			}
		}
	}
	return false
}

func diagnosisNewWorkFingerprintJSON(
	candidate model.RankingCandidate,
	timebase DiagnosisTimebase,
) (string, bool) {
	var windowRange *DiagnosisTimeRange
	if candidate.FirstAnomalyWindow != nil {
		if value, ok := diagnosisRangeByID(
			timebase.TemplateWindows,
			candidate.FirstAnomalyWindow.ID,
		); ok {
			copyValue := value
			windowRange = &copyValue
		}
	}
	payload := diagnosisNewWorkFingerprint{
		FirstWindow:       candidate.FirstAnomalyWindow,
		FirstWindowRange:  windowRange,
		Metric:            candidate.Metric,
		CurrentValue:      candidate.CurrentValue,
		EvidenceLevel:     candidate.EvidenceLevel,
		Dimensions:        candidate.Dimensions,
		BusyThreadSeconds: candidate.BusyThreadSeconds,
		BusyThreadSupport: candidate.BusyThreadSupport,
		Evidence:          candidate.Evidence,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", false
	}
	return string(encoded), true
}

func applyDiagnosisRecoveryRecompute(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	recoveries := diagnosisRecoveredEvents(input)
	candidatesByKey := make(
		map[string]model.RankingCandidate,
		len(input.Ranking.NewWork.Candidates),
	)
	for _, candidate := range input.Ranking.NewWork.Candidates {
		key := diagnosisTemplateIdentityKey(candidate.Template)
		candidatesByKey[key] = candidate
	}
	for index := range report.Assessments {
		assessment := &report.Assessments[index]
		if assessment.Role != model.DiagnosisRolePressureSource {
			continue
		}
		key := diagnosisTemplateIdentityKey(assessment.Template)
		candidate, ok := candidatesByKey[key]
		if !ok || candidate.FirstAnomalyWindow == nil ||
			len(candidate.Dimensions) == 0 ||
			diagnosisHasDirectCPUAssessment(*report, assessment.Template) {
			continue
		}
		metric, ok := diagnosisWorkloadMetric(candidate.Dimensions[0].Metric)
		if !ok {
			continue
		}
		anomalyWindow, ok := diagnosisTemplateWindow(
			input.Baseline,
			candidate.FirstAnomalyWindow.ID,
		)
		if !ok || anomalyWindow.BaselineID == nil {
			continue
		}
		snapshot, ok := rankingSnapshot(
			input.Baseline,
			*anomalyWindow.BaselineID,
		)
		if !ok || !snapshot.TemplateReady {
			continue
		}
		baselineSeries, ok := rankingBaselineSeries(
			snapshot,
			diagnosisDeltaForIdentity(
				anomalyWindow,
				candidate.Template,
			),
			metric,
		)
		if !ok {
			continue
		}
		explicitEvents := diagnosisCandidateExplicitEvents(
			input.Baseline,
			candidate,
		)
		if len(recoveries) == 0 && len(explicitEvents) == 0 {
			continue
		}
		recovered, ok := diagnosisCandidateRecoveredEvent(
			input,
			candidate,
			recoveries,
			explicitEvents,
		)
		if !ok || recovered.RecoveredMonoNS == nil {
			assessment.Evidence.Missing = appendUniqueDiagnosisString(
				assessment.Evidence.Missing,
				model.DiagnosisReasonRecoveryAssociation,
			)
			assessment.ReasonCodes = appendDiagnosisUnique(
				assessment.ReasonCodes,
				model.DiagnosisReasonRecoveryAssociation,
			)
			continue
		}
		recoveryWindow, recoveryDelta, recoveryValue, ok :=
			diagnosisRecoveryObservation(
				input,
				candidate.Template,
				metric,
				*recovered.RecoveredMonoNS,
			)
		if !ok {
			continue
		}
		growth := EvaluateSignificantGrowth(
			recoveryValue,
			baselineSeries,
			metric.Minimum,
		)
		if growth.Triggered {
			value := recoveryValue
			assessment.Evidence.Counterevidence = append(
				assessment.Evidence.Counterevidence,
				model.DiagnosisEvidenceItem{
					Code:     model.DiagnosisCounterevidenceRecoveryWorkloadHigh,
					Metric:   metric.Metric,
					Value:    &value,
					WindowID: recoveryWindow.ID,
				},
			)
			assessment.ReasonCodes = appendDiagnosisUnique(
				assessment.ReasonCodes,
				model.DiagnosisReasonRecoveryWorkloadHigh,
			)
			assessment.Confidence = downgradeDiagnosisConfidence(
				assessment.Confidence,
			)
			continue
		}
		_ = recoveryDelta
		value := recoveryValue
		assessment.Evidence.Facts = append(
			assessment.Evidence.Facts,
			model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactRecoveryWorkloadReturned,
				Metric:   metric.Metric,
				Value:    &value,
				WindowID: recoveryWindow.ID,
			},
		)
		assessment.Evidence.Inferences = append(
			assessment.Evidence.Inferences,
			model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisInferenceRecoveryWorkloadFollowed,
				Metric:   metric.Metric,
				Value:    &value,
				WindowID: recoveryWindow.ID,
			},
		)
		assessment.ReasonCodes = appendDiagnosisUnique(
			assessment.ReasonCodes,
			model.DiagnosisReasonRecoveryWorkloadFell,
		)
		assessment.Confidence = strengthenDiagnosisConfidence(
			assessment.Confidence,
		)
	}
}

type diagnosisRecoveredEvent struct {
	EventID         string
	RecoveredMonoNS *int64
}

func diagnosisRecoveredEvents(input DiagnosisInput) []diagnosisRecoveredEvent {
	result := []diagnosisRecoveredEvent{}
	for _, event := range input.Baseline.Events {
		if event.State != model.BaselineEventRecovered ||
			event.RecoveredAt == nil {
			continue
		}
		var recoveredMono *int64
		if value, ok := diagnosisEventRecoveredMono(input, event); ok {
			copyValue := value
			recoveredMono = &copyValue
		}
		result = append(result, diagnosisRecoveredEvent{
			EventID:         event.ID,
			RecoveredMonoNS: recoveredMono,
		})
	}
	return result
}

func diagnosisCandidateExplicitEvents(
	report model.BaselineReplayReport,
	candidate model.RankingCandidate,
) []model.BaselineEvent {
	matches := []model.BaselineEvent{}
	for _, event := range report.Events {
		if diagnosisCandidateMatchesEventTemplate(
			report,
			event,
			candidate,
		) {
			matches = append(matches, event)
		}
	}
	return matches
}

func diagnosisEventRecoveredMono(
	input DiagnosisInput,
	event model.BaselineEvent,
) (int64, bool) {
	if len(event.BranchIDs) == 0 {
		return 0, false
	}
	branchesByID := make(
		map[string]model.BaselineBranch,
		len(input.Baseline.Branches),
	)
	for _, branch := range input.Baseline.Branches {
		branchesByID[branch.ID] = branch
	}
	var recoveredMono *int64
	for _, branchID := range event.BranchIDs {
		if branch, ok := branchesByID[branchID]; ok {
			if branch.EventID != nil && *branch.EventID != event.ID {
				return 0, false
			}
			if branch.ObservationID != "" &&
				len(event.ObservationIDs) > 0 &&
				!diagnosisContainsString(event.ObservationIDs, branch.ObservationID) {
				return 0, false
			}
		}
		timing, ok := diagnosisBranchTimingByID(
			input.Timebase.Branches,
			branchID,
		)
		if !ok ||
			timing.RecoveredMonoNS == nil ||
			*timing.RecoveredMonoNS < 0 {
			return 0, false
		}
		if recoveredMono == nil || *timing.RecoveredMonoNS > *recoveredMono {
			recoveredMono = timing.RecoveredMonoNS
		}
	}
	if recoveredMono == nil {
		return 0, false
	}
	return *recoveredMono, true
}

func diagnosisCandidateRecoveredEvent(
	input DiagnosisInput,
	candidate model.RankingCandidate,
	recoveries []diagnosisRecoveredEvent,
	explicitEvents []model.BaselineEvent,
) (diagnosisRecoveredEvent, bool) {
	if candidate.FirstAnomalyWindow == nil {
		return diagnosisRecoveredEvent{}, false
	}
	if len(explicitEvents) > 0 {
		if len(explicitEvents) != 1 {
			return diagnosisRecoveredEvent{}, false
		}
		event := explicitEvents[0]
		if event.State != model.BaselineEventRecovered ||
			event.RecoveredAt == nil {
			return diagnosisRecoveredEvent{}, false
		}
		for _, recovered := range recoveries {
			if recovered.EventID == event.ID {
				return recovered, true
			}
		}
		return diagnosisRecoveredEvent{}, false
	}
	candidateRange, hasCandidateRange := diagnosisRangeByID(
		input.Timebase.TemplateWindows,
		candidate.FirstAnomalyWindow.ID,
	)
	if !hasCandidateRange {
		return diagnosisRecoveredEvent{}, false
	}
	timeMatches := []int{}
	for index, recovered := range recoveries {
		event, ok := diagnosisBaselineEventByID(
			input.Baseline,
			recovered.EventID,
		)
		if !ok {
			continue
		}
		eventRange, hasEventRange := diagnosisEventMonoRange(input, event)
		rangeMatches := hasCandidateRange &&
			hasEventRange &&
			diagnosisTimeRangesIntersect(candidateRange, eventRange)
		if rangeMatches {
			timeMatches = append(timeMatches, index)
		}
	}
	if len(timeMatches) != 1 {
		return diagnosisRecoveredEvent{}, false
	}
	return recoveries[timeMatches[0]], true
}

func diagnosisBaselineEventByID(
	report model.BaselineReplayReport,
	id string,
) (model.BaselineEvent, bool) {
	for _, event := range report.Events {
		if event.ID == id {
			return event, true
		}
	}
	return model.BaselineEvent{}, false
}

func diagnosisCandidateMatchesEventTemplate(
	report model.BaselineReplayReport,
	event model.BaselineEvent,
	candidate model.RankingCandidate,
) bool {
	branchesByID := map[string]model.BaselineBranch{}
	for _, branch := range report.Branches {
		branchesByID[branch.ID] = branch
	}
	for _, branchID := range event.BranchIDs {
		branch, ok := branchesByID[branchID]
		if !ok {
			continue
		}
		for _, item := range branch.Evidence {
			if item.Template == nil ||
				!diagnosisBaselineTemplateMatchesRanking(
					*item.Template,
					candidate.Template,
				) {
				continue
			}
			return true
		}
	}
	return false
}

func diagnosisBaselineTemplateMatchesRanking(
	baseline model.BaselineTemplateIdentity,
	ranking model.RankingTemplateIdentity,
) bool {
	if ranking.Digest == nil ||
		baseline.Scope != ranking.Scope ||
		baseline.Digest != *ranking.Digest {
		return false
	}
	if baseline.Database == nil || ranking.Database == nil {
		return baseline.Database == nil && ranking.Database == nil
	}
	return *baseline.Database == *ranking.Database
}

func diagnosisWorkloadMetric(
	name string,
) (WorkloadDimensionDefinition, bool) {
	for _, metric := range WorkloadDimensions() {
		if metric.Metric == name {
			return metric, true
		}
	}
	return WorkloadDimensionDefinition{}, false
}

func diagnosisTemplateWindow(
	report model.BaselineReplayReport,
	id string,
) (model.BaselineTemplateWindow, bool) {
	for _, window := range report.TemplateWindows {
		if window.ID == id {
			return window, true
		}
	}
	return model.BaselineTemplateWindow{}, false
}

func diagnosisDeltaForIdentity(
	window model.BaselineTemplateWindow,
	identity model.RankingTemplateIdentity,
) model.DigestTemplateDelta {
	for _, delta := range window.Templates {
		if rankingDeltaMatchesIdentity(delta, identity) {
			return delta
		}
	}
	return model.DigestTemplateDelta{}
}

func diagnosisRecoveryObservation(
	input DiagnosisInput,
	identity model.RankingTemplateIdentity,
	metric WorkloadDimensionDefinition,
	recoveredMonoNS int64,
) (
	model.BaselineTemplateWindow,
	model.DigestTemplateDelta,
	float64,
	bool,
) {
	var selectedWindow model.BaselineTemplateWindow
	var selectedDelta model.DigestTemplateDelta
	selectedValue := 0.0
	selectedStart := int64(0)
	selected := false
	for _, window := range input.Baseline.TemplateWindows {
		if !diagnosisRecoveryWindowValid(window) {
			continue
		}
		windowRange, ok := diagnosisRangeByID(
			input.Timebase.TemplateWindows,
			window.ID,
		)
		if !ok || windowRange.StartMonoNS < recoveredMonoNS {
			continue
		}
		delta := diagnosisDeltaForIdentity(window, identity)
		if delta.Delta == nil || delta.Metrics == nil {
			continue
		}
		if selected &&
			windowRange.StartMonoNS >= selectedStart {
			continue
		}
		selectedWindow = window
		selectedDelta = delta
		selectedValue = metric.CurrentRate(*delta.Metrics)
		selectedStart = windowRange.StartMonoNS
		selected = true
	}
	if !selected {
		return model.BaselineTemplateWindow{}, model.DigestTemplateDelta{}, 0, false
	}
	return selectedWindow, selectedDelta, selectedValue, true
}

func diagnosisRecoveryWindowValid(
	window model.BaselineTemplateWindow,
) bool {
	if !window.Comparable ||
		window.Quality.Status != model.QualityOK ||
		len(window.Quality.Flags) != 0 ||
		len(window.Quality.Missing) != 0 ||
		window.Quality.GapNS != nil ||
		window.ActualDurationNS <= 0 {
		return false
	}
	return true
}

func diagnosisContainsString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func strengthenDiagnosisConfidence(value string) string {
	switch value {
	case model.DiagnosisConfidenceLow:
		return model.DiagnosisConfidenceMedium
	case model.DiagnosisConfidenceUnknown:
		return model.DiagnosisConfidenceUnknown
	default:
		return value
	}
}

func downgradeDiagnosisConfidence(value string) string {
	switch value {
	case model.DiagnosisConfidenceHigh:
		return model.DiagnosisConfidenceMedium
	case model.DiagnosisConfidenceMedium:
		return model.DiagnosisConfidenceLow
	case model.DiagnosisConfidenceLow:
		return model.DiagnosisConfidenceUnknown
	default:
		return value
	}
}

func applyDiagnosisCPUTimeCounterevidence(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	cpuPressureRanges := []DiagnosisTimeRange{}
	for _, interval := range input.Baseline.CPUIntervals {
		if !interval.Triggered {
			continue
		}
		timeRange, ok := diagnosisRangeByID(
			input.Timebase.CPUIntervals,
			interval.ID,
		)
		if ok {
			cpuPressureRanges = append(cpuPressureRanges, timeRange)
		}
	}
	if len(cpuPressureRanges) == 0 {
		return
	}
	candidatesByKey := make(
		map[string]model.RankingCandidate,
		len(input.Ranking.NewWork.Candidates),
	)
	for _, candidate := range input.Ranking.NewWork.Candidates {
		key := diagnosisTemplateIdentityKey(candidate.Template)
		candidatesByKey[key] = candidate
	}
	for index := range report.Assessments {
		assessment := &report.Assessments[index]
		if assessment.Role != model.DiagnosisRolePressureSource ||
			assessment.Metric == model.RankingMetricCPUCores ||
			diagnosisHasDirectCPUAssessment(*report, assessment.Template) {
			continue
		}
		key := diagnosisTemplateIdentityKey(assessment.Template)
		candidate, ok := candidatesByKey[key]
		if !ok || candidate.FirstAnomalyWindow == nil {
			continue
		}
		candidateRange, ok := diagnosisRangeByID(
			input.Timebase.TemplateWindows,
			candidate.FirstAnomalyWindow.ID,
		)
		if !ok {
			continue
		}
		overlaps := false
		for _, cpuRange := range cpuPressureRanges {
			if diagnosisRangesOverlapOrPoint(cpuRange, candidateRange) {
				overlaps = true
				break
			}
		}
		if overlaps {
			continue
		}
		assessment.Evidence.Counterevidence = append(
			assessment.Evidence.Counterevidence,
			model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisCounterevidenceCPUWindowDisjoint,
				Metric:   model.RankingMetricCPUCores,
				WindowID: candidate.FirstAnomalyWindow.ID,
			},
		)
		assessment.ReasonCodes = appendDiagnosisUnique(
			assessment.ReasonCodes,
			model.DiagnosisReasonCPUWindowDisjoint,
		)
		assessment.Confidence = downgradeDiagnosisConfidence(
			assessment.Confidence,
		)
	}
}

func diagnosisEarlierOverload(
	input DiagnosisInput,
	candidateRange DiagnosisTimeRange,
	candidateRangeValid bool,
) (bool, bool) {
	if !candidateRangeValid {
		return false, false
	}
	earlier := false
	overlap := false
	for _, branch := range input.Baseline.Branches {
		switch branch.Kind {
		case model.BaselineBranchCPU,
			model.BaselineBranchLock,
			model.BaselineBranchConnection,
			model.BaselineBranchIO,
			model.BaselineBranchWorkload:
		default:
			continue
		}
		if branch.ConfirmedAt == nil &&
			branch.Status != model.BaselineBranchConfirmed {
			continue
		}
		onset, ok := diagnosisBranchOnsetRange(input, branch)
		if !ok {
			continue
		}
		if diagnosisTimeRangesIntersect(onset, candidateRange) {
			overlap = true
			continue
		}
		if onset.EndMonoNS <= candidateRange.StartMonoNS &&
			diagnosisOverloadContinuesToCandidate(
				input,
				branch,
				candidateRange,
			) {
			earlier = true
		}
	}
	return earlier, overlap
}

func diagnosisOverloadContinuesToCandidate(
	input DiagnosisInput,
	branch model.BaselineBranch,
	candidateRange DiagnosisTimeRange,
) bool {
	if branch.Status != model.BaselineBranchConfirmed ||
		branch.EndedAt != nil ||
		branch.RecoveredAt != nil ||
		!diagnosisRecoveryNotStarted(branch.Recovery) {
		return false
	}
	timing, ok := diagnosisBranchTimingByID(
		input.Timebase.Branches,
		branch.ID,
	)
	if !ok ||
		timing.StartedMonoNS == nil ||
		timing.ConfirmedMonoNS == nil ||
		*timing.StartedMonoNS < 0 ||
		*timing.ConfirmedMonoNS < 0 ||
		*timing.StartedMonoNS > *timing.ConfirmedMonoNS ||
		*timing.ConfirmedMonoNS >= candidateRange.StartMonoNS ||
		timing.EndedMonoNS != nil ||
		timing.RecoveredMonoNS != nil {
		return false
	}
	return diagnosisOverloadEventRemainsActive(
		input.Baseline,
		branch,
	)
}

func diagnosisRecoveryNotStarted(
	progress model.BaselineRecoveryProgress,
) bool {
	if progress.State != "" && progress.State != "not_started" {
		return false
	}
	return progress.HealthySince == nil &&
		progress.HealthyDurationNS == 0 &&
		progress.InterruptedAt == nil &&
		progress.InterruptReason == ""
}

func diagnosisOverloadEventRemainsActive(
	report model.BaselineReplayReport,
	branch model.BaselineBranch,
) bool {
	if branch.EventID == nil || *branch.EventID == "" {
		return false
	}
	eventID := *branch.EventID
	eventMatched := false
	for _, event := range report.Events {
		active := event.State == model.BaselineEventActive &&
			event.RecoveredAt == nil
		if event.ID == eventID {
			eventMatched = true
			if !active {
				return false
			}
			continue
		}
		if !active &&
			diagnosisContainsString(event.BranchIDs, branch.ID) {
			return false
		}
	}
	return eventMatched
}

func diagnosisBranchTimingByID(
	values []DiagnosisBranchTiming,
	id string,
) (DiagnosisBranchTiming, bool) {
	for _, value := range values {
		if value.BranchID == id {
			return value, true
		}
	}
	return DiagnosisBranchTiming{}, false
}

func diagnosisPointRange(value int64) DiagnosisTimeRange {
	return DiagnosisTimeRange{StartMonoNS: value, EndMonoNS: value}
}

func copyRankingEvidence(
	target *model.DiagnosisEvidenceSet,
	source model.RankingEvidenceSet,
) {
	for _, item := range source.Facts {
		target.Facts = append(target.Facts, diagnosisRankingEvidenceItem(item))
	}
	for _, item := range source.Inferences {
		target.Inferences = append(
			target.Inferences,
			diagnosisRankingEvidenceItem(item),
		)
	}
	for _, item := range source.Counterevidence {
		target.Counterevidence = append(
			target.Counterevidence,
			diagnosisRankingEvidenceItem(item),
		)
	}
	target.Missing = appendUniqueDiagnosisString(
		target.Missing,
		source.Missing...,
	)
}

func diagnosisRankingEvidenceItem(
	item model.RankingEvidenceItem,
) model.DiagnosisEvidenceItem {
	return model.DiagnosisEvidenceItem{
		Code:     item.Code,
		Metric:   item.Metric,
		Value:    cloneDiagnosisFloat(item.Value),
		WindowID: item.WindowID,
	}
}

func normalizeDiagnosisConfidence(value string) string {
	switch value {
	case model.DiagnosisConfidenceHigh,
		model.DiagnosisConfidenceMedium,
		model.DiagnosisConfidenceLow,
		model.DiagnosisConfidenceUnknown:
		return value
	default:
		return model.DiagnosisConfidenceUnknown
	}
}

func amplifierConfidence(value string) string {
	switch value {
	case model.DiagnosisConfidenceHigh:
		return model.DiagnosisConfidenceMedium
	default:
		return value
	}
}

func removePressureSourceAssessments(
	report *model.DiagnosisReplayReport,
	identity model.RankingTemplateIdentity,
) {
	key := diagnosisTemplateIdentityKey(identity)
	filtered := report.Assessments[:0]
	for _, assessment := range report.Assessments {
		if assessment.Role == model.DiagnosisRolePressureSource &&
			diagnosisTemplateIdentityKey(assessment.Template) == key {
			continue
		}
		filtered = append(filtered, assessment)
	}
	report.Assessments = filtered
}

func attachDiagnosisSources(
	report *model.DiagnosisReplayReport,
	source *model.SourceReplayReport,
) {
	if source == nil {
		return
	}
	for index := range report.Assessments {
		assessment := &report.Assessments[index]
		assessment.Source = diagnosisSourceTemplate(
			assessment.Template,
			source,
		)
	}
}

func diagnosisSourceTemplate(
	identity model.RankingTemplateIdentity,
	report *model.SourceReplayReport,
) *model.SourceTemplateReport {
	if report == nil {
		return nil
	}
	templateID := diagnosisRankingTemplateID(identity)
	if templateID == "" {
		return nil
	}
	for _, template := range report.Templates {
		if template.TemplateID != templateID {
			continue
		}
		copyValue := template
		return &copyValue
	}
	return nil
}

func diagnosisTemplateIdentityKey(identity model.RankingTemplateIdentity) string {
	if identity.Digest != nil {
		database := ""
		if identity.Database != nil {
			database = *identity.Database
		}
		return string(identity.Scope) + "\x00" + database + "\x00" + *identity.Digest
	}
	if identity.AttributionTemplateID != nil {
		return "attribution\x00" + *identity.AttributionTemplateID
	}
	return ""
}

func applyDiagnosisCoMovementCounterevidence(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	candidatesByKey := make(
		map[string]model.RankingCandidate,
		len(input.Ranking.NewWork.Candidates),
	)
	for _, candidate := range input.Ranking.NewWork.Candidates {
		key := diagnosisTemplateIdentityKey(candidate.Template)
		candidatesByKey[key] = candidate
	}
	groups := map[string][]int{}
	order := []string{}
	for index := range report.Assessments {
		assessment := &report.Assessments[index]
		if assessment.Role != model.DiagnosisRolePressureSource ||
			diagnosisHasDirectCPUAssessment(*report, assessment.Template) {
			continue
		}
		key := diagnosisTemplateIdentityKey(assessment.Template)
		candidate, ok := candidatesByKey[key]
		if !ok || candidate.FirstAnomalyWindow == nil ||
			len(candidate.Dimensions) == 0 {
			continue
		}
		pattern, ok := diagnosisCoMovementPattern(input, candidate)
		if !ok {
			continue
		}
		if _, exists := groups[pattern]; !exists {
			order = append(order, pattern)
		}
		groups[pattern] = append(groups[pattern], index)
	}
	tieGroupNumber := 0
	for _, pattern := range order {
		indices := groups[pattern]
		if len(indices) < 2 {
			continue
		}
		tieGroupNumber++
		tieGroup := "co-movement-" + strconv.Itoa(tieGroupNumber)
		for _, index := range indices {
			assessment := &report.Assessments[index]
			assessment.Tied = true
			assessment.TieGroup = tieGroup
			assessment.TieSize = len(indices)
			assessment.Confidence = downgradeDiagnosisConfidence(
				assessment.Confidence,
			)
			assessment.Evidence.Counterevidence = append(
				assessment.Evidence.Counterevidence,
				model.DiagnosisEvidenceItem{
					Code: model.DiagnosisCounterevidenceCommonCoMovement,
				},
			)
			assessment.ReasonCodes = appendDiagnosisUnique(
				assessment.ReasonCodes,
				model.DiagnosisReasonCommonCoMovement,
			)
		}
	}
}

func diagnosisCoMovementPattern(
	input DiagnosisInput,
	candidate model.RankingCandidate,
) (string, bool) {
	metric, ok := diagnosisWorkloadMetric(candidate.Dimensions[0].Metric)
	if !ok {
		return "", false
	}
	anomalyWindow, ok := diagnosisTemplateWindow(
		input.Baseline,
		candidate.FirstAnomalyWindow.ID,
	)
	if !ok || anomalyWindow.BaselineID == nil {
		return "", false
	}
	snapshot, ok := rankingSnapshot(
		input.Baseline,
		*anomalyWindow.BaselineID,
	)
	if !ok || !snapshot.TemplateReady {
		return "", false
	}
	anomalyDelta := diagnosisDeltaForIdentity(
		anomalyWindow,
		candidate.Template,
	)
	if anomalyDelta.Metrics == nil {
		return "", false
	}
	baselineSeries, ok := rankingBaselineSeries(
		snapshot,
		anomalyDelta,
		metric,
	)
	if !ok {
		return "", false
	}
	pattern := make([]byte, 0, len(input.Baseline.TemplateWindows))
	hasPositive := false
	for _, window := range input.Baseline.TemplateWindows {
		delta := diagnosisDeltaForIdentity(window, candidate.Template)
		if delta.Metrics == nil {
			pattern = append(pattern, '0')
			continue
		}
		triggered := EvaluateSignificantGrowth(
			metric.CurrentRate(*delta.Metrics),
			baselineSeries,
			metric.Minimum,
		).Triggered
		if triggered {
			pattern = append(pattern, '1')
			hasPositive = true
		} else {
			pattern = append(pattern, '0')
		}
	}
	if !hasPositive {
		return "", false
	}
	return string(pattern), true
}

func buildDiagnosisAffectedAssessments(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	_, evaluationWindow := rankingEvaluationWindow(input.Baseline)
	if input.Focus != nil {
		evaluationWindow = input.Focus.Window
	}
	if evaluationWindow == nil {
		return
	}
	baselineIDAvailable := evaluationWindow.BaselineID != nil
	snapshot := model.BaselineSnapshot{}
	snapshotOK := false
	if baselineIDAvailable {
		snapshot, snapshotOK = rankingSnapshot(
			input.Baseline,
			*evaluationWindow.BaselineID,
		)
	}
	if !baselineIDAvailable || !snapshotOK || !snapshot.TemplateReady {
		appendPriorValueUnknownAssessments(report, *evaluationWindow)
		return
	}
	evaluationRange, hasRange := diagnosisRangeByID(
		input.Timebase.TemplateWindows,
		evaluationWindow.ID,
	)
	for _, delta := range evaluationWindow.Templates {
		if delta.Delta == nil || delta.Metrics == nil {
			continue
		}
		profile, found := diagnosisTemplateProfile(snapshot, delta)
		if !found {
			if delta.Metrics.AverageDurationMilliseconds != nil &&
				!diagnosisHasWorkloadGrowthAssessment(report, delta) {
				appendPriorValueUnknownAssessment(
					report,
					evaluationWindow.ID,
					delta,
					*delta.Metrics.AverageDurationMilliseconds,
				)
			}
			continue
		}
		stable := diagnosisWorkloadStable(delta, profile)
		durationSeries, durationOK := diagnosisDurationSeries(
			input.Baseline,
			snapshot,
			delta,
		)
		if delta.Metrics.AverageDurationMilliseconds == nil {
			continue
		}
		duration := *delta.Metrics.AverageDurationMilliseconds
		if !stable || !durationOK {
			if !diagnosisHasWorkloadGrowthAssessment(report, delta) {
				appendPriorValueUnknownAssessment(
					report,
					evaluationWindow.ID,
					delta,
					duration,
				)
			}
			continue
		}
		if !EvaluateSignificantGrowth(
			duration,
			durationSeries,
			0,
		).Triggered {
			continue
		}
		evidence := newDiagnosisEvidenceSet()
		evidence.Facts = append(
			evidence.Facts,
			model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactStableWorkload,
				WindowID: evaluationWindow.ID,
			},
			model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactDurationIncreased,
				Metric:   model.DiagnosisMetricAverageDurationMS,
				Value:    &duration,
				WindowID: evaluationWindow.ID,
			},
		)
		if !hasRange {
			reasons := []string{
				model.DiagnosisReasonTimeRangeUnavailable,
				model.DiagnosisReasonTemporalOrderUnavailable,
			}
			evidence.Missing = appendUniqueDiagnosisString(
				evidence.Missing,
				reasons...,
			)
			report.Assessments = append(
				report.Assessments,
				model.DiagnosisAssessment{
					ID:          diagnosisAssessmentID(len(report.Assessments) + 1),
					Template:    rankingIdentity(delta),
					Role:        model.DiagnosisRoleUnknown,
					Confidence:  model.DiagnosisConfidenceUnknown,
					Metric:      model.DiagnosisMetricAverageDurationMS,
					Value:       &duration,
					TieSize:     1,
					Evidence:    evidence,
					ReasonCodes: reasons,
				},
			)
			continue
		}
		queueEvidence := diagnosisQueueEvidence(
			input,
			evaluationRange,
			delta,
		)
		earlierSources, overlap := diagnosisEarlierPressureSources(
			input,
			evaluationRange,
			delta,
		)
		if len(earlierSources) == 0 || len(queueEvidence) == 0 || overlap {
			reason := model.DiagnosisReasonOnlyDurationIncreased
			missing := []string{}
			switch {
			case overlap:
				reason = model.DiagnosisReasonTemporalOrderOverlap
				missing = append(missing, reason)
			case len(earlierSources) == 0 && len(queueEvidence) == 0:
				missing = append(
					missing,
					model.DiagnosisReasonEarlierPressureUnavailable,
					model.DiagnosisReasonQueueUnavailable,
				)
			case len(earlierSources) == 0:
				reason = model.DiagnosisReasonEarlierPressureUnavailable
				missing = append(missing, reason)
			case len(queueEvidence) == 0:
				reason = model.DiagnosisReasonQueueUnavailable
				missing = append(missing, reason)
			}
			evidence.Missing = appendUniqueDiagnosisString(
				evidence.Missing,
				missing...,
			)
			evidence.Facts = append(evidence.Facts, queueEvidence...)
			report.Assessments = append(
				report.Assessments,
				model.DiagnosisAssessment{
					ID:          diagnosisAssessmentID(len(report.Assessments) + 1),
					Template:    rankingIdentity(delta),
					Role:        model.DiagnosisRoleUnknown,
					Confidence:  model.DiagnosisConfidenceUnknown,
					Metric:      model.DiagnosisMetricAverageDurationMS,
					Value:       &duration,
					TieSize:     1,
					Evidence:    evidence,
					ReasonCodes: []string{reason},
				},
			)
			continue
		}
		evidence.Facts = append(evidence.Facts, queueEvidence...)
		evidence.Facts = append(evidence.Facts, earlierSources...)
		evidence.Inferences = append(
			evidence.Inferences,
			model.DiagnosisEvidenceItem{
				Code:     "suspected_affected_party_after_earlier_pressure_and_queue",
				WindowID: evaluationWindow.ID,
			},
		)
		report.Assessments = append(report.Assessments, model.DiagnosisAssessment{
			ID:         diagnosisAssessmentID(len(report.Assessments) + 1),
			Template:   rankingIdentity(delta),
			Role:       model.DiagnosisRoleAffectedParty,
			Confidence: model.DiagnosisConfidenceMedium,
			Metric:     model.DiagnosisMetricAverageDurationMS,
			Value:      &duration,
			TieSize:    1,
			Evidence:   evidence,
			ReasonCodes: []string{
				model.DiagnosisReasonStableDuration,
				model.DiagnosisReasonEarlierPressure,
				model.DiagnosisReasonQueueEvidence,
			},
		})
	}
}

func appendPriorValueUnknownAssessments(
	report *model.DiagnosisReplayReport,
	window model.BaselineTemplateWindow,
) {
	for _, delta := range window.Templates {
		if delta.Metrics == nil ||
			delta.Metrics.AverageDurationMilliseconds == nil {
			continue
		}
		appendPriorValueUnknownAssessment(
			report,
			window.ID,
			delta,
			*delta.Metrics.AverageDurationMilliseconds,
		)
	}
}

func appendPriorValueUnknownAssessment(
	report *model.DiagnosisReplayReport,
	windowID string,
	delta model.DigestTemplateDelta,
	duration float64,
) {
	evidence := newDiagnosisEvidenceSet()
	evidence.Facts = append(
		evidence.Facts,
		model.DiagnosisEvidenceItem{
			Code:     model.DiagnosisFactDurationObserved,
			Metric:   model.DiagnosisMetricAverageDurationMS,
			Value:    &duration,
			WindowID: windowID,
		},
	)
	evidence.Missing = append(
		evidence.Missing,
		model.DiagnosisReasonPriorValueUnavailable,
	)
	report.Assessments = append(
		report.Assessments,
		model.DiagnosisAssessment{
			ID:          diagnosisAssessmentID(len(report.Assessments) + 1),
			Template:    rankingIdentity(delta),
			Role:        model.DiagnosisRoleUnknown,
			Confidence:  model.DiagnosisConfidenceUnknown,
			Metric:      model.DiagnosisMetricAverageDurationMS,
			Value:       &duration,
			TieSize:     1,
			Evidence:    evidence,
			ReasonCodes: []string{model.DiagnosisReasonPriorValueUnavailable},
		},
	)
}

func diagnosisHasWorkloadGrowthAssessment(
	report *model.DiagnosisReplayReport,
	delta model.DigestTemplateDelta,
) bool {
	key := diagnosisTemplateIdentityKey(rankingIdentity(delta))
	for _, assessment := range report.Assessments {
		if diagnosisTemplateIdentityKey(assessment.Template) != key {
			continue
		}
		for _, fact := range assessment.Evidence.Facts {
			if fact.Code == model.DiagnosisFactWorkloadGrowth {
				return true
			}
		}
	}
	return false
}

func diagnosisTemplateProfile(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
) (model.BaselineTemplateProfile, bool) {
	for _, profile := range snapshot.Templates {
		if rankingProfileMatches(profile, delta) {
			return profile, true
		}
	}
	return model.BaselineTemplateProfile{}, false
}

func diagnosisWorkloadStable(
	delta model.DigestTemplateDelta,
	profile model.BaselineTemplateProfile,
) bool {
	for _, metric := range WorkloadDimensions() {
		series := metric.BaselineSeries(profile)
		if len(series) < minimumBaselineWindows {
			return false
		}
		if EvaluateSignificantGrowth(
			metric.CurrentRate(*delta.Metrics),
			series,
			metric.Minimum,
		).Triggered {
			return false
		}
	}
	for _, metric := range diagnosisPerCompletionMetrics(delta, profile) {
		if len(metric.series) < minimumBaselineWindows {
			return false
		}
		if EvaluateSignificantGrowth(metric.current, metric.series, 0).Triggered {
			return false
		}
	}
	return true
}

type diagnosisPerCompletionMetric struct {
	current float64
	series  []float64
}

func diagnosisPerCompletionMetrics(
	delta model.DigestTemplateDelta,
	profile model.BaselineTemplateProfile,
) []diagnosisPerCompletionMetric {
	result := []diagnosisPerCompletionMetric{}
	appendMetric := func(
		current *float64,
		rateSeries []float64,
		completionSeries []float64,
	) {
		if current == nil ||
			len(rateSeries) != len(completionSeries) {
			return
		}
		series := make([]float64, len(rateSeries))
		valid := 0
		for index := range rateSeries {
			if completionSeries[index] > 0 {
				series[index] = rateSeries[index] / completionSeries[index]
				valid++
			}
		}
		if valid == len(rateSeries) {
			result = append(result, diagnosisPerCompletionMetric{
				current: *current,
				series:  series,
			})
		}
	}
	metrics := delta.Metrics
	appendMetric(
		metrics.RowsExaminedPerCompletion,
		profile.RowsExaminedPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.RowsSentPerCompletion,
		profile.RowsSentPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.RowsAffectedPerCompletion,
		profile.RowsAffectedPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.SortRowsPerCompletion,
		profile.SortRowsPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.TmpDiskTablesPerCompletion,
		profile.TmpDiskTablesPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.NoIndexUsedPerCompletion,
		profile.NoIndexUsedPerSecond,
		profile.CompletionsPerSecond,
	)
	appendMetric(
		metrics.ErrorsPerCompletion,
		profile.ErrorsPerSecond,
		profile.CompletionsPerSecond,
	)
	return result
}

func diagnosisDurationSeries(
	report model.BaselineReplayReport,
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
) ([]float64, bool) {
	identity := rankingIdentity(delta)
	series := make([]float64, 0, len(snapshot.TemplateWindowIDs))
	for _, windowID := range snapshot.TemplateWindowIDs {
		found := false
		for _, window := range report.TemplateWindows {
			if window.ID != windowID {
				continue
			}
			for _, candidate := range window.Templates {
				if !rankingDeltaMatchesIdentity(candidate, identity) ||
					candidate.Metrics == nil ||
					candidate.Metrics.AverageDurationMilliseconds == nil {
					continue
				}
				series = append(
					series,
					*candidate.Metrics.AverageDurationMilliseconds,
				)
				found = true
				break
			}
			break
		}
		if !found {
			return nil, false
		}
	}
	return series, len(series) >= minimumBaselineWindows
}

func diagnosisQueueEvidence(
	input DiagnosisInput,
	evaluationRange DiagnosisTimeRange,
	delta model.DigestTemplateDelta,
) []model.DiagnosisEvidenceItem {
	result := []model.DiagnosisEvidenceItem{}
	templateID := diagnosisDeltaTemplateID(delta)
	for _, snapshot := range input.Baseline.SignalSnapshots {
		timeRange, ok := diagnosisRangeByID(
			input.Timebase.Signals,
			snapshot.ID,
		)
		if !ok || !diagnosisRangesOverlapOrPoint(
			timeRange,
			evaluationRange,
		) {
			continue
		}
		waits := snapshot.Signal.RowLocks.CurrentWaits
		if waits != nil && *waits > 0 {
			value := float64(*waits)
			result = append(result, model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactQueueEvidence,
				Metric:   "innodb_row_lock_current_waits",
				Value:    &value,
				WindowID: evaluationRange.ID,
			})
		} else if len(snapshot.Signal.RowLocks.Blockers) > 0 ||
			len(snapshot.Signal.RowLocks.Chains) > 0 {
			result = append(result, model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactQueueEvidence,
				WindowID: evaluationRange.ID,
			})
		}
	}
	if input.Attribution != nil {
		for _, round := range input.Attribution.Rounds {
			if round.MonotonicNS < evaluationRange.StartMonoNS ||
				round.MonotonicNS > evaluationRange.EndMonoNS {
				continue
			}
			for _, execution := range round.ActiveExecutions {
				if execution.TemplateID != templateID ||
					execution.WaitState != model.WaitStateWaiting {
					continue
				}
				result = append(result, model.DiagnosisEvidenceItem{
					Code:        model.DiagnosisFactQueueEvidence,
					ExecutionID: execution.ExecutionID,
					WindowID:    evaluationRange.ID,
				})
			}
		}
	}
	return result
}

func diagnosisEarlierPressureSources(
	input DiagnosisInput,
	evaluationRange DiagnosisTimeRange,
	delta model.DigestTemplateDelta,
) ([]model.DiagnosisEvidenceItem, bool) {
	result := []model.DiagnosisEvidenceItem{}
	overlap := false
	templateID := diagnosisDeltaTemplateID(delta)
	for _, candidate := range input.Ranking.NewWork.Candidates {
		if diagnosisRankingTemplateID(candidate.Template) == templateID ||
			candidate.FirstAnomalyWindow == nil {
			continue
		}
		windowRange, ok := diagnosisRangeByID(
			input.Timebase.TemplateWindows,
			candidate.FirstAnomalyWindow.ID,
		)
		if !ok {
			continue
		}
		if diagnosisRangesOverlap(windowRange, evaluationRange) ||
			windowRange.ID == evaluationRange.ID {
			overlap = true
			continue
		}
		if windowRange.EndMonoNS <= evaluationRange.StartMonoNS {
			template := candidate.Template
			result = append(result, model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactEarlierPressureSource,
				WindowID: candidate.FirstAnomalyWindow.ID,
				Template: &template,
			})
		}
	}
	if interval, ok := diagnosisAttributionInterval(input); ok {
		waitingExecutions := diagnosisWaitingExecutions(
			input.Attribution,
			interval.Sequence,
		)
		intervalRange, hasRange := diagnosisRangeByID(
			input.Timebase.Attribution,
			DiagnosisAttributionRangeID(interval.Sequence),
		)
		if hasRange {
			for _, attribution := range interval.Attributions {
				if attribution.Cores <= 0 ||
					waitingExecutions[attribution.ExecutionID] {
					continue
				}
				template := diagnosisCPUTemplateIdentity(
					input,
					attribution.TemplateID,
				)
				if diagnosisTimeRangesIntersect(
					intervalRange,
					evaluationRange,
				) {
					overlap = true
					continue
				}
				if intervalRange.EndMonoNS <= evaluationRange.StartMonoNS {
					result = append(result, model.DiagnosisEvidenceItem{
						Code:        model.DiagnosisFactEarlierPressureSource,
						Metric:      model.RankingMetricCPUCores,
						Value:       cloneDiagnosisFloat(&attribution.Cores),
						ExecutionID: attribution.ExecutionID,
						Template:    &template,
					})
				}
			}
		}
	}
	for _, branch := range input.Baseline.Branches {
		switch branch.Kind {
		case model.BaselineBranchCPU,
			model.BaselineBranchLock,
			model.BaselineBranchConnection,
			model.BaselineBranchIO,
			model.BaselineBranchWorkload:
		default:
			continue
		}
		if branch.ConfirmedAt == nil &&
			branch.Status != model.BaselineBranchConfirmed {
			continue
		}
		onset, ok := diagnosisBranchOnsetRange(input, branch)
		if !ok {
			continue
		}
		if diagnosisTimeRangesIntersect(onset, evaluationRange) {
			overlap = true
			continue
		}
		if onset.EndMonoNS <= evaluationRange.StartMonoNS {
			result = append(result, model.DiagnosisEvidenceItem{
				Code:     model.DiagnosisFactEarlierPressureSource,
				EventID:  diagnosisEventIDForBranch(input.Baseline, branch.ID),
				BranchID: branch.ID,
			})
		}
	}
	return result, overlap
}

func DiagnosisAttributionRangeID(sequence uint64) string {
	return "attribution-" + strconv.FormatUint(sequence, 10)
}

func diagnosisCPUTemplateIdentity(
	input DiagnosisInput,
	templateID string,
) model.RankingTemplateIdentity {
	for _, candidate := range input.cpuCandidates() {
		if diagnosisRankingTemplateID(candidate.Template) == templateID {
			return candidate.Template
		}
	}
	value := templateID
	return model.RankingTemplateIdentity{AttributionTemplateID: &value}
}

func diagnosisBranchOnsetRange(
	input DiagnosisInput,
	branch model.BaselineBranch,
) (DiagnosisTimeRange, bool) {
	timing, ok := diagnosisBranchTimingByID(
		input.Timebase.Branches,
		branch.ID,
	)
	if !ok {
		return DiagnosisTimeRange{}, false
	}
	point := timing.StartedMonoNS
	if timing.ConfirmedMonoNS != nil {
		point = timing.ConfirmedMonoNS
	}
	if point == nil || *point < 0 {
		return DiagnosisTimeRange{}, false
	}
	onset := diagnosisPointRange(*point)
	switch branch.Kind {
	case model.BaselineBranchCPU:
		for _, cpuRange := range input.Timebase.CPUIntervals {
			if *point >= cpuRange.StartMonoNS &&
				*point <= cpuRange.EndMonoNS {
				return cpuRange, true
			}
		}
	case model.BaselineBranchLock,
		model.BaselineBranchConnection,
		model.BaselineBranchIO:
		for _, signalRange := range input.Timebase.Signals {
			if *point >= signalRange.StartMonoNS &&
				*point <= signalRange.EndMonoNS {
				return signalRange, true
			}
		}
	case model.BaselineBranchWorkload:
		for _, windowRange := range input.Timebase.TemplateWindows {
			if *point >= windowRange.StartMonoNS &&
				*point <= windowRange.EndMonoNS {
				return windowRange, true
			}
		}
	}
	return onset, true
}

func diagnosisEventIDForBranch(
	report model.BaselineReplayReport,
	branchID string,
) string {
	for _, event := range report.Events {
		for _, candidate := range event.BranchIDs {
			if candidate == branchID {
				return event.ID
			}
		}
	}
	return ""
}

func diagnosisDeltaTemplateID(delta model.DigestTemplateDelta) string {
	return "mysql-digest:" + delta.Digest
}

func diagnosisRangeByID(
	ranges []DiagnosisTimeRange,
	id string,
) (DiagnosisTimeRange, bool) {
	for _, value := range ranges {
		if value.ID == id &&
			value.StartMonoNS >= 0 &&
			value.EndMonoNS >= value.StartMonoNS {
			return value, true
		}
	}
	return DiagnosisTimeRange{}, false
}

func diagnosisRangesOverlap(
	left DiagnosisTimeRange,
	right DiagnosisTimeRange,
) bool {
	return left.StartMonoNS < right.EndMonoNS &&
		right.StartMonoNS < left.EndMonoNS
}

func diagnosisRangesOverlapOrPoint(
	left DiagnosisTimeRange,
	right DiagnosisTimeRange,
) bool {
	if left.StartMonoNS == left.EndMonoNS {
		return left.StartMonoNS >= right.StartMonoNS &&
			left.StartMonoNS <= right.EndMonoNS
	}
	return diagnosisRangesOverlap(left, right)
}

func buildDiagnosisCPUAssessments(
	input DiagnosisInput,
	report *model.DiagnosisReplayReport,
) {
	candidates := input.cpuCandidates()
	if len(candidates) == 0 {
		return
	}
	interval, ok := diagnosisAttributionInterval(input)
	if !ok {
		return
	}
	waitingExecutions := diagnosisWaitingExecutions(
		input.Attribution,
		interval.Sequence,
	)
	attributionsByTemplate := make(
		map[string][]model.ExecutionCPUAttribution,
	)
	for _, attribution := range interval.Attributions {
		attributionsByTemplate[attribution.TemplateID] = append(
			attributionsByTemplate[attribution.TemplateID],
			attribution,
		)
	}
	for _, candidate := range candidates {
		templateID := diagnosisRankingTemplateID(candidate.Template)
		attributions := attributionsByTemplate[templateID]
		responsibleCores := 0.0
		waitingExcluded := []model.ExecutionCPUAttribution{}
		directExecutions := []model.ExecutionCPUAttribution{}
		for _, attribution := range attributions {
			if waitingExecutions[attribution.ExecutionID] {
				waitingExcluded = append(waitingExcluded, attribution)
				continue
			}
			if attribution.Cores <= 0 {
				continue
			}
			responsibleCores += attribution.Cores
			directExecutions = append(directExecutions, attribution)
		}
		if responsibleCores <= 0 {
			if len(waitingExcluded) == 0 {
				continue
			}
			evidence := newDiagnosisEvidenceSet()
			evidence.Missing = appendUniqueDiagnosisString(
				evidence.Missing,
				candidate.Evidence.Missing...,
			)
			for _, attribution := range waitingExcluded {
				evidence.Facts = append(
					evidence.Facts,
					model.DiagnosisEvidenceItem{
						Code:        model.DiagnosisFactWaitingExecutionExcluded,
						Metric:      model.RankingMetricCPUCores,
						ExecutionID: attribution.ExecutionID,
					},
				)
			}
			report.Assessments = append(
				report.Assessments,
				diagnosisRankingAssessment(
					len(report.Assessments)+1,
					candidate,
					model.DiagnosisRoleUnknown,
					model.DiagnosisConfidenceUnknown,
					model.RankingMetricCPUCores,
					nil,
					evidence,
					[]string{
						model.DiagnosisReasonWaitingExecutionExcluded,
					},
				),
			)
			continue
		}
		evidence := newDiagnosisEvidenceSet()
		cores := responsibleCores
		evidence.Facts = append(evidence.Facts, model.DiagnosisEvidenceItem{
			Code:     model.DiagnosisFactSustainedExecutionCPU,
			WindowID: DiagnosisAttributionRangeID(interval.Sequence),
			Metric:   model.RankingMetricCPUCores,
			Value:    &cores,
		})
		for _, attribution := range directExecutions {
			value := attribution.Cores
			evidence.Facts = append(evidence.Facts, model.DiagnosisEvidenceItem{
				Code:        model.DiagnosisFactDirectExecutionCPU,
				Metric:      model.RankingMetricCPUCores,
				Value:       &value,
				ExecutionID: attribution.ExecutionID,
			})
		}
		for _, attribution := range waitingExcluded {
			evidence.Facts = append(evidence.Facts, model.DiagnosisEvidenceItem{
				Code:        model.DiagnosisFactWaitingExecutionExcluded,
				Metric:      model.RankingMetricCPUCores,
				ExecutionID: attribution.ExecutionID,
			})
		}
		confidence := candidate.EvidenceLevel
		if confidence == "" {
			confidence = model.DiagnosisConfidenceUnknown
		}
		confidence = normalizeDiagnosisConfidence(confidence)
		role := model.DiagnosisRolePressureSource
		if confidence == model.DiagnosisConfidenceUnknown {
			role = model.DiagnosisRoleUnknown
		}
		evidence.Missing = appendUniqueDiagnosisString(
			evidence.Missing,
			candidate.Evidence.Missing...,
		)
		reasons := append([]string{}, candidate.ReasonCodes...)
		if len(waitingExcluded) > 0 {
			reasons = appendDiagnosisUnique(
				reasons,
				model.DiagnosisReasonWaitingExecutionExcluded,
			)
		}
		report.Assessments = append(
			report.Assessments,
			diagnosisRankingAssessment(
				len(report.Assessments)+1,
				candidate,
				role,
				confidence,
				model.RankingMetricCPUCores,
				&cores,
				evidence,
				reasons,
			),
		)
	}
}

func (input DiagnosisInput) cpuCandidates() []model.RankingCandidate {
	if input.Focus != nil {
		return input.Focus.CPU
	}
	return input.Ranking.Current.SustainedExecutionCPU.Candidates
}

func diagnosisAttributionInterval(
	input DiagnosisInput,
) (model.AttributionIntervalReport, bool) {
	if input.Focus != nil {
		if input.Focus.Interval == nil {
			return model.AttributionIntervalReport{}, false
		}
		return *input.Focus.Interval, true
	}
	if len(input.Baseline.AttributionIntervals) > 0 {
		index := len(input.Baseline.AttributionIntervals) - 1
		return input.Baseline.AttributionIntervals[index], true
	}
	if input.Attribution != nil && len(input.Attribution.Intervals) > 0 {
		return input.Attribution.Intervals[len(input.Attribution.Intervals)-1], true
	}
	return model.AttributionIntervalReport{}, false
}

func diagnosisWaitingExecutions(
	report *model.AttributionReplayReport,
	intervalSequence uint64,
) map[string]bool {
	result := map[string]bool{}
	if report == nil {
		return result
	}
	currentIndex := -1
	for index, round := range report.Rounds {
		if round.Sequence == intervalSequence {
			currentIndex = index
			break
		}
	}
	if currentIndex < 0 {
		for _, execution := range report.Executions {
			if execution.WaitState == model.WaitStateWaiting {
				result[execution.ExecutionID] = true
			}
		}
		return result
	}
	rounds := []model.AttributionRoundReport{report.Rounds[currentIndex]}
	if currentIndex > 0 {
		rounds = append(
			[]model.AttributionRoundReport{report.Rounds[currentIndex-1]},
			rounds...,
		)
	}
	for _, round := range rounds {
		for _, execution := range round.ActiveExecutions {
			if execution.WaitState == model.WaitStateWaiting {
				result[execution.ExecutionID] = true
			}
		}
	}
	return result
}

func diagnosisRankingTemplateID(identity model.RankingTemplateIdentity) string {
	if identity.AttributionTemplateID != nil {
		return *identity.AttributionTemplateID
	}
	if identity.Digest != nil &&
		strings.HasPrefix(*identity.Digest, "mysql-digest:") {
		return *identity.Digest
	}
	if identity.Digest != nil {
		return "mysql-digest:" + *identity.Digest
	}
	return ""
}

func newDiagnosisEvidenceSet() model.DiagnosisEvidenceSet {
	return model.DiagnosisEvidenceSet{
		Facts:           []model.DiagnosisEvidenceItem{},
		Inferences:      []model.DiagnosisEvidenceItem{},
		Counterevidence: []model.DiagnosisEvidenceItem{},
		Missing:         []string{},
	}
}

func diagnosisAssessmentID(index int) string {
	return "assessment-" + strconv.Itoa(index)
}

func appendDiagnosisUnique(values []string, wanted string) []string {
	for _, value := range values {
		if value == wanted {
			return values
		}
	}
	return append(values, wanted)
}

func cloneDiagnosisTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := value.UTC()
	return &copyValue
}

func cloneDiagnosisFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func appendUniqueDiagnosisString(values []string, additional ...string) []string {
	for _, wanted := range additional {
		found := false
		for _, value := range values {
			if value == wanted {
				found = true
				break
			}
		}
		if !found {
			values = append(values, wanted)
		}
	}
	return values
}
