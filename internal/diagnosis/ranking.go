package diagnosis

import (
	"math"
	"sort"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

type RankingInput struct {
	Baseline                     model.BaselineReplayReport
	DigestSamples                []model.DigestSample
	AttributionRounds            []model.AttributionRound
	AttributionRequestedInterval int64
}

type rankingMetric = WorkloadDimensionDefinition

const rankingReasonBusyThreadSupportConfirmed = "busy_thread_support_confirmed"

func BuildRanking(input RankingInput) model.RankingReplayReport {
	index, window := rankingEvaluationWindow(input.Baseline)
	digestScopes := resolveRankingDigestScopes(
		input.Baseline,
		input.DigestSamples,
	)
	return buildRanking(input, index, window, digestScopes)
}

func buildRanking(
	input RankingInput,
	windowIndex int,
	window *model.BaselineTemplateWindow,
	digestScopes rankingDigestScopeResolution,
) model.RankingReplayReport {
	report := model.RankingReplayReport{
		SchemaVersion:     model.RankingSchemaVersion,
		RuleVersion:       model.RankingRuleVersion,
		InstanceID:        input.Baseline.InstanceID,
		CaptureGeneration: input.Baseline.CaptureGeneration,
		Quality: model.RankingQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Current: model.RankingCurrentConsumption{
			SustainedExecutionCPU: model.RankingCandidateList{
				Metric:     model.RankingMetricCPUCores,
				Candidates: []model.RankingCandidate{},
			},
			CompletedWorkload: []model.RankingWorkloadList{},
		},
		NewWork: model.RankingNewWork{
			Candidates:             []model.RankingCandidate{},
			ZeroDenominatorMetrics: []string{},
		},
	}

	_, current := rankingEvaluationWindow(input.Baseline)
	digestGap := rankingDigestGap(input.Baseline, windowIndex)
	if digestGap {
		markRankingIncomplete(&report, model.RankingReasonDigestGap)
	} else if window == nil &&
		len(input.Baseline.TemplateWindows) == 0 {
		markRankingIncomplete(
			&report,
			model.RankingReasonDigestUnavailable,
		)
	}
	report.Current.SustainedExecutionCPU.Candidates =
		rankingSustainedCPU(input.Baseline, digestScopes)
	metrics := WorkloadDimensions()
	for _, metric := range metrics {
		group := model.RankingWorkloadList{
			Metric:     metric.Metric,
			Candidates: rankingCurrentWorkload(current, metric),
		}
		report.Current.CompletedWorkload = append(
			report.Current.CompletedWorkload,
			group,
		)
	}
	if current != nil && !current.BaselineReady {
		markCurrentWorkloadUnknown(
			&report,
			model.RankingReasonMissingBaseline,
		)
	}
	if window != nil {
		support := evaluateBusyThreadSupport(
			input.AttributionRounds,
			input.Baseline.AttributionIntervals,
			input.DigestSamples,
			window,
			input.AttributionRequestedInterval,
		)
		snapshot, hasSnapshot := model.BaselineSnapshot{}, false
		if window.BaselineID != nil {
			snapshot, hasSnapshot = rankingSnapshot(
				input.Baseline,
				*window.BaselineID,
			)
		}
		if window.BaselineID != nil &&
			hasSnapshot &&
			snapshot.TemplateReady {
			report.NewWork.Candidates = rankingNewWork(
				input.Baseline,
				windowIndex,
				*window,
				snapshot,
				metrics,
				&report.NewWork.ZeroDenominatorMetrics,
				support,
				digestScopes,
				&report,
			)
		} else if !window.BaselineReady ||
			(hasSnapshot && !snapshot.TemplateReady) {
			markRankingIncomplete(
				&report,
				model.RankingReasonMissingBaseline,
			)
			report.NewWork.Candidates = rankingColdStartNewWork(
				*window,
				uint64(windowIndex+1),
				metrics,
				support,
				digestScopes,
			)
		}
	}
	if digestGap {
		markDigestCandidatesUnknown(&report)
	}
	return report
}

func markCurrentWorkloadUnknown(
	report *model.RankingReplayReport,
	reason string,
) {
	for index := range report.Current.CompletedWorkload {
		candidates := report.Current.CompletedWorkload[index].Candidates
		for candidateIndex := range candidates {
			candidate := &candidates[candidateIndex]
			candidate.EvidenceLevel = model.RankingEvidenceUnknown
			candidate.Evidence.Missing = appendUniqueRankingString(
				candidate.Evidence.Missing,
				reason,
			)
			candidate.ReasonCodes = appendUniqueRankingString(
				candidate.ReasonCodes,
				reason,
			)
		}
		finalizeRankedCandidates(candidates, compareCurrentValue, false)
	}
}

func rankingDigestGap(
	report model.BaselineReplayReport,
	windowIndex int,
) bool {
	if len(report.TemplateWindows) == 0 {
		return false
	}
	if windowIndex < 0 {
		return true
	}
	for index := windowIndex + 1; index < len(report.TemplateWindows); index++ {
		window := report.TemplateWindows[index]
		if !window.Comparable || window.Quality.Status != model.QualityOK {
			return true
		}
	}
	return false
}

func markDigestCandidatesUnknown(report *model.RankingReplayReport) {
	mark := func(candidates []model.RankingCandidate) {
		for index := range candidates {
			candidate := &candidates[index]
			candidate.EvidenceLevel = model.RankingEvidenceUnknown
			candidate.Evidence.Missing = appendUniqueRankingString(
				candidate.Evidence.Missing,
				model.RankingReasonDigestGap,
			)
			candidate.ReasonCodes = appendUniqueRankingString(
				candidate.ReasonCodes,
				model.RankingReasonDigestGap,
			)
		}
	}
	mark(report.NewWork.Candidates)
	for index := range report.Current.CompletedWorkload {
		mark(report.Current.CompletedWorkload[index].Candidates)
	}
	finalizeRankedCandidates(
		report.NewWork.Candidates,
		compareNewWorkCandidate,
		true,
	)
	for index := range report.Current.CompletedWorkload {
		finalizeRankedCandidates(
			report.Current.CompletedWorkload[index].Candidates,
			compareCurrentValue,
			false,
		)
	}
}

func markRankingIncomplete(
	report *model.RankingReplayReport,
	reason string,
) {
	report.Incomplete = true
	if report.Quality.Status == model.QualityOK {
		report.Quality.Status = model.QualityPartial
	}
	report.Quality.Missing = appendUniqueRankingString(
		report.Quality.Missing,
		reason,
	)
}

func rankingEvaluationWindow(
	report model.BaselineReplayReport,
) (int, *model.BaselineTemplateWindow) {
	for index := len(report.TemplateWindows) - 1; index >= 0; index-- {
		window := &report.TemplateWindows[index]
		if window.Comparable && window.Quality.Status == model.QualityOK {
			return index, window
		}
	}
	return -1, nil
}

func rankingSnapshot(
	report model.BaselineReplayReport,
	id string,
) (model.BaselineSnapshot, bool) {
	for _, snapshot := range report.Snapshots {
		if snapshot.ID == id {
			return snapshot, true
		}
	}
	return model.BaselineSnapshot{}, false
}

func rankingSustainedCPU(
	report model.BaselineReplayReport,
	digestScopes rankingDigestScopeResolution,
) []model.RankingCandidate {
	if len(report.AttributionIntervals) == 0 {
		return []model.RankingCandidate{}
	}
	interval := report.AttributionIntervals[len(report.AttributionIntervals)-1]
	return rankingIntervalCPU(interval, digestScopes, attributionIntervalHasGap(interval.Quality))
}

func rankingIntervalCPU(interval model.AttributionIntervalReport, digestScopes rankingDigestScopeResolution, intervalGap bool) []model.RankingCandidate {
	type aggregate struct {
		identity model.RankingTemplateIdentity
		cores    float64
	}
	byTemplate := make(map[string]*aggregate)
	for _, attribution := range interval.Attributions {
		current := byTemplate[attribution.TemplateID]
		if current == nil {
			current = &aggregate{
				identity: rankingAttributionIdentity(
					attribution.TemplateID,
					digestScopes,
				),
			}
			byTemplate[attribution.TemplateID] = current
		}
		current.cores += attribution.Cores
	}
	ids := make([]string, 0, len(byTemplate))
	for id := range byTemplate {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	candidates := make([]model.RankingCandidate, 0, len(ids))
	for _, id := range ids {
		value := byTemplate[id]
		cores := value.cores
		evidenceLevel := model.RankingEvidenceHigh
		missing := []string{}
		reasons := []string{"sustained_execution_cpu_match"}
		identity := value.identity
		if strings.HasPrefix(id, "active-event:") {
			evidenceLevel = model.RankingEvidenceUnknown
			missing = appendUniqueRankingString(
				missing,
				model.RankingReasonAttributionGap,
			)
			reasons = appendUniqueRankingString(
				reasons,
				model.RankingReasonAttributionGap,
			)
		}
		if digest, ok := strings.CutPrefix(id, "mysql-digest:"); ok {
			if _, ambiguous := digestScopes.ambiguous[digest]; ambiguous {
				evidenceLevel = model.RankingEvidenceUnknown
				missing = appendUniqueRankingString(
					missing,
					model.RankingReasonAttributionGap,
				)
				reasons = appendUniqueRankingString(
					reasons,
					model.RankingReasonAttributionGap,
				)
			}
		}
		if intervalGap {
			evidenceLevel = model.RankingEvidenceUnknown
			missing = appendUniqueRankingString(
				missing,
				model.RankingReasonAttributionGap,
			)
			reasons = appendUniqueRankingString(
				reasons,
				model.RankingReasonAttributionGap,
			)
		}
		candidates = append(candidates, model.RankingCandidate{
			Template:      identity,
			Metric:        model.RankingMetricCPUCores,
			EvidenceLevel: evidenceLevel,
			CurrentValue:  &cores,
			Evidence: model.RankingEvidenceSet{
				Facts: []model.RankingEvidenceItem{{
					Code:     "sustained_execution_cpu_direct",
					WindowID: DiagnosisAttributionRangeID(interval.Sequence),
					Metric:   model.RankingMetricCPUCores,
					Value:    &cores,
				}},
				Inferences:      []model.RankingEvidenceItem{},
				Counterevidence: []model.RankingEvidenceItem{},
				Missing:         missing,
			},
			ReasonCodes: reasons,
		})
	}
	finalizeRankedCandidates(candidates, compareCurrentValue, false)
	return candidates
}

func attributionIntervalHasGap(quality model.AttributionQuality) bool {
	return quality.Status != model.QualityOK || len(quality.Flags) > 0
}

func rankingAttributionIdentity(
	templateID string,
	digestScopes rankingDigestScopeResolution,
) model.RankingTemplateIdentity {
	if digest, ok := strings.CutPrefix(templateID, "mysql-digest:"); ok {
		if identity, found := digestScopes.identities[digest]; found {
			return identity
		}
	}
	id := templateID
	return model.RankingTemplateIdentity{AttributionTemplateID: &id}
}

func rankingCurrentWorkload(
	window *model.BaselineTemplateWindow,
	metric rankingMetric,
) []model.RankingCandidate {
	if window == nil {
		return []model.RankingCandidate{}
	}
	candidates := make([]model.RankingCandidate, 0, len(window.Templates))
	for _, delta := range window.Templates {
		if delta.Metrics == nil {
			continue
		}
		value := metric.CurrentRate(*delta.Metrics)
		if !(value > 0) {
			continue
		}
		candidates = append(candidates, model.RankingCandidate{
			Template:      rankingIdentity(delta),
			Metric:        metric.Metric,
			EvidenceLevel: model.RankingEvidenceLow,
			CurrentValue:  &value,
			Evidence: model.RankingEvidenceSet{
				Facts: []model.RankingEvidenceItem{{
					Code:     "observed_current_workload",
					Metric:   metric.Metric,
					Value:    &value,
					WindowID: window.ID,
				}},
				Inferences:      []model.RankingEvidenceItem{},
				Counterevidence: []model.RankingEvidenceItem{},
				Missing:         []string{},
			},
			ReasonCodes: []string{"current_completed_workload"},
		})
	}
	finalizeRankedCandidates(candidates, compareCurrentValue, false)
	return candidates
}

type rankingNewWorkBuilder struct {
	candidate           model.RankingCandidate
	usesTruncatedMetric bool
}

func rankingColdStartNewWork(
	window model.BaselineTemplateWindow,
	windowSequence uint64,
	metrics []rankingMetric,
	support busyThreadSupportResult,
	digestScopes rankingDigestScopeResolution,
) []model.RankingCandidate {
	candidates := make([]model.RankingCandidate, 0)
	for _, delta := range window.Templates {
		if delta.Status != model.DigestChangeNewInWindow ||
			delta.Metrics == nil {
			continue
		}
		firstWindow := model.RankingWindowReference{
			ID:       window.ID,
			Sequence: windowSequence,
			EndAt:    window.EndAt.UTC(),
		}
		candidate := model.RankingCandidate{
			Template:           rankingIdentity(delta),
			EvidenceLevel:      model.RankingEvidenceUnknown,
			FirstAnomalyWindow: &firstWindow,
			Evidence: model.RankingEvidenceSet{
				Facts:           []model.RankingEvidenceItem{},
				Inferences:      []model.RankingEvidenceItem{},
				Counterevidence: []model.RankingEvidenceItem{},
				Missing: []string{
					model.RankingReasonMissingBaseline,
					model.RankingReasonRelativeUnavailable,
				},
			},
			ReasonCodes: []string{
				"new_work_in_window",
				model.RankingReasonMissingBaseline,
				model.RankingReasonRelativeUnavailable,
			},
		}
		for _, metric := range metrics {
			current := metric.CurrentRate(*delta.Metrics)
			if current <= 0 {
				continue
			}
			candidate.Dimensions = append(
				candidate.Dimensions,
				model.RankingWorkloadDimension{
					Metric:      metric.Metric,
					CurrentRate: current,
				},
			)
			value := current
			candidate.Evidence.Facts = append(
				candidate.Evidence.Facts,
				model.RankingEvidenceItem{
					Code:     "new_work_in_window",
					Metric:   metric.Metric,
					Value:    &value,
					WindowID: window.ID,
				},
			)
		}
		if len(candidate.Dimensions) == 0 {
			continue
		}
		applyBusyThreadSupport(
			&candidate,
			support,
			digestScopes,
			window.ID,
			false,
		)
		candidates = append(candidates, candidate)
	}
	finalizeRankedCandidates(candidates, compareNewWorkCandidate, true)
	return candidates
}

func rankingNewWork(
	baselineReport model.BaselineReplayReport,
	windowIndex int,
	window model.BaselineTemplateWindow,
	snapshot model.BaselineSnapshot,
	metrics []rankingMetric,
	zeroDenominators *[]string,
	support busyThreadSupportResult,
	digestScopes rankingDigestScopeResolution,
	report *model.RankingReplayReport,
) []model.RankingCandidate {
	builders := make(map[string]*rankingNewWorkBuilder)
	order := []string{}
	for _, metric := range metrics {
		if rankingMetricTruncated(snapshot, window, metric) {
			markRankingIncomplete(
				report,
				model.RankingReasonDenominatorTruncated,
			)
			for _, delta := range window.Templates {
				if delta.Metrics == nil {
					continue
				}
				current := metric.CurrentRate(*delta.Metrics)
				series, baselineComplete := rankingCandidateBaselineSeries(
					snapshot,
					delta,
					metric,
				)
				dimension := model.RankingWorkloadDimension{
					Metric:      metric.Metric,
					CurrentRate: current,
				}
				factCode := "observed_workload_with_truncated_baseline"
				factValue := current
				if baselineComplete {
					normal := median(series)
					increment := current - normal
					if increment <= 0 ||
						!EvaluateSignificantGrowth(
							current,
							series,
							metric.Minimum,
						).Triggered {
						continue
					}
					dimension.BaselineRate = floatPointer(normal)
					dimension.PositiveIncrement = floatPointer(increment)
					dimension.Significant = true
					factCode = "observed_positive_increment_with_incomplete_denominator"
					factValue = increment
				} else if current <= 0 {
					continue
				}
				key := rankingIdentityKey(delta)
				builder := builders[key]
				if builder == nil {
					builder = newRankingNewWorkBuilder(delta)
					builders[key] = builder
					order = append(order, key)
				}
				builder.usesTruncatedMetric = true
				builder.candidate.Dimensions = append(
					builder.candidate.Dimensions,
					dimension,
				)
				value := factValue
				builder.candidate.Evidence.Facts = append(
					builder.candidate.Evidence.Facts,
					model.RankingEvidenceItem{
						Code:     factCode,
						Metric:   metric.Metric,
						Value:    &value,
						WindowID: window.ID,
					},
				)
			}
			continue
		}
		increments := make([]float64, len(window.Templates))
		denominator := 0.0
		for index, delta := range window.Templates {
			if delta.Metrics == nil {
				continue
			}
			normal, hasBaseline := rankingBaselineRate(
				snapshot,
				delta,
				metric,
			)
			if !hasBaseline {
				continue
			}
			increment := math.Max(metric.CurrentRate(*delta.Metrics)-normal, 0)
			increments[index] = increment
			denominator += increment
		}
		if denominator <= 0 {
			*zeroDenominators = append(*zeroDenominators, metric.Metric)
			continue
		}
		for index, delta := range window.Templates {
			if delta.Metrics == nil {
				continue
			}
			series, baselineComplete := rankingBaselineSeries(
				snapshot,
				delta,
				metric,
			)
			if !baselineComplete {
				continue
			}
			normal := median(series)
			increment := increments[index]
			significant := EvaluateSignificantGrowth(
				metric.CurrentRate(*delta.Metrics),
				series,
				metric.Minimum,
			).Triggered
			if !significant || increment <= 0 {
				continue
			}
			share := increment / denominator
			key := rankingIdentityKey(delta)
			builder := builders[key]
			if builder == nil {
				builder = newRankingNewWorkBuilder(delta)
				builders[key] = builder
				order = append(order, key)
			}
			dimension := model.RankingWorkloadDimension{
				Metric:                 metric.Metric,
				CurrentRate:            metric.CurrentRate(*delta.Metrics),
				BaselineRate:           floatPointer(normal),
				PositiveIncrement:      floatPointer(increment),
				Significant:            true,
				PositiveIncrementShare: &share,
			}
			if metric.Metric == model.RankingMetricRowsExamined {
				if normalMetrics, ok := rankingExactRowsBaselineMetrics(
					snapshot,
					delta,
				); ok {
					if decomposition, ok := DecomposeRowsExamined(
						normalMetrics,
						*delta.Metrics,
					); ok {
						dimension.RowsExaminedDecomposition = &decomposition
					}
				}
			}
			candidate := &builder.candidate
			candidate.Dimensions = append(candidate.Dimensions, dimension)
			if dimension.RowsExaminedDecomposition != nil {
				decomposition := dimension.RowsExaminedDecomposition
				if decomposition.FrequencyContributionPerSecond < 0 {
					frequency := decomposition.FrequencyContributionPerSecond
					candidate.Evidence.Counterevidence = append(
						candidate.Evidence.Counterevidence,
						model.RankingEvidenceItem{
							Code:     "frequency_contribution_negative",
							Metric:   model.RankingMetricRowsExamined,
							Value:    &frequency,
							WindowID: window.ID,
						},
					)
				}
				if decomposition.PerCompletionContributionPerSecond > 0 {
					candidate.ReasonCodes = append(
						candidate.ReasonCodes,
						"per_completion_work_increase",
					)
				}
			}
			if candidate.MaxPositiveIncrementShare == nil ||
				share > *candidate.MaxPositiveIncrementShare {
				shareCopy := share
				candidate.MaxPositiveIncrementShare = &shareCopy
			}
			candidate.Evidence.Facts = append(
				candidate.Evidence.Facts,
				model.RankingEvidenceItem{
					Code:     "observed_positive_increment",
					Metric:   metric.Metric,
					Value:    dimension.PositiveIncrement,
					WindowID: window.ID,
				},
			)
			candidate.Evidence.Inferences = append(
				candidate.Evidence.Inferences,
				model.RankingEvidenceItem{
					Code:     "positive_increment_share",
					Metric:   metric.Metric,
					Value:    &share,
					WindowID: window.ID,
				},
			)
			candidate.ReasonCodes = append(
				candidate.ReasonCodes,
				metric.Metric+"_positive_increment",
			)
		}
	}
	candidates := make([]model.RankingCandidate, 0, len(order))
	for _, key := range order {
		candidate := builders[key].candidate
		if builder := builders[key]; builder != nil {
			firstWindow := rankingFirstAnomalyWindow(
				baselineReport,
				windowIndex,
				snapshot,
				candidate.Template,
				metrics,
			)
			candidate.FirstAnomalyWindow = &firstWindow
		}
		applyBusyThreadSupport(
			&candidate,
			support,
			digestScopes,
			window.ID,
			true,
		)
		candidate.TieSize = 1
		if builders[key].usesTruncatedMetric &&
			candidate.MaxPositiveIncrementShare == nil {
			candidate.EvidenceLevel = model.RankingEvidenceUnknown
			candidate.Evidence.Missing = appendUniqueRankingString(
				candidate.Evidence.Missing,
				model.RankingReasonDenominatorTruncated,
			)
			candidate.ReasonCodes = appendUniqueRankingString(
				candidate.ReasonCodes,
				model.RankingReasonDenominatorTruncated,
			)
		}
		candidates = append(candidates, candidate)
	}
	finalizeRankedCandidates(candidates, compareNewWorkCandidate, true)
	return candidates
}

func newRankingNewWorkBuilder(
	delta model.DigestTemplateDelta,
) *rankingNewWorkBuilder {
	return &rankingNewWorkBuilder{
		candidate: model.RankingCandidate{
			Template:      rankingIdentity(delta),
			EvidenceLevel: model.RankingEvidenceLow,
			Evidence: model.RankingEvidenceSet{
				Facts:           []model.RankingEvidenceItem{},
				Inferences:      []model.RankingEvidenceItem{},
				Counterevidence: []model.RankingEvidenceItem{},
				Missing:         []string{},
			},
			ReasonCodes: []string{},
		},
	}
}

func applyBusyThreadSupport(
	candidate *model.RankingCandidate,
	support busyThreadSupportResult,
	digestScopes rankingDigestScopeResolution,
	windowID string,
	promote bool,
) {
	if candidate.Template.Digest == nil {
		return
	}
	digest := *candidate.Template.Digest
	if _, ambiguous := digestScopes.ambiguous[digest]; ambiguous {
		candidate.EvidenceLevel = model.RankingEvidenceUnknown
		addBusyThreadSupportGap(candidate)
		return
	}
	if _, gap := support.GapDigests[digest]; gap {
		candidate.EvidenceLevel = model.RankingEvidenceUnknown
		addBusyThreadSupportGap(candidate)
		return
	}
	if support.Known {
		count := support.Counts[digest]
		candidate.BusyThreadSeconds = &count
		candidate.BusyThreadSupport = &model.RankingBusyThreadSupport{
			HitCells:                       count,
			RecognizableStatementCells:     support.RecognizableStatementCells,
			TotalBusyMixedCells:            support.TotalBusyMixedCells,
			ColdHitCells:                   support.ColdCounts[digest],
			ColdIndependentSeconds:         support.ColdIndependentSeconds[digest],
			ColdRecognizableStatementCells: support.ColdRecognizableStatementCells,
			TotalColdMixedCells:            support.TotalColdMixedCells,
		}
		supportValue := float64(count)
		candidate.Evidence.Facts = append(
			candidate.Evidence.Facts,
			model.RankingEvidenceItem{
				Code:     "observed_busy_thread_seconds",
				Value:    &supportValue,
				WindowID: windowID,
			},
		)
		if busyThreadSupportConfirmed(support, digest) {
			if _, common := support.CommonQueryColdDigests[digest]; common {
				coldCount := support.ColdCounts[digest]
				coldValue := float64(coldCount)
				candidate.Evidence.Counterevidence = append(
					candidate.Evidence.Counterevidence,
					model.RankingEvidenceItem{
						Code:     model.RankingReasonCommonQueryColdThreads,
						Value:    &coldValue,
						WindowID: windowID,
					},
				)
				candidate.ReasonCodes = appendUniqueRankingString(
					candidate.ReasonCodes,
					model.RankingReasonCommonQueryColdThreads,
				)
				return
			}
			if promote {
				candidate.EvidenceLevel = model.RankingEvidenceMedium
			}
			candidate.ReasonCodes = appendUniqueRankingString(
				candidate.ReasonCodes,
				rankingReasonBusyThreadSupportConfirmed,
			)
		} else {
			candidate.Evidence.Missing = appendUniqueRankingString(
				candidate.Evidence.Missing,
				model.RankingReasonBusySupportInsufficient,
			)
			candidate.ReasonCodes = appendUniqueRankingString(
				candidate.ReasonCodes,
				model.RankingReasonBusySupportInsufficient,
			)
		}
		return
	}
	if support.Gap {
		candidate.EvidenceLevel = model.RankingEvidenceUnknown
		addBusyThreadSupportGap(candidate)
		return
	}
	candidate.Evidence.Missing = appendUniqueRankingString(
		candidate.Evidence.Missing,
		model.RankingReasonBusySupportUnavailable,
	)
}

func addBusyThreadSupportGap(candidate *model.RankingCandidate) {
	candidate.Evidence.Missing = appendUniqueRankingString(
		candidate.Evidence.Missing,
		model.RankingReasonBusySupportUnavailable,
	)
	candidate.Evidence.Missing = appendUniqueRankingString(
		candidate.Evidence.Missing,
		model.RankingReasonAttributionGap,
	)
	candidate.ReasonCodes = appendUniqueRankingString(
		candidate.ReasonCodes,
		model.RankingReasonAttributionGap,
	)
}

func rankingBaselineSeries(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
	metric rankingMetric,
) ([]float64, bool) {
	values, ok := rankingCandidateBaselineSeries(snapshot, delta, metric)
	if ok {
		return values, true
	}
	if !metric.ZeroBaselineWhenAbsent ||
		!rankingSnapshotComplete(snapshot) ||
		rankingSnapshotHasTemplate(snapshot, delta) {
		return nil, false
	}
	return make([]float64, snapshot.TemplateValidWindows), true
}

func rankingCandidateBaselineSeries(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
	metric rankingMetric,
) ([]float64, bool) {
	for _, profile := range snapshot.Templates {
		if rankingProfileMatches(profile, delta) {
			values := metric.BaselineSeries(profile)
			if len(values) == snapshot.TemplateValidWindows {
				return append([]float64{}, values...), true
			}
			return nil, false
		}
	}
	return nil, false
}

func rankingMetricTruncated(
	snapshot model.BaselineSnapshot,
	window model.BaselineTemplateWindow,
	metric rankingMetric,
) bool {
	if snapshot.TemplateValidWindows < minimumBaselineWindows {
		return true
	}
	if len(snapshot.TemplateWindowIDs) > 0 &&
		len(snapshot.TemplateWindowIDs) != snapshot.TemplateValidWindows {
		return true
	}
	for _, delta := range window.Templates {
		if delta.Metrics == nil {
			continue
		}
		for _, profile := range snapshot.Templates {
			if !rankingProfileMatches(profile, delta) {
				continue
			}
			if len(metric.BaselineSeries(profile)) != snapshot.TemplateValidWindows {
				return true
			}
			break
		}
	}
	return false
}

func rankingBaselineRate(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
	metric rankingMetric,
) (float64, bool) {
	values, ok := rankingBaselineSeries(snapshot, delta, metric)
	if !ok || len(values) == 0 {
		return 0, false
	}
	return median(values), true
}

func rankingSnapshotComplete(snapshot model.BaselineSnapshot) bool {
	return snapshot.TemplateReady &&
		snapshot.TemplateValidWindows >= minimumBaselineWindows &&
		(len(snapshot.TemplateWindowIDs) == 0 ||
			len(snapshot.TemplateWindowIDs) == snapshot.TemplateValidWindows)
}

func rankingSnapshotHasTemplate(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
) bool {
	for _, profile := range snapshot.Templates {
		if rankingProfileMatches(profile, delta) {
			return true
		}
	}
	return false
}

func rankingExactRowsBaselineMetrics(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
) (model.DigestMetrics, bool) {
	for _, profile := range snapshot.Templates {
		if !rankingProfileMatches(profile, delta) {
			continue
		}
		totals := profile.Totals
		if totals.TotalDurationNS <= 0 || totals.CountStar == 0 {
			return model.DigestMetrics{}, false
		}
		seconds := float64(totals.TotalDurationNS) / 1e9
		if seconds <= 0 {
			return model.DigestMetrics{}, false
		}
		completionsPerSecond := float64(totals.CountStar) / seconds
		rowsPerSecond := float64(totals.SumRowsExamined) / seconds
		rowsPerCompletion := float64(totals.SumRowsExamined) /
			float64(totals.CountStar)
		return model.DigestMetrics{
			CompletionsPerSecond:      completionsPerSecond,
			RowsExaminedPerSecond:     rowsPerSecond,
			RowsExaminedPerCompletion: floatPointer(rowsPerCompletion),
		}, true
	}
	return model.DigestMetrics{}, false
}

func rankingProfileMatches(
	profile model.BaselineTemplateProfile,
	delta model.DigestTemplateDelta,
) bool {
	return profile.Scope == delta.Scope &&
		profile.Digest == delta.Digest &&
		sameRankingString(profile.Database, delta.Database)
}

func rankingIdentity(delta model.DigestTemplateDelta) model.RankingTemplateIdentity {
	digest := delta.Digest
	return model.RankingTemplateIdentity{
		Scope:          delta.Scope,
		Database:       cloneRankingString(delta.Database),
		Digest:         &digest,
		Template:       cloneRankingString(delta.Template),
		TemplateStatus: delta.TemplateStatus,
	}
}

func rankingIdentityKey(delta model.DigestTemplateDelta) string {
	database := ""
	if delta.Database != nil {
		database = *delta.Database
	}
	return string(delta.Scope) + "\x00" + database + "\x00" + delta.Digest
}

func candidateValue(candidate model.RankingCandidate) float64 {
	if candidate.CurrentValue != nil {
		return *candidate.CurrentValue
	}
	if candidate.MaxPositiveIncrementShare != nil {
		return *candidate.MaxPositiveIncrementShare
	}
	return 0
}

func compareCurrentValue(
	left model.RankingCandidate,
	right model.RankingCandidate,
) int {
	return compareFloatDesc(candidateValue(left), candidateValue(right))
}

func compareShareOnly(
	left model.RankingCandidate,
	right model.RankingCandidate,
) int {
	if left.MaxPositiveIncrementShare == nil {
		if right.MaxPositiveIncrementShare == nil {
			return 0
		}
		return 1
	}
	if right.MaxPositiveIncrementShare == nil {
		return -1
	}
	return compareFloatDesc(
		*left.MaxPositiveIncrementShare,
		*right.MaxPositiveIncrementShare,
	)
}

func compareNewWorkCandidate(
	left model.RankingCandidate,
	right model.RankingCandidate,
) int {
	if result := compareEvidenceLevel(left.EvidenceLevel, right.EvidenceLevel); result != 0 {
		return result
	}
	if result := compareFirstAnomalyWindow(
		left.FirstAnomalyWindow,
		right.FirstAnomalyWindow,
	); result != 0 {
		return result
	}
	if result := compareBusyThreadSupport(
		left.BusyThreadSeconds,
		right.BusyThreadSeconds,
	); result != 0 {
		return result
	}
	return compareShareOnly(left, right)
}

func compareEvidenceLevel(left, right string) int {
	return compareIntDesc(evidenceRank(left), evidenceRank(right))
}

func evidenceRank(value string) int {
	switch value {
	case model.RankingEvidenceHigh:
		return 3
	case model.RankingEvidenceMedium:
		return 2
	case model.RankingEvidenceLow:
		return 1
	default:
		return 0
	}
}

func compareIntDesc(left, right int) int {
	if left == right {
		return 0
	}
	if left > right {
		return -1
	}
	return 1
}

func compareFirstAnomalyWindow(
	left *model.RankingWindowReference,
	right *model.RankingWindowReference,
) int {
	if left == nil {
		if right == nil {
			return 0
		}
		return 1
	}
	if right == nil {
		return -1
	}
	if left.Sequence < right.Sequence {
		return -1
	}
	if left.Sequence > right.Sequence {
		return 1
	}
	if left.EndAt.Before(right.EndAt) {
		return -1
	}
	if left.EndAt.After(right.EndAt) {
		return 1
	}
	return 0
}

func compareBusyThreadSupport(left, right *uint64) int {
	if left == nil {
		if right == nil {
			return 0
		}
		return 1
	}
	if right == nil {
		return -1
	}
	if *left < *right {
		return 1
	}
	if *left > *right {
		return -1
	}
	return 0
}

func rankingFirstAnomalyWindow(
	report model.BaselineReplayReport,
	windowIndex int,
	snapshot model.BaselineSnapshot,
	identity model.RankingTemplateIdentity,
	metrics []rankingMetric,
) model.RankingWindowReference {
	snapshotUsable := rankingSnapshotComplete(snapshot)
	if snapshotUsable &&
		windowIndex >= 0 &&
		windowIndex < len(report.TemplateWindows) {
		evaluation := report.TemplateWindows[windowIndex]
		if evaluation.BaselineID != nil {
			for index := 0; index <= windowIndex; index++ {
				candidate := report.TemplateWindows[index]
				if !candidate.Comparable ||
					!candidate.BaselineReady ||
					candidate.Quality.Status != model.QualityOK ||
					candidate.BaselineID == nil ||
					*candidate.BaselineID != *evaluation.BaselineID {
					continue
				}
				for _, delta := range candidate.Templates {
					if !rankingDeltaMatchesIdentity(delta, identity) ||
						delta.Metrics == nil {
						continue
					}
					for _, metric := range metrics {
						series, baselineComplete :=
							rankingBaselineSeries(
								snapshot,
								delta,
								metric,
							)
						if !baselineComplete {
							continue
						}
						normal := median(series)
						current := metric.CurrentRate(*delta.Metrics)
						if current <= normal {
							continue
						}
						if EvaluateSignificantGrowth(
							current,
							series,
							metric.Minimum,
						).Triggered {
							return model.RankingWindowReference{
								ID:       candidate.ID,
								Sequence: uint64(index + 1),
								EndAt:    candidate.EndAt.UTC(),
							}
						}
					}
				}
			}
		}
	}
	if windowIndex < 0 || windowIndex >= len(report.TemplateWindows) {
		return model.RankingWindowReference{}
	}
	window := report.TemplateWindows[windowIndex]
	return model.RankingWindowReference{
		ID:       window.ID,
		Sequence: uint64(windowIndex + 1),
		EndAt:    window.EndAt.UTC(),
	}
}

func rankingDeltaMatchesIdentity(
	delta model.DigestTemplateDelta,
	identity model.RankingTemplateIdentity,
) bool {
	if identity.Digest == nil ||
		delta.Digest != *identity.Digest ||
		delta.Scope != identity.Scope ||
		!sameRankingString(delta.Database, identity.Database) {
		return false
	}
	return true
}

func compareFloatDesc(left, right float64) int {
	const tolerance = 1e-12
	if math.Abs(left-right) <= tolerance {
		return 0
	}
	if left > right {
		return -1
	}
	return 1
}

func finalizeRankedCandidates(
	candidates []model.RankingCandidate,
	compare func(model.RankingCandidate, model.RankingCandidate) int,
	downgradeTies bool,
) {
	if len(candidates) == 0 {
		return
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return compare(candidates[i], candidates[j]) < 0
	})
	tieGroup := 0
	for start := 0; start < len(candidates); {
		end := start + 1
		for end < len(candidates) &&
			compare(candidates[start], candidates[end]) == 0 {
			end++
		}
		tieGroup++
		groupID := ""
		tied := end-start > 1
		if tied {
			groupID = "tie-" + strconv.Itoa(tieGroup)
		}
		rank := end
		crossBoundary := start < 3 && end > 3
		for index := start; index < end; index++ {
			candidate := &candidates[index]
			candidate.Rank = rank
			candidate.InTopThree = rank <= 3
			candidate.Tied = tied
			candidate.TieGroup = groupID
			candidate.TieSize = end - start
			candidate.CrossesTopThreeBoundary = tied && crossBoundary
			if tied && downgradeTies {
				candidate.EvidenceLevel = model.RankingEvidenceUnknown
				candidate.Evidence.Missing = appendUniqueRankingString(
					candidate.Evidence.Missing,
					model.RankingReasonIndistinguishable,
				)
				candidate.ReasonCodes = appendUniqueRankingString(
					candidate.ReasonCodes,
					model.RankingReasonIndistinguishable,
				)
			}
		}
		start = end
	}
}

func appendUniqueRankingString(values []string, wanted string) []string {
	for _, value := range values {
		if value == wanted {
			return values
		}
	}
	return append(values, wanted)
}

func floatPointer(value float64) *float64 {
	return &value
}

func cloneRankingString(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func sameRankingString(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}
