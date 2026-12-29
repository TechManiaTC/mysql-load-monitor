package diagnosis

import (
	"slices"

	"mysql-load-monitor/internal/model"
)

type EventFocus struct {
	Window   *model.BaselineTemplateWindow
	Interval *model.AttributionIntervalReport
	CPU      []model.RankingCandidate
}

func RankDiagnosis(input RankingInput, tb DiagnosisTimebase, attribution *model.AttributionReplayReport) (model.RankingReplayReport, *EventFocus) {
	b := input.Baseline
	currentIndex, currentWindow := rankingEvaluationWindow(b)
	digestScopes := resolveRankingDigestScopes(b, input.DigestSamples)
	anchor, hasResource := eventAnchor(b, tb)
	if !hasResource {
		return buildRanking(input, currentIndex, currentWindow, digestScopes), nil
	}
	if anchor.ID == "" {
		ranking := buildRanking(input, -1, nil, digestScopes)
		markRankingIncomplete(&ranking, model.DiagnosisReasonTimeRangeUnavailable)
		return ranking, &EventFocus{}
	}
	focus := &EventFocus{}
	windowID := confirmationSample(tb.TemplateWindows, anchor)
	intervalID := confirmationSample(tb.Attribution, anchor)
	index := -1
	for i := range b.TemplateWindows {
		w := &b.TemplateWindows[i]
		if windowID != "" && w.ID == windowID && w.Comparable && w.Quality.Status == model.QualityOK {
			focus.Window = w
			index = i
			break
		}
	}
	for i := range b.AttributionIntervals {
		interval := &b.AttributionIntervals[i]
		if DiagnosisAttributionRangeID(interval.Sequence) == intervalID {
			focus.Interval = interval
			break
		}
	}
	ranking := buildRanking(input, index, focus.Window, digestScopes)
	if focus.Interval == nil && len(b.AttributionIntervals) > 0 {
		markRankingIncomplete(&ranking, model.RankingReasonAttributionGap)
	}
	if focus.Interval != nil {
		focus.CPU = rankingIntervalCPU(*focus.Interval, digestScopes, eventCPUGap(*focus.Interval, attribution))
	}
	return ranking, focus
}

func eventAnchor(b model.BaselineReplayReport, tb DiagnosisTimebase) (DiagnosisTimeRange, bool) {
	if len(b.Events) == 0 {
		return DiagnosisTimeRange{}, false
	}
	event := b.Events[len(b.Events)-1]
	for _, kind := range []string{model.BaselineBranchCPU, model.BaselineBranchWorkload} {
		var first DiagnosisTimeRange
		present := false
		for _, branch := range b.Branches {
			if branch.Kind != kind || !slices.Contains(event.BranchIDs, branch.ID) {
				continue
			}
			present = true
			timing, ok := diagnosisBranchTimingByID(tb.Branches, branch.ID)
			if !ok || timing.StartedMonoNS == nil || timing.ConfirmedMonoNS == nil ||
				*timing.StartedMonoNS < 0 || *timing.ConfirmedMonoNS <= *timing.StartedMonoNS {
				return DiagnosisTimeRange{}, true
			}
			if first.ID == "" || *timing.ConfirmedMonoNS < first.EndMonoNS {
				first = DiagnosisTimeRange{ID: branch.ID, StartMonoNS: *timing.StartedMonoNS, EndMonoNS: *timing.ConfirmedMonoNS}
			}
		}
		if present {
			return first, true
		}
	}
	return DiagnosisTimeRange{}, false
}

func confirmationSample(ranges []DiagnosisTimeRange, anchor DiagnosisTimeRange) string {
	var id string
	var best int64
	for _, r := range ranges {
		if r.StartMonoNS < 0 || r.EndMonoNS <= r.StartMonoNS || r.StartMonoNS >= anchor.EndMonoNS || r.EndMonoNS <= anchor.StartMonoNS {
			continue
		}
		distance := r.EndMonoNS - anchor.EndMonoNS
		if distance < 0 {
			distance = -distance
		}
		if id == "" || distance < best {
			best = distance
			id = r.ID
		}
	}
	return id
}

func eventCPUGap(interval model.AttributionIntervalReport, attribution *model.AttributionReplayReport) bool {
	q := interval.Quality
	if !attributionIntervalHasGap(q) {
		return false
	}
	if attribution == nil || q.Status != model.QualityPartial || len(q.Missing) > 0 || q.GapNS != nil {
		return true
	}
	mappingDrift := false
	accountingMismatch := false
	for _, flag := range q.Flags {
		switch flag {
		case model.AttributionFlagMappingDrift:
			if mappingDrift {
				return true
			}
			mappingDrift = true
		case model.FlagAccountingMismatch:
			if accountingMismatch {
				return true
			}
			accountingMismatch = true
		default:
			return true
		}
	}
	if !mappingDrift ||
		(accountingMismatch && !boundedProcessAccountingMismatch(interval)) {
		return true
	}
	for i, round := range attribution.Rounds {
		if round.Sequence != interval.Sequence || i == 0 {
			continue
		}
		previous := attribution.Rounds[i-1]
		if previous.Sequence+1 != round.Sequence || !previous.Complete || !round.Complete ||
			previous.Quality.Status != model.QualityOK || round.Quality.Status != model.QualityOK {
			return true
		}
		for _, a := range interval.Attributions {
			if !confirmedExecution(previous, a) || !confirmedExecution(round, a) {
				return true
			}
		}
		return false
	}
	return true
}

func boundedProcessAccountingMismatch(interval model.AttributionIntervalReport) bool {
	if interval.ThreadQuantizationNS != nil ||
		interval.ProcessTotalQuantizationNS == nil ||
		*interval.ProcessTotalQuantizationNS == 0 ||
		interval.ReconciliationErrorNS == nil ||
		*interval.ReconciliationErrorNS == 0 ||
		*interval.ReconciliationErrorNS > *interval.ProcessTotalQuantizationNS {
		return false
	}
	return true
}

func confirmedExecution(round model.AttributionRoundReport, a model.ExecutionCPUAttribution) bool {
	for _, obs := range round.ActiveExecutions {
		if a.ExecutionID != "" && obs.ExecutionID == a.ExecutionID &&
			obs.ThreadID == a.ThreadID && obs.EventID == a.EventID && obs.MappingStatus == model.MappingStatusConfirmed {
			return true
		}
	}
	return false
}
