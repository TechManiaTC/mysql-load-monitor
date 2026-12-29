package replay

import (
	"fmt"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
)

const (
	baselineComparableMinNS = int64(8 * time.Second)
	baselineComparableMaxNS = int64(12 * time.Second)
)

type baselineDigestGroup struct {
	startAt     time.Time
	endAt       time.Time
	startMonoNS int64
	endMonoNS   int64
	durationNS  int64
	tier        string
	reason      string
	sequences   []uint64
	templates   map[digestKey]*baselineDigestTemplateAccumulator
	common      *baselineDigestBucketAccumulator
}

type baselineSpan struct {
	startNS int64
	endNS   int64
}

type baselineDigestTemplateAccumulator struct {
	scope          model.DigestScope
	database       *string
	digest         string
	template       *string
	templateStatus model.DigestTemplateStatus
	delta          model.DigestCounterDelta
	timerComplete  bool
	newInWindow    bool
}

type baselineDigestBucketAccumulator struct {
	delta         model.DigestCounterDelta
	timerComplete bool
	newInWindow   bool
}

func buildBaselineTemplateWindows(
	report model.DigestReplayReport,
	samples []model.DigestSample,
	sampling baselineSamplingSchedule,
) ([]model.BaselineTemplateWindow, []baselineSpan) {
	windows := make([]model.BaselineTemplateWindow, 0)
	spans := make([]baselineSpan, 0)
	var group *baselineDigestGroup
	appendWindow := func(window model.BaselineTemplateWindow, span baselineSpan) {
		window.ID = fmt.Sprintf("digest-%d", len(windows)+1)
		windows = append(windows, window)
		spans = append(spans, span)
	}
	flush := func(forceNonComparable bool) {
		if group == nil {
			return
		}
		comparable := !forceNonComparable &&
			group.durationNS >= baselineComparableMinNS &&
			group.durationNS <= baselineComparableMaxNS
		appendWindow(
			finalizeBaselineDigestGroup(*group, comparable),
			baselineSpan{startNS: group.startMonoNS, endNS: group.endMonoNS},
		)
		group = nil
	}
	continuity := baselineMonoContinuity{}
	for index, interval := range report.Intervals {
		span := baselineSpan{
			startNS: samples[index].MonotonicNS,
			endNS:   samples[index+1].MonotonicNS,
		}
		tier, reason := sampling.at(span.startNS, interval.StartAt)
		quality := cloneDigestQualityValue(interval.Quality)
		valid := baselineDigestIntervalValid(interval)
		if !baselineDigestIntervalSequencesValid(interval, samples, index) {
			valid = false
			markBaselineDigestGap(&quality, model.DigestFlagSamplingGap, nil)
		}
		observed, continuityReason, gapNS := continuity.observe(
			span.startNS,
			span.endNS,
			valid,
		)
		if !observed {
			valid = false
			if continuityReason != "" {
				markBaselineDigestGap(&quality, continuityReason, gapNS)
			}
		}
		if !valid {
			flush(true)
			appendWindow(model.BaselineTemplateWindow{
				StartAt:                 interval.StartAt.UTC(),
				EndAt:                   interval.EndAt.UTC(),
				ActualDurationNS:        digestIntervalDuration(interval),
				ScaleTargetNS:           baselineComparableWindowNS,
				Comparable:              false,
				Healthy:                 false,
				SamplingTier:            tier,
				SamplingReason:          reason,
				SourceIntervalSequences: []uint64{interval.Sequence},
				Quality:                 quality,
				Templates:               []model.DigestTemplateDelta{},
			}, span)
			continue
		}
		if group == nil ||
			group.tier != tier ||
			group.endMonoNS != span.startNS {
			flush(true)
			group = &baselineDigestGroup{
				startAt:     interval.StartAt.UTC(),
				endAt:       interval.StartAt.UTC(),
				startMonoNS: span.startNS,
				endMonoNS:   span.startNS,
				tier:        tier,
				reason:      reason,
				sequences:   []uint64{},
				templates:   make(map[digestKey]*baselineDigestTemplateAccumulator),
			}
		}
		group.durationNS += digestIntervalDuration(interval)
		group.endAt = interval.EndAt.UTC()
		group.endMonoNS = span.endNS
		group.sequences = append(group.sequences, interval.Sequence)
		mergeBaselineDigestInterval(group, interval)
		singleComparableInterval := len(group.sequences) == 1 &&
			group.durationNS >= baselineComparableMinNS &&
			group.durationNS <= baselineComparableMaxNS
		if group.durationNS >= baselineComparableWindowNS ||
			singleComparableInterval {
			flush(false)
		}
	}
	flush(true)
	return windows, spans
}

func baselineDigestIntervalSequencesValid(
	interval model.DigestIntervalReport,
	samples []model.DigestSample,
	index int,
) bool {
	if index < 0 || index+1 >= len(samples) {
		return false
	}
	startSequence := samples[index].Sequence
	endSequence := samples[index+1].Sequence
	return startSequence > 0 &&
		endSequence > startSequence &&
		endSequence-startSequence == 1 &&
		interval.Sequence == endSequence
}

func markBaselineDigestGap(
	quality *model.DigestQuality,
	flag string,
	gapNS *int64,
) {
	if !containsString(quality.Flags, flag) {
		quality.Flags = append(quality.Flags, flag)
	}
	quality.Flags = normalizeStrings(quality.Flags)
	if gapNS != nil && *gapNS > 0 && quality.GapNS == nil {
		copyGap := *gapNS
		quality.GapNS = &copyGap
	}
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func baselineDigestIntervalValid(interval model.DigestIntervalReport) bool {
	if interval.ActualIntervalNS == nil || *interval.ActualIntervalNS <= 0 {
		return false
	}
	if interval.Quality.Status != model.QualityOK ||
		len(interval.Quality.Flags) != 0 ||
		len(interval.Quality.Missing) != 0 ||
		interval.Quality.GapNS != nil {
		return false
	}
	return true
}

func digestIntervalDuration(interval model.DigestIntervalReport) int64 {
	if interval.ActualIntervalNS != nil && *interval.ActualIntervalNS > 0 {
		return *interval.ActualIntervalNS
	}
	return 0
}

func mergeBaselineDigestInterval(
	group *baselineDigestGroup,
	interval model.DigestIntervalReport,
) {
	for _, delta := range interval.Templates {
		if delta.Delta == nil || delta.Metrics == nil {
			continue
		}
		key := digestKey{scope: delta.Scope, digest: delta.Digest}
		if delta.Database != nil {
			key.database = *delta.Database
		}
		accumulator := group.templates[key]
		if accumulator == nil {
			accumulator = &baselineDigestTemplateAccumulator{
				scope:          delta.Scope,
				database:       cloneString(delta.Database),
				digest:         delta.Digest,
				template:       cloneString(delta.Template),
				templateStatus: delta.TemplateStatus,
				timerComplete:  true,
			}
			group.templates[key] = accumulator
		}
		accumulateDigestCounterDelta(&accumulator.delta, &accumulator.timerComplete, delta.Delta)
		if delta.Status == model.DigestChangeNewInWindow {
			accumulator.newInWindow = true
		}
	}
	if interval.CommonBucket != nil && interval.CommonBucket.Delta != nil {
		if group.common == nil {
			group.common = &baselineDigestBucketAccumulator{timerComplete: true}
		}
		accumulateDigestCounterDelta(
			&group.common.delta,
			&group.common.timerComplete,
			interval.CommonBucket.Delta,
		)
		if interval.CommonBucket.Status == model.DigestChangeNewInWindow {
			group.common.newInWindow = true
		}
	}
}

func accumulateDigestCounterDelta(
	total *model.DigestCounterDelta,
	timerComplete *bool,
	value *model.DigestCounterDelta,
) {
	total.CountStar += value.CountStar
	total.SumRowsExamined += value.SumRowsExamined
	total.SumRowsSent += value.SumRowsSent
	total.SumRowsAffected += value.SumRowsAffected
	total.SumSortRows += value.SumSortRows
	total.SumCreatedTmpDiskTables += value.SumCreatedTmpDiskTables
	total.SumNoIndexUsed += value.SumNoIndexUsed
	total.SumErrors += value.SumErrors
	if value.SumTimerWaitPS == nil {
		*timerComplete = false
	} else if *timerComplete {
		if total.SumTimerWaitPS == nil {
			valueCopy := *value.SumTimerWaitPS
			total.SumTimerWaitPS = &valueCopy
		} else {
			*total.SumTimerWaitPS += *value.SumTimerWaitPS
		}
	}
}

func finalizeBaselineDigestGroup(
	group baselineDigestGroup,
	comparable bool,
) model.BaselineTemplateWindow {
	keys := make([]digestKey, 0, len(group.templates))
	for key := range group.templates {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		return digestKeyLess(keys[i], keys[j])
	})
	templates := make([]model.DigestTemplateDelta, 0, len(keys))
	for _, key := range keys {
		accumulator := group.templates[key]
		delta := accumulator.delta
		if !accumulator.timerComplete {
			delta.SumTimerWaitPS = nil
		}
		metrics := calculateDigestMetrics(delta, group.durationNS)
		status := model.DigestChangeUpdated
		if accumulator.newInWindow {
			status = model.DigestChangeNewInWindow
		}
		templates = append(templates, model.DigestTemplateDelta{
			Scope:          accumulator.scope,
			Database:       cloneString(accumulator.database),
			Digest:         accumulator.digest,
			Template:       cloneString(accumulator.template),
			TemplateStatus: accumulator.templateStatus,
			Status:         status,
			Delta:          &delta,
			Metrics:        &metrics,
		})
	}
	var common *model.DigestBucketDelta
	if group.common != nil {
		delta := group.common.delta
		if !group.common.timerComplete {
			delta.SumTimerWaitPS = nil
		}
		metrics := calculateDigestMetrics(delta, group.durationNS)
		status := model.DigestChangeUpdated
		if group.common.newInWindow {
			status = model.DigestChangeNewInWindow
		}
		common = &model.DigestBucketDelta{
			Status:  status,
			Delta:   &delta,
			Metrics: &metrics,
		}
	}
	return model.BaselineTemplateWindow{
		StartAt:                 group.startAt,
		EndAt:                   group.endAt,
		ActualDurationNS:        group.durationNS,
		ScaleTargetNS:           baselineComparableWindowNS,
		Comparable:              comparable,
		Healthy:                 comparable,
		SamplingTier:            group.tier,
		SamplingReason:          group.reason,
		SourceIntervalSequences: append([]uint64{}, group.sequences...),
		Quality: model.DigestQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Templates:    templates,
		CommonBucket: common,
	}
}

func cloneDigestQualityValue(value model.DigestQuality) model.DigestQuality {
	return model.DigestQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
		GapNS:   cloneInt64(value.GapNS),
	}
}
