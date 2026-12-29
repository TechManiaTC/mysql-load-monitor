package replay

import (
	"sort"

	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

func ReplayDigest(value model.DigestReplayRecord) (model.DigestReplayReport, error) {
	if err := recordpkg.ValidateDigest(value); err != nil {
		return model.DigestReplayReport{}, err
	}
	report := model.DigestReplayReport{
		SchemaVersion:     value.SchemaVersion,
		RuleVersion:       value.RuleVersion,
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		TargetDatabase:    value.TargetDatabase,
		Intervals:         make([]model.DigestIntervalReport, 0, max(0, len(value.Samples)-1)),
	}
	baselineIndex := -1
	if len(value.Samples) > 0 &&
		value.Samples[0].Complete &&
		value.Samples[0].ServerGeneration != nil {
		baselineIndex = 0
	}
	for index := 1; index < len(value.Samples); index++ {
		previous := value.Samples[index-1]
		current := value.Samples[index]
		interval := model.DigestIntervalReport{
			Sequence: current.Sequence,
			StartAt:  previous.CapturedAt.UTC(),
			EndAt:    current.CapturedAt.UTC(),
			Quality:  model.DigestQuality{Status: model.QualityOK, Flags: []string{}, Missing: []string{}},
		}
		interval.Quality.Missing = append(
			interval.Quality.Missing,
			previous.Quality.Missing...,
		)
		interval.Quality.Missing = append(
			interval.Quality.Missing,
			current.Quality.Missing...,
		)
		if len(interval.Quality.Missing) > 0 {
			markDigestPartial(&interval.Quality)
		}
		validInterval := previous.MonotonicNS >= 0 &&
			current.MonotonicNS >= 0 &&
			current.MonotonicNS > previous.MonotonicNS
		var intervalNS int64
		gap := false
		if validInterval {
			intervalNS = current.MonotonicNS - previous.MonotonicNS
			interval.ActualIntervalNS = &intervalNS
			if value.RequestedIntervalNS > 0 &&
				intervalNS > value.RequestedIntervalNS &&
				intervalNS-value.RequestedIntervalNS > value.RequestedIntervalNS {
				gapNS := intervalNS - value.RequestedIntervalNS
				interval.Quality.GapNS = &gapNS
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.DigestFlagSamplingGap,
				)
				interval.Quality.Status = model.QualityPartial
				gap = true
			}
		} else {
			interval.Quality.Status = model.QualityInvalid
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagMonotonicRegression,
			)
		}
		interval.Templates = []model.DigestTemplateDelta{}
		interval.Capacity = digestCapacityReport(current)
		interval.GapClues = digestGapClueTotals(current)
		if interval.Capacity.CommonBucketObserved {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagDigestOverflowObserved,
			)
			markDigestPartial(&interval.Quality)
		}
		if interval.Capacity.DigestsSize != nil &&
			*interval.Capacity.DigestsSize > 0 &&
			interval.Capacity.ObservedEntries >= *interval.Capacity.DigestsSize {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagSummaryCapacityReached,
			)
			markDigestPartial(&interval.Quality)
		}
		if previous.ServerGeneration == nil || current.ServerGeneration == nil {
			interval.Quality.Missing = append(
				interval.Quality.Missing,
				model.DigestReasonServerGenerationUnavailable,
			)
			markDigestPartial(&interval.Quality)
		}
		if !current.Complete {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagIncompleteSnapshot,
			)
			markDigestPartial(&interval.Quality)
		} else if baselineIndex != index-1 {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagBaselineRebuilt,
			)
			markDigestPartial(&interval.Quality)
		} else if !validInterval || gap {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagBaselineRebuilt,
			)
			markDigestPartial(&interval.Quality)
		} else if previous.ServerGeneration == nil ||
			current.ServerGeneration == nil {
			interval.Quality.Missing = append(
				interval.Quality.Missing,
				model.DigestReasonServerGenerationUnavailable,
			)
			markDigestPartial(&interval.Quality)
		} else if !model.SameDigestServerGeneration(
			previous.ServerGeneration,
			current.ServerGeneration,
		) {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.DigestFlagServerGenerationChanged,
				model.DigestFlagBaselineRebuilt,
			)
			markDigestPartial(&interval.Quality)
		} else {
			clues, clueRegressed := evaluateDigestGapClueDeltas(previous, current)
			interval.GapClues = clues
			if clueRegressed {
				markDigestPartial(&interval.Quality)
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.DigestFlagGapClueCounterRegression,
				)
			}
			appendDigestGapClueIncrementFlags(&interval, previous, current)
			templates, regressed, templateMissing, firstObserved := diffDigestTemplates(
				previous,
				current,
				intervalNS,
			)
			interval.Templates = templates
			commonBucket, commonRegressed, commonMissing, commonFirstObserved :=
				diffDigestCommonBucket(previous, current, intervalNS)
			interval.CommonBucket = commonBucket
			regressed = regressed || commonRegressed
			templateMissing = templateMissing || commonMissing
			firstObserved = firstObserved || commonFirstObserved
			if regressed {
				markDigestPartial(&interval.Quality)
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.DigestFlagCounterRegression,
				)
			}
			if templateMissing {
				markDigestPartial(&interval.Quality)
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.DigestFlagTemplateMissing,
				)
			}
			if firstObserved {
				markDigestPartial(&interval.Quality)
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.DigestFlagTemplateFirstObserved,
				)
			}
		}
		interval.Quality.Flags = normalizeStrings(interval.Quality.Flags)
		interval.Quality.Missing = normalizeStrings(interval.Quality.Missing)
		if current.Complete && current.ServerGeneration != nil {
			baselineIndex = index
		} else {
			baselineIndex = -1
		}
		report.Intervals = append(report.Intervals, interval)
	}
	return report, nil
}

func digestCapacityReport(sample model.DigestSample) model.DigestCapacityReport {
	report := model.DigestCapacityReport{
		DigestsSize:     cloneUint64(sample.Capacity.DigestsSize),
		MaxDigestLength: cloneUint64(sample.Capacity.MaxDigestLength),
		ObservedEntries: uint64(len(sample.Entries)),
	}
	for _, entry := range sample.Entries {
		if entry.Digest != nil {
			report.NamedDigestEntries++
			continue
		}
		if entry.Counters.CountStar > 0 {
			report.CommonBucketObserved = true
		}
	}
	return report
}

func digestGapClueTotals(sample model.DigestSample) model.DigestGapClueReport {
	return model.DigestGapClueReport{
		QueryCacheHitsTotal:            cloneUint64(sample.GapClues.QueryCacheHits),
		PreparedStatementExecutesTotal: cloneUint64(sample.GapClues.PreparedStatementExecutes),
		DigestLostTotal:                cloneUint64(sample.GapClues.DigestLost),
	}
}

func evaluateDigestGapClueDeltas(
	previous model.DigestSample,
	current model.DigestSample,
) (model.DigestGapClueReport, bool) {
	report := digestGapClueTotals(current)
	regressed := false
	report.QueryCacheHitsDelta, regressed = subtractOptionalUint64(
		previous.GapClues.QueryCacheHits,
		current.GapClues.QueryCacheHits,
		regressed,
	)
	report.PreparedStatementExecutesDelta, regressed = subtractOptionalUint64(
		previous.GapClues.PreparedStatementExecutes,
		current.GapClues.PreparedStatementExecutes,
		regressed,
	)
	report.DigestLostDelta, regressed = subtractOptionalUint64(
		previous.GapClues.DigestLost,
		current.GapClues.DigestLost,
		regressed,
	)
	return report, regressed
}

func subtractOptionalUint64(
	before *uint64,
	after *uint64,
	regressed bool,
) (*uint64, bool) {
	if before == nil || after == nil {
		return nil, regressed
	}
	if *after < *before {
		return nil, true
	}
	delta := *after - *before
	return &delta, regressed
}

func appendDigestGapClueIncrementFlags(
	interval *model.DigestIntervalReport,
	previous model.DigestSample,
	current model.DigestSample,
) {
	if previous.GapClues.QueryCacheHits != nil &&
		current.GapClues.QueryCacheHits != nil &&
		*current.GapClues.QueryCacheHits > *previous.GapClues.QueryCacheHits {
		interval.Quality.Flags = append(
			interval.Quality.Flags,
			model.DigestFlagQueryCacheHitsIncrement,
		)
		markDigestPartial(&interval.Quality)
	}
	if previous.GapClues.PreparedStatementExecutes != nil &&
		current.GapClues.PreparedStatementExecutes != nil &&
		*current.GapClues.PreparedStatementExecutes >
			*previous.GapClues.PreparedStatementExecutes {
		interval.Quality.Flags = append(
			interval.Quality.Flags,
			model.DigestFlagPreparedStatementExecuteIncrement,
		)
		markDigestPartial(&interval.Quality)
	}
	if previous.GapClues.DigestLost != nil &&
		current.GapClues.DigestLost != nil &&
		*current.GapClues.DigestLost > *previous.GapClues.DigestLost {
		interval.Quality.Flags = append(
			interval.Quality.Flags,
			model.DigestFlagDigestLostIncrement,
		)
		markDigestPartial(&interval.Quality)
	}
}

func diffDigestCommonBucket(
	previous model.DigestSample,
	current model.DigestSample,
	intervalNS int64,
) (*model.DigestBucketDelta, bool, bool, bool) {
	before, hasBefore := digestCommonEntry(previous.Entries)
	after, hasAfter := digestCommonEntry(current.Entries)
	if !hasBefore && !hasAfter {
		return nil, false, false, false
	}
	var beforePointer, afterPointer *model.DigestEntry
	if hasBefore {
		beforePointer = &before
	}
	if hasAfter {
		afterPointer = &after
	}
	diff := model.DiffDigestEntry(
		beforePointer,
		afterPointer,
		previous.ServerTimeUnixUS,
		current.ServerTimeUnixUS,
	)
	result := &model.DigestBucketDelta{Status: diff.Status}
	if diff.Delta != nil {
		result.Delta = diff.Delta
		metrics := calculateDigestMetrics(*diff.Delta, intervalNS)
		result.Metrics = &metrics
	}
	switch diff.Status {
	case model.DigestChangeMissingInCurrent:
		return result, false, true, false
	case model.DigestChangeFirstObserved:
		return result, false, false, true
	case model.DigestChangeCounterRegression:
		return result, true, false, false
	}
	return &model.DigestBucketDelta{
		Status:  result.Status,
		Delta:   result.Delta,
		Metrics: result.Metrics,
	}, false, false, false
}

func digestCommonEntry(entries []model.DigestEntry) (model.DigestEntry, bool) {
	for _, entry := range entries {
		if entry.Digest == nil {
			return entry, true
		}
	}
	return model.DigestEntry{}, false
}

func markDigestPartial(quality *model.DigestQuality) {
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

type digestKey struct {
	scope    model.DigestScope
	database string
	digest   string
}

func diffDigestTemplates(
	previous model.DigestSample,
	current model.DigestSample,
	intervalNS int64,
) ([]model.DigestTemplateDelta, bool, bool, bool) {
	previousByKey := digestEntriesByKey(previous.Entries)
	currentByKey := digestEntriesByKey(current.Entries)
	allKeys := make(map[digestKey]struct{}, len(previousByKey)+len(currentByKey))
	for key := range previousByKey {
		allKeys[key] = struct{}{}
	}
	for key := range currentByKey {
		allKeys[key] = struct{}{}
	}
	keys := make([]digestKey, 0, len(allKeys))
	for key := range allKeys {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		return digestKeyLess(keys[i], keys[j])
	})
	output := make([]model.DigestTemplateDelta, 0, len(keys))
	regressed := false
	templateMissing := false
	firstObserved := false
	for _, key := range keys {
		before, hasBefore := previousByKey[key]
		after, hasAfter := currentByKey[key]
		var beforePointer, afterPointer *model.DigestEntry
		if hasBefore {
			beforePointer = &before
		}
		if hasAfter {
			afterPointer = &after
		}
		diff := model.DiffDigestEntry(
			beforePointer,
			afterPointer,
			previous.ServerTimeUnixUS,
			current.ServerTimeUnixUS,
		)
		switch diff.Status {
		case model.DigestChangeMissingInCurrent:
			templateMissing = true
			output = append(output, model.DigestTemplateDelta{
				Scope:          before.Scope,
				Database:       cloneString(before.Database),
				Digest:         key.digest,
				Template:       cloneString(before.Template),
				TemplateStatus: before.TemplateStatus,
				Status:         diff.Status,
			})
			continue
		case model.DigestChangeFirstObserved:
			firstObserved = true
			output = append(output, model.DigestTemplateDelta{
				Scope:          after.Scope,
				Database:       cloneString(after.Database),
				Digest:         key.digest,
				Template:       cloneString(after.Template),
				TemplateStatus: after.TemplateStatus,
				Status:         diff.Status,
			})
			continue
		case model.DigestChangeCounterRegression:
			regressed = true
			output = append(output, model.DigestTemplateDelta{
				Scope:          after.Scope,
				Database:       cloneString(after.Database),
				Digest:         key.digest,
				Template:       cloneString(after.Template),
				TemplateStatus: after.TemplateStatus,
				Status:         diff.Status,
			})
			continue
		}
		metrics := calculateDigestMetrics(*diff.Delta, intervalNS)
		output = append(output, model.DigestTemplateDelta{
			Scope:          after.Scope,
			Database:       cloneString(after.Database),
			Digest:         key.digest,
			Template:       cloneString(after.Template),
			TemplateStatus: after.TemplateStatus,
			Status:         diff.Status,
			Delta:          diff.Delta,
			Metrics:        &metrics,
		})
	}
	return output, regressed, templateMissing, firstObserved
}

func digestEntriesByKey(entries []model.DigestEntry) map[digestKey]model.DigestEntry {
	output := make(map[digestKey]model.DigestEntry, len(entries))
	for _, entry := range entries {
		if entry.Digest == nil {
			continue
		}
		key := digestKey{scope: entry.Scope, digest: *entry.Digest}
		if entry.Database != nil {
			key.database = *entry.Database
		}
		output[key] = entry
	}
	return output
}

func digestKeyLess(left, right digestKey) bool {
	if left.scope != right.scope {
		return left.scope < right.scope
	}
	if left.database != right.database {
		return left.database < right.database
	}
	return left.digest < right.digest
}

func calculateDigestMetrics(delta model.DigestCounterDelta, intervalNS int64) model.DigestMetrics {
	seconds := float64(intervalNS) / 1e9
	metrics := model.DigestMetrics{
		CompletionsPerSecond:   float64(delta.CountStar) / seconds,
		RowsExaminedPerSecond:  float64(delta.SumRowsExamined) / seconds,
		RowsSentPerSecond:      float64(delta.SumRowsSent) / seconds,
		RowsAffectedPerSecond:  float64(delta.SumRowsAffected) / seconds,
		SortRowsPerSecond:      float64(delta.SumSortRows) / seconds,
		TmpDiskTablesPerSecond: float64(delta.SumCreatedTmpDiskTables) / seconds,
		NoIndexUsedPerSecond:   float64(delta.SumNoIndexUsed) / seconds,
		ErrorsPerSecond:        float64(delta.SumErrors) / seconds,
	}
	if delta.CountStar > 0 {
		count := float64(delta.CountStar)
		m := &metrics
		m.RowsExaminedPerCompletion = floatPointer(float64(delta.SumRowsExamined) / count)
		m.RowsSentPerCompletion = floatPointer(float64(delta.SumRowsSent) / count)
		m.RowsAffectedPerCompletion = floatPointer(float64(delta.SumRowsAffected) / count)
		m.SortRowsPerCompletion = floatPointer(float64(delta.SumSortRows) / count)
		m.TmpDiskTablesPerCompletion = floatPointer(float64(delta.SumCreatedTmpDiskTables) / count)
		m.NoIndexUsedPerCompletion = floatPointer(float64(delta.SumNoIndexUsed) / count)
		m.ErrorsPerCompletion = floatPointer(float64(delta.SumErrors) / count)
		if delta.SumTimerWaitPS != nil && *delta.SumTimerWaitPS > 0 {
			m.AverageDurationMilliseconds = floatPointer(float64(*delta.SumTimerWaitPS) / count / 1e9)
		}
	}
	return metrics
}

func cloneString(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func floatPointer(value float64) *float64 {
	return &value
}
