package replay

import (
	"sort"
	"strings"

	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

func ReplaySource(value model.SourceReplayRecord) (model.SourceReplayReport, error) {
	if err := recordpkg.ValidateSource(value); err != nil {
		return model.SourceReplayReport{}, err
	}
	report := model.SourceReplayReport{
		SchemaVersion:     value.SchemaVersion,
		RuleVersion:       value.RuleVersion,
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		TargetDatabase:    value.TargetDatabase,
		ObservationState:  model.SourceObservationStateObserved,
		Quality: model.SourceQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Templates: []model.SourceTemplateReport{},
	}

	generationKeys := resolveSourceGenerationKeys(value.Samples)
	unique := make(map[sourceExecutionKey]model.SourceObservation)
	overlapDeduplicated := false
	for sampleIndex, sample := range value.Samples {
		for _, observation := range sample.Observations {
			key := sourceExecutionKeyFor(
				generationKeys[sampleIndex],
				sampleIndex,
				observation,
			)
			existing, exists := unique[key]
			if !exists {
				unique[key] = observation
				continue
			}
			overlapDeduplicated = true
			merged, conflictFlags := mergeSourceObservation(existing, observation)
			unique[key] = merged
			for _, flag := range conflictFlags {
				report.Quality.Flags = appendUniqueSourceString(
					report.Quality.Flags,
					flag,
				)
				if report.Quality.Status != model.QualityInvalid {
					report.Quality.Status = model.QualityPartial
				}
			}
		}
	}
	if overlapDeduplicated {
		report.Quality.Flags = append(
			report.Quality.Flags,
			model.SourceFlagHistoryOverlapDeduplicated,
		)
	}
	report.Coverage.Current = aggregateSourceAvailability(value.Samples, func(sample model.SourceSample) model.SourceAvailability {
		return sample.Coverage.Current
	})
	report.Coverage.History = aggregateSourceAvailability(value.Samples, func(sample model.SourceSample) model.SourceAvailability {
		return sample.Coverage.History
	})
	report.Coverage.HistoryLong = aggregateSourceAvailability(value.Samples, func(sample model.SourceSample) model.SourceAvailability {
		return sample.Coverage.HistoryLong
	})
	report.Coverage.StatementInstruments = aggregateSourceAvailability(
		value.Samples,
		func(sample model.SourceSample) model.SourceAvailability {
			return sample.Coverage.StatementInstruments
		},
	)
	report.Coverage.ThreadInstrumentation = aggregateSourceAvailability(
		value.Samples,
		func(sample model.SourceSample) model.SourceAvailability {
			return sample.Coverage.ThreadInstrumentation
		},
	)
	report.Coverage.ThreadHistory = aggregateSourceAvailability(
		value.Samples,
		func(sample model.SourceSample) model.SourceAvailability {
			return sample.Coverage.ThreadHistory
		},
	)
	mergeSourceSampleQuality(&report.Quality, value.Samples)
	analyzeSourceCoverage(&report, value.Samples, generationKeys)
	report.Templates = buildSourceTemplates(unique)
	if len(unique) == 0 {
		if sourceReportCoverageComplete(value.Samples, report.Coverage, generationKeys) {
			report.ObservationState = model.SourceObservationStateConfirmedZero
		} else if !sourceAnyEvidenceAvailable(value.Samples) {
			report.ObservationState = model.SourceObservationStateEvidenceUnavailable
			report.Quality.Status = model.QualityUnavailable
			report.Quality.Flags = appendUniqueSourceString(
				report.Quality.Flags,
				model.SourceFlagEvidenceUnavailable,
			)
		} else {
			report.ObservationState = model.SourceObservationStateCoverageIncomplete
			if report.Quality.Status == model.QualityOK {
				report.Quality.Status = model.QualityPartial
			}
			report.Quality.Flags = appendUniqueSourceString(
				report.Quality.Flags,
				model.SourceFlagCoverageIncomplete,
			)
		}
	}
	return report, nil
}

func sourceReportCoverageComplete(
	samples []model.SourceSample,
	coverage model.SourceCoverageReport,
	generationKeys []sourceGenerationKey,
) bool {
	return sourceCoverageComplete(samples) &&
		sourceGenerationStable(samples, generationKeys) &&
		!coverage.HistoryRingFull &&
		!coverage.HistoryLongRingFull &&
		(coverage.QueryCacheHitsDelta == nil || *coverage.QueryCacheHitsDelta == 0) &&
		(coverage.PreparedStatementExecutesDelta == nil ||
			*coverage.PreparedStatementExecutesDelta == 0)
}

func analyzeSourceCoverage(
	report *model.SourceReplayReport,
	samples []model.SourceSample,
	generationKeys []sourceGenerationKey,
) {
	for _, sample := range samples {
		if sourceStringFlagPresent(sample.Quality.Flags, model.SourceFlagHistoryRingFull) ||
			sourceHistoryRingFull(sample) {
			report.Coverage.HistoryRingFull = true
			report.Quality.Flags = appendUniqueSourceString(
				report.Quality.Flags,
				model.SourceFlagHistoryRingFull,
			)
			if report.Quality.Status == model.QualityOK {
				report.Quality.Status = model.QualityPartial
			}
		}
		if sourceStringFlagPresent(sample.Quality.Flags, model.SourceFlagHistoryLongRingFull) ||
			sourceHistoryLongRingFull(sample) {
			report.Coverage.HistoryLongRingFull = true
			report.Quality.Flags = appendUniqueSourceString(
				report.Quality.Flags,
				model.SourceFlagHistoryLongRingFull,
			)
			if report.Quality.Status == model.QualityOK {
				report.Quality.Status = model.QualityPartial
			}
		}
	}
	for index := 1; index < len(samples); index++ {
		previous := samples[index-1]
		current := samples[index]
		previousKey := generationKeys[index-1]
		currentKey := generationKeys[index]
		if !previousKey.present || !currentKey.present {
			continue
		}
		if previousKey.ordinal != currentKey.ordinal {
			report.Quality.Flags = appendUniqueSourceString(
				report.Quality.Flags,
				model.SourceFlagServerGenerationChanged,
			)
			if report.Quality.Status != model.QualityInvalid {
				report.Quality.Status = model.QualityPartial
			}
			continue
		}
		report.Coverage.QueryCacheHitsDelta, _ = accumulateSourceGapDelta(
			report.Coverage.QueryCacheHitsDelta,
			previous.GapClues.QueryCacheHits,
			current.GapClues.QueryCacheHits,
			model.SourceFlagQueryCacheHitsIncrement,
			model.SourceFlagGapClueCounterRegression,
			report,
		)
		report.Coverage.PreparedStatementExecutesDelta, _ = accumulateSourceGapDelta(
			report.Coverage.PreparedStatementExecutesDelta,
			previous.GapClues.PreparedStatementExecutes,
			current.GapClues.PreparedStatementExecutes,
			model.SourceFlagPreparedStatementExecutesIncrement,
			model.SourceFlagGapClueCounterRegression,
			report,
		)
	}
}

func sourceGenerationStable(
	samples []model.SourceSample,
	generationKeys []sourceGenerationKey,
) bool {
	if len(samples) == 0 || len(generationKeys) != len(samples) ||
		!generationKeys[0].present {
		return false
	}
	first := generationKeys[0]
	for _, key := range generationKeys[1:] {
		if !key.present || key.ordinal != first.ordinal {
			return false
		}
	}
	return true
}

func accumulateSourceGapDelta(
	currentTotal *uint64,
	before *uint64,
	after *uint64,
	incrementFlag string,
	regressionFlag string,
	report *model.SourceReplayReport,
) (*uint64, bool) {
	if before == nil || after == nil {
		return currentTotal, false
	}
	if *after < *before {
		report.Quality.Flags = appendUniqueSourceString(
			report.Quality.Flags,
			regressionFlag,
		)
		if report.Quality.Status != model.QualityInvalid {
			report.Quality.Status = model.QualityPartial
		}
		return nil, true
	}
	delta := *after - *before
	total := delta
	if currentTotal != nil {
		total += *currentTotal
	}
	if delta > 0 {
		report.Quality.Flags = appendUniqueSourceString(
			report.Quality.Flags,
			incrementFlag,
		)
		if report.Quality.Status != model.QualityInvalid {
			report.Quality.Status = model.QualityPartial
		}
	}
	return &total, true
}

func sourceStringFlagPresent(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func sourceHistoryRingFull(sample model.SourceSample) bool {
	if sample.Capacity.HistorySize == nil || *sample.Capacity.HistorySize == 0 {
		return false
	}
	counts := make(map[uint64]uint64)
	for _, observation := range sample.Observations {
		if observation.Origin != model.SourceOriginHistory {
			continue
		}
		counts[observation.ThreadID]++
		if counts[observation.ThreadID] >= *sample.Capacity.HistorySize {
			return true
		}
	}
	return false
}

func sourceHistoryLongRingFull(sample model.SourceSample) bool {
	if sample.Capacity.HistoryLongSize == nil ||
		*sample.Capacity.HistoryLongSize == 0 {
		return false
	}
	var count uint64
	for _, observation := range sample.Observations {
		if observation.Origin == model.SourceOriginHistoryLong {
			count++
		}
	}
	return count >= *sample.Capacity.HistoryLongSize
}

func sourceCoverageComplete(samples []model.SourceSample) bool {
	for _, sample := range samples {
		if !sample.Complete ||
			sample.Quality.Status != model.QualityOK ||
			len(sample.Quality.Flags) > 0 ||
			len(sample.Quality.Missing) > 0 ||
			sample.Coverage.Current != model.SourceAvailabilityAvailable ||
			sample.Coverage.History != model.SourceAvailabilityAvailable ||
			sample.Coverage.HistoryLong != model.SourceAvailabilityAvailable ||
			sample.Coverage.StatementInstruments !=
				model.SourceAvailabilityAvailable ||
			sample.Coverage.ThreadInstrumentation !=
				model.SourceAvailabilityAvailable ||
			sample.Coverage.ThreadHistory !=
				model.SourceAvailabilityAvailable ||
			sample.Capacity.HistorySize == nil || *sample.Capacity.HistorySize == 0 ||
			sample.Capacity.HistoryLongSize == nil ||
			*sample.Capacity.HistoryLongSize == 0 ||
			sample.Capacity.MaxSQLTextLength == nil ||
			*sample.Capacity.MaxSQLTextLength == 0 ||
			sample.GapClues.QueryCacheHits == nil ||
			sample.GapClues.PreparedStatementExecutes == nil {
			return false
		}
	}
	return true
}

func sourceAnyEvidenceAvailable(samples []model.SourceSample) bool {
	for _, sample := range samples {
		if sourceSampleHasEvidence(sample) {
			return true
		}
	}
	return false
}

func sourceSampleHasEvidence(sample model.SourceSample) bool {
	if !sourceAvailabilityHasEvidence(sample.Coverage.StatementInstruments) ||
		!sourceAvailabilityHasEvidence(sample.Coverage.ThreadInstrumentation) {
		return false
	}
	currentPath := sourceAvailabilityHasEvidence(sample.Coverage.Current)
	historyPath := sourceAvailabilityHasEvidence(sample.Coverage.History) ||
		sourceAvailabilityHasEvidence(sample.Coverage.HistoryLong)
	if historyPath &&
		!sourceAvailabilityHasEvidence(sample.Coverage.ThreadHistory) {
		historyPath = false
	}
	return currentPath || historyPath
}

func sourceAvailabilityHasEvidence(value model.SourceAvailability) bool {
	return value == model.SourceAvailabilityAvailable ||
		value == model.SourceAvailabilityPartial
}

func aggregateSourceAvailability(
	samples []model.SourceSample,
	value func(model.SourceSample) model.SourceAvailability,
) model.SourceAvailability {
	result := model.SourceAvailabilityAvailable
	first := true
	for _, sample := range samples {
		current := value(sample)
		if first || sourceAvailabilityRank(current) > sourceAvailabilityRank(result) {
			result = current
			first = false
		}
	}
	return result
}

func sourceAvailabilityRank(value model.SourceAvailability) int {
	switch value {
	case model.SourceAvailabilityAvailable:
		return 0
	case model.SourceAvailabilityPartial:
		return 1
	case model.SourceAvailabilityDisabled:
		return 2
	case model.SourceAvailabilityUnavailable:
		return 3
	case model.SourceAvailabilityPermissionDenied:
		return 4
	case model.SourceAvailabilityTimeout:
		return 5
	default:
		return 6
	}
}

func mergeSourceSampleQuality(
	quality *model.SourceQuality,
	samples []model.SourceSample,
) {
	for _, sample := range samples {
		for _, flag := range sample.Quality.Flags {
			quality.Flags = appendUniqueSourceString(quality.Flags, flag)
		}
		for _, missing := range sample.Quality.Missing {
			quality.Missing = appendUniqueSourceString(quality.Missing, missing)
		}
		if sourceQualityRank(sample.Quality.Status) > sourceQualityRank(quality.Status) {
			quality.Status = sample.Quality.Status
		}
	}
	sort.Strings(quality.Flags)
	sort.Strings(quality.Missing)
}

func sourceQualityRank(status model.QualityStatus) int {
	switch status {
	case model.QualityOK:
		return 0
	case model.QualityPartial:
		return 1
	case model.QualityUnavailable:
		return 2
	case model.QualityInvalid:
		return 3
	default:
		return 4
	}
}

func appendUniqueSourceString(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

type sourceGenerationKey struct {
	present bool
	ordinal uint64
}

type sourceExecutionKey struct {
	generation sourceGenerationKey
	fallback   uint64
	threadID   uint64
	eventID    uint64
}

func resolveSourceGenerationKeys(
	samples []model.SourceSample,
) []sourceGenerationKey {
	keys := make([]sourceGenerationKey, len(samples))
	var (
		canonical *model.SourceServerGeneration
		ordinal   uint64
	)
	for index := range samples {
		current := samples[index].ServerGeneration
		if current == nil {
			continue
		}
		if canonical == nil || !sameSourceGeneration(*canonical, *current) {
			ordinal++
			value := *current
			canonical = &value
		}
		keys[index] = sourceGenerationKey{
			present: true,
			ordinal: ordinal,
		}
	}
	return keys
}

func sameSourceGeneration(
	left model.SourceServerGeneration,
	right model.SourceServerGeneration,
) bool {
	if left.UUID != right.UUID ||
		right.UptimeSeconds < left.UptimeSeconds {
		return false
	}
	difference := right.StartedAtUnixSeconds - left.StartedAtUnixSeconds
	if difference < 0 {
		difference = -difference
	}
	return difference <= 1
}

func sourceExecutionKeyFor(
	generation sourceGenerationKey,
	sampleIndex int,
	observation model.SourceObservation,
) sourceExecutionKey {
	key := sourceExecutionKey{
		threadID: observation.ThreadID,
		eventID:  observation.EventID,
	}
	if generation.present {
		key.generation = generation
	} else {
		key.fallback = uint64(sampleIndex + 1)
	}
	return key
}

func mergeSourceObservation(
	left model.SourceObservation,
	right model.SourceObservation,
) (model.SourceObservation, []string) {
	merged := left
	var flags []string
	var templateConflict bool
	merged.TemplateID, templateConflict = mergeSourceTemplate(
		left.TemplateID,
		right.TemplateID,
	)
	if templateConflict {
		flags = append(flags, model.SourceFlagTemplateConflict)
	}
	var sourceConflict bool
	merged.Source, sourceConflict = mergeSourceIdentity(left.Source, right.Source)
	if sourceConflict {
		flags = append(flags, model.SourceFlagSourceConflict)
	}
	if left.Scope != right.Scope {
		merged.Scope = model.SourceScopeUnknown
		flags = append(flags, model.SourceFlagSourceConflict)
	}
	return merged, flags
}

func mergeSourceTemplate(left, right string) (string, bool) {
	if left == right {
		return left, false
	}
	leftDigest := strings.HasPrefix(left, "mysql-digest:")
	rightDigest := strings.HasPrefix(right, "mysql-digest:")
	if leftDigest && !rightDigest {
		return left, false
	}
	if rightDigest && !leftDigest {
		return right, false
	}
	if leftDigest && rightDigest {
		return "active-event:unknown", true
	}
	return left, false
}

func mergeSourceIdentity(
	left, right model.SourceIdentity,
) (model.SourceIdentity, bool) {
	leftKnown := left.Kind != model.SourceKindUnknown
	rightKnown := right.Kind != model.SourceKindUnknown
	switch {
	case leftKnown && rightKnown:
		if sourceIdentityEqual(left, right) {
			return left, false
		}
		return model.SourceIdentity{
			Kind:   model.SourceKindUnknown,
			Reason: model.SourceReasonSourceConflict,
		}, true
	case leftKnown:
		return left, false
	case rightKnown:
		return right, false
	case left.Reason == model.SourceReasonMissingSQLText &&
		right.Reason != model.SourceReasonMissingSQLText:
		return right, false
	default:
		return left, false
	}
}

func sourceIdentityEqual(left, right model.SourceIdentity) bool {
	return left.Kind == right.Kind &&
		optionalSourceStringEqual(left.App, right.App) &&
		optionalSourceStringEqual(left.Method, right.Method) &&
		optionalSourceStringEqual(left.Route, right.Route) &&
		optionalSourceStringEqual(left.Task, right.Task) &&
		left.Reason == right.Reason
}

func optionalSourceStringEqual(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

type sourceTemplateKey struct {
	templateID string
	kind       model.SourceKind
	scope      model.SourceScope
	method     string
	route      string
	task       string
}

type sourceGroupAccumulator struct {
	kind            model.SourceKind
	scope           model.SourceScope
	apps            map[string]struct{}
	method          *string
	route           *string
	task            *string
	observedSamples uint64
	unknownReasons  map[model.SourceReason]uint64
}

func buildSourceTemplates(
	observations map[sourceExecutionKey]model.SourceObservation,
) []model.SourceTemplateReport {
	byTemplate := make(map[string]map[sourceTemplateKey]*sourceGroupAccumulator)
	for _, observation := range observations {
		key := sourceGroupKey(observation)
		groups := byTemplate[observation.TemplateID]
		if groups == nil {
			groups = make(map[sourceTemplateKey]*sourceGroupAccumulator)
			byTemplate[observation.TemplateID] = groups
		}
		group := groups[key]
		if group == nil {
			group = &sourceGroupAccumulator{
				kind:           observation.Source.Kind,
				scope:          observation.Scope,
				apps:           make(map[string]struct{}),
				method:         cloneSourceString(observation.Source.Method),
				route:          cloneSourceString(observation.Source.Route),
				task:           cloneSourceString(observation.Source.Task),
				unknownReasons: make(map[model.SourceReason]uint64),
			}
			groups[key] = group
		}
		group.observedSamples++
		if observation.Source.App != nil {
			group.apps[*observation.Source.App] = struct{}{}
		}
		if observation.Source.Kind == model.SourceKindUnknown {
			group.unknownReasons[observation.Source.Reason]++
		}
	}
	templateIDs := make([]string, 0, len(byTemplate))
	for templateID := range byTemplate {
		templateIDs = append(templateIDs, templateID)
	}
	sort.Strings(templateIDs)
	output := make([]model.SourceTemplateReport, 0, len(templateIDs))
	for _, templateID := range templateIDs {
		groups := byTemplate[templateID]
		keys := make([]sourceTemplateKey, 0, len(groups))
		for key := range groups {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			return sourceTemplateKeyLess(keys[i], keys[j])
		})
		report := model.SourceTemplateReport{
			TemplateID: templateID,
			Sources:    make([]model.SourceGroupReport, 0, len(keys)),
		}
		for _, key := range keys {
			acc := groups[key]
			group := model.SourceGroupReport{
				Kind:            acc.kind,
				Scope:           acc.scope,
				Apps:            sortedSourceMapKeys(acc.apps),
				Method:          cloneSourceString(acc.method),
				Route:           cloneSourceString(acc.route),
				Task:            cloneSourceString(acc.task),
				ObservedSamples: acc.observedSamples,
			}
			if len(acc.unknownReasons) > 0 {
				reasons := make([]model.SourceReason, 0, len(acc.unknownReasons))
				for reason := range acc.unknownReasons {
					reasons = append(reasons, reason)
				}
				sort.Slice(reasons, func(i, j int) bool { return reasons[i] < reasons[j] })
				group.UnknownReasons = make([]model.SourceUnknownReasonCount, 0, len(reasons))
				for _, reason := range reasons {
					group.UnknownReasons = append(
						group.UnknownReasons,
						model.SourceUnknownReasonCount{
							Reason:          reason,
							ObservedSamples: acc.unknownReasons[reason],
						},
					)
				}
			}
			report.Sources = append(report.Sources, group)
		}
		output = append(output, report)
	}
	return output
}

func sourceGroupKey(observation model.SourceObservation) sourceTemplateKey {
	key := sourceTemplateKey{
		templateID: observation.TemplateID,
		kind:       observation.Source.Kind,
		scope:      observation.Scope,
	}
	switch observation.Source.Kind {
	case model.SourceKindHTTP:
		if observation.Source.Method != nil {
			key.method = *observation.Source.Method
		}
		if observation.Source.Route != nil {
			key.route = *observation.Source.Route
		}
	case model.SourceKindTask:
		if observation.Source.Task != nil {
			key.task = *observation.Source.Task
		}
	}
	return key
}

func sourceTemplateKeyLess(left, right sourceTemplateKey) bool {
	if left.kind != right.kind {
		return sourceKindOrder(left.kind) < sourceKindOrder(right.kind)
	}
	if left.scope != right.scope {
		return sourceScopeOrder(left.scope) < sourceScopeOrder(right.scope)
	}
	if left.method != right.method {
		return left.method < right.method
	}
	if left.route != right.route {
		return left.route < right.route
	}
	return left.task < right.task
}

func sourceScopeOrder(scope model.SourceScope) int {
	switch scope {
	case model.SourceScopeTargetDatabase:
		return 0
	case model.SourceScopeOtherDatabase:
		return 1
	default:
		return 2
	}
}

func sourceKindOrder(kind model.SourceKind) int {
	switch kind {
	case model.SourceKindHTTP:
		return 0
	case model.SourceKindTask:
		return 1
	default:
		return 2
	}
}

func sortedSourceMapKeys(values map[string]struct{}) []string {
	output := make([]string, 0, len(values))
	for value := range values {
		output = append(output, value)
	}
	sort.Strings(output)
	return output
}

func cloneSourceString(value *string) *string {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}
