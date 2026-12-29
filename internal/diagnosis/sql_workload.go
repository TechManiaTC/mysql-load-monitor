package diagnosis

import (
	"encoding/json"
	"sort"

	"mysql-load-monitor/internal/model"
)

const (
	sqlWorkloadQueueObserved    = "observed"
	sqlWorkloadQueueMissing     = "missing"
	sqlWorkloadQueueNotRecorded = "not_recorded"
)

func BuildSQLWorkload(value model.DiagnosisReport) model.SQLWorkloadSnapshot {
	baseline := model.BaselineReplayReport{
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		Snapshots:         value.Baseline.Snapshots,
		TemplateWindows:   value.Baseline.TemplateWindows,
	}
	windowIndex, window := sqlWorkloadEvaluationWindow(
		baseline,
		value.Ranking,
	)
	snapshot := model.SQLWorkloadSnapshot{
		SchemaVersion:          model.SQLWorkloadSchemaVersion,
		RuleVersion:            model.RankingRuleVersion,
		InstanceID:             value.InstanceID,
		CaptureGeneration:      value.CaptureGeneration,
		Quality:                sqlWorkloadQuality(value),
		Current:                []model.SQLWorkloadCurrentCandidate{},
		NewWork:                cloneRankingCandidates(value.Ranking.NewWork.Candidates),
		Templates:              []model.SQLWorkloadTemplate{},
		UnavailableTemplates:   []model.SQLWorkloadUnavailableTemplate{},
		ZeroDenominatorMetrics: cloneRankingStrings(value.Ranking.NewWork.ZeroDenominatorMetrics),
	}
	if window != nil {
		snapshot.Window = sqlWorkloadWindow(*window, windowIndex)
		baselineSnapshot, hasBaselineSnapshot := model.BaselineSnapshot{}, false
		if window.BaselineID != nil {
			baselineSnapshot, hasBaselineSnapshot = rankingSnapshot(
				baseline,
				*window.BaselineID,
			)
		}
		for _, delta := range window.Templates {
			template := model.SQLWorkloadTemplate{
				Template:      rankingIdentity(delta),
				Evidence:      newSQLWorkloadEvidence(),
				Assessments:   []model.SQLWorkloadAssessment{},
				QueueEvidence: newSQLWorkloadQueueEvidence(),
				Missing:       []string{},
			}
			if delta.Metrics != nil {
				template.Current = sqlWorkloadMetricsFromDigest(*delta.Metrics)
			} else {
				snapshot.UnavailableTemplates = append(
					snapshot.UnavailableTemplates,
					model.SQLWorkloadUnavailableTemplate{
						Template: cloneRankingTemplateIdentity(template.Template),
						Status:   delta.Status,
						Reasons:  sqlWorkloadUnavailableReasons(delta, *window, snapshot.Quality.Ranking),
					},
				)
			}
			if hasBaselineSnapshot && baselineSnapshot.TemplateReady {
				template.Baseline = sqlWorkloadBaselineMetrics(
					baselineSnapshot,
					delta,
				)
			}
			snapshot.Templates = append(snapshot.Templates, template)
		}
	}

	byKey := make(map[string]*model.SQLWorkloadTemplate, len(snapshot.Templates))
	for index := range snapshot.Templates {
		template := &snapshot.Templates[index]
		byKey[diagnosisTemplateIdentityKey(template.Template)] = template
	}
	for _, group := range value.Ranking.Current.CompletedWorkload {
		for _, candidate := range group.Candidates {
			snapshot.Current = append(
				snapshot.Current,
				model.SQLWorkloadCurrentCandidate{
					Template:                cloneRankingTemplateIdentity(candidate.Template),
					Metric:                  group.Metric,
					EvidenceLevel:           candidate.EvidenceLevel,
					Rank:                    candidate.Rank,
					InTopThree:              candidate.InTopThree,
					Tied:                    candidate.Tied,
					TieGroup:                candidate.TieGroup,
					TieSize:                 candidate.TieSize,
					CrossesTopThreeBoundary: candidate.CrossesTopThreeBoundary,
				},
			)
			if template := byKey[diagnosisTemplateIdentityKey(candidate.Template)]; template != nil {
				mergeRankingEvidence(&template.Evidence, candidate.Evidence)
				template.Missing = mergeSQLWorkloadStrings(
					template.Missing,
					candidate.Evidence.Missing,
				)
			}
		}
	}
	for _, candidate := range snapshot.NewWork {
		template := byKey[diagnosisTemplateIdentityKey(candidate.Template)]
		if template == nil {
			continue
		}
		for _, dimension := range candidate.Dimensions {
			if dimension.PositiveIncrement != nil {
				sqlWorkloadSetMetric(
					&template.PositiveIncrement,
					dimension.Metric,
					dimension.PositiveIncrement,
				)
			}
			if dimension.Metric == model.RankingMetricRowsExamined &&
				dimension.RowsExaminedDecomposition != nil {
				decomposition := *dimension.RowsExaminedDecomposition
				template.RowsExaminedDecomposition = &decomposition
			}
		}
		if candidate.FirstAnomalyWindow != nil {
			firstWindow := *candidate.FirstAnomalyWindow
			template.FirstAnomalyWindow = &firstWindow
		}
		if candidate.BusyThreadSeconds != nil {
			value := *candidate.BusyThreadSeconds
			template.BusyThreadSeconds = &value
		}
		if candidate.BusyThreadSupport != nil {
			support := *candidate.BusyThreadSupport
			template.BusyThreadSupport = &support
		}
		mergeRankingEvidence(&template.Evidence, candidate.Evidence)
		template.Missing = mergeSQLWorkloadStrings(
			template.Missing,
			candidate.Evidence.Missing,
		)
	}

	applySQLWorkloadAssessments(value.Roles, byKey)
	applySQLWorkloadSources(value.Sources, byKey)
	for index := range snapshot.Templates {
		finalizeSQLWorkloadTemplate(&snapshot.Templates[index])
	}
	return snapshot
}

func sqlWorkloadEvaluationWindow(
	baseline model.BaselineReplayReport,
	ranking model.RankingReplayReport,
) (int, *model.BaselineTemplateWindow) {
	windowIDs := make(map[string]struct{})
	addEvidence := func(values model.RankingEvidenceSet) {
		for _, group := range [][]model.RankingEvidenceItem{
			values.Facts,
			values.Inferences,
			values.Counterevidence,
		} {
			for _, item := range group {
				if item.WindowID != "" {
					windowIDs[item.WindowID] = struct{}{}
				}
			}
		}
	}
	for _, group := range ranking.Current.CompletedWorkload {
		for _, candidate := range group.Candidates {
			addEvidence(candidate.Evidence)
		}
	}
	for _, candidate := range ranking.NewWork.Candidates {
		addEvidence(candidate.Evidence)
	}
	for index := range baseline.TemplateWindows {
		window := &baseline.TemplateWindows[index]
		if _, ok := windowIDs[window.ID]; ok {
			return index, window
		}
	}
	return -1, nil
}

func sqlWorkloadQuality(value model.DiagnosisReport) model.SQLWorkloadQuality {
	quality := model.SQLWorkloadQuality{
		Ranking: cloneRankingQuality(value.Ranking.Quality),
		Digest: model.ReportStreamQuality{
			Stream:  model.ReportStreamDigest,
			State:   model.ReportStreamStateNotProvided,
			Status:  model.QualityUnavailable,
			Flags:   []string{},
			Missing: []string{},
		},
	}
	for _, stream := range value.Quality.Streams {
		if stream.Stream != model.ReportStreamDigest {
			continue
		}
		quality.Digest = model.ReportStreamQuality{
			Stream:  stream.Stream,
			State:   stream.State,
			Status:  stream.Status,
			Flags:   cloneRankingStrings(stream.Flags),
			Missing: cloneRankingStrings(stream.Missing),
		}
		break
	}
	for _, window := range value.Baseline.TemplateWindows {
		quality.Digest.Status = sqlWorkloadWorseQuality(
			quality.Digest.Status,
			window.Quality.Status,
		)
		quality.Digest.Flags = append(
			quality.Digest.Flags,
			window.Quality.Flags...,
		)
		quality.Digest.Missing = append(
			quality.Digest.Missing,
			window.Quality.Missing...,
		)
	}
	quality.Digest.Flags = uniqueRankingStrings(quality.Digest.Flags)
	quality.Digest.Missing = uniqueRankingStrings(quality.Digest.Missing)
	if value.Sources != nil {
		quality.Source = &model.SQLWorkloadSourceQuality{
			ObservationState: value.Sources.ObservationState,
			Status:           value.Sources.Quality.Status,
			Flags:            cloneRankingStrings(value.Sources.Quality.Flags),
			Missing:          cloneRankingStrings(value.Sources.Quality.Missing),
		}
	}
	return quality
}

func sqlWorkloadWorseQuality(
	left model.QualityStatus,
	right model.QualityStatus,
) model.QualityStatus {
	rank := func(value model.QualityStatus) int {
		switch value {
		case model.QualityOK:
			return 0
		case model.QualityPartial:
			return 1
		case model.QualityUnavailable:
			return 2
		case model.QualityInvalid:
			return 3
		default:
			return 2
		}
	}
	if rank(right) > rank(left) {
		return right
	}
	return left
}

func sqlWorkloadWindow(
	value model.BaselineTemplateWindow,
	index int,
) *model.SQLWorkloadWindow {
	quality := value.Quality
	quality.Flags = cloneRankingStrings(value.Quality.Flags)
	quality.Missing = cloneRankingStrings(value.Quality.Missing)
	quality.GapNS = cloneRankingInt64(value.Quality.GapNS)
	return &model.SQLWorkloadWindow{
		ID:               value.ID,
		Sequence:         uint64(index + 1),
		StartAt:          value.StartAt.UTC(),
		EndAt:            value.EndAt.UTC(),
		ActualDurationNS: value.ActualDurationNS,
		Comparable:       value.Comparable,
		Healthy:          value.Healthy,
		BaselineReady:    value.BaselineReady,
		Triggered:        value.Triggered,
		BaselineID:       cloneRankingString(value.BaselineID),
		Quality:          quality,
	}
}

func sqlWorkloadUnavailableReasons(
	delta model.DigestTemplateDelta,
	window model.BaselineTemplateWindow,
	rankingQuality model.RankingQuality,
) []string {
	reasons := make([]string, 0)
	if delta.Status != "" {
		reasons = append(reasons, string(delta.Status))
	}
	reasons = append(reasons, window.Quality.Flags...)
	reasons = append(reasons, window.Quality.Missing...)
	reasons = append(reasons, rankingQuality.Missing...)
	if len(reasons) == 0 {
		reasons = append(reasons, "digest_template_window_unavailable")
	}
	return uniqueRankingStrings(reasons)
}

func sqlWorkloadMetricsFromDigest(value model.DigestMetrics) model.SQLWorkloadMetrics {
	return model.SQLWorkloadMetrics{
		CompletionFrequency:        floatPointer(value.CompletionsPerSecond),
		AverageDurationMS:          cloneRankingFloat(value.AverageDurationMilliseconds),
		RowsExaminedPerSecond:      floatPointer(value.RowsExaminedPerSecond),
		RowsExaminedPerCompletion:  cloneRankingFloat(value.RowsExaminedPerCompletion),
		RowsSentPerSecond:          floatPointer(value.RowsSentPerSecond),
		RowsSentPerCompletion:      cloneRankingFloat(value.RowsSentPerCompletion),
		RowsAffectedPerSecond:      floatPointer(value.RowsAffectedPerSecond),
		RowsAffectedPerCompletion:  cloneRankingFloat(value.RowsAffectedPerCompletion),
		SortRowsPerSecond:          floatPointer(value.SortRowsPerSecond),
		SortRowsPerCompletion:      cloneRankingFloat(value.SortRowsPerCompletion),
		TmpDiskTablesPerSecond:     floatPointer(value.TmpDiskTablesPerSecond),
		TmpDiskTablesPerCompletion: cloneRankingFloat(value.TmpDiskTablesPerCompletion),
		NoIndexUsedPerSecond:       floatPointer(value.NoIndexUsedPerSecond),
		NoIndexUsedPerCompletion:   cloneRankingFloat(value.NoIndexUsedPerCompletion),
		ErrorsPerSecond:            floatPointer(value.ErrorsPerSecond),
		ErrorsPerCompletion:        cloneRankingFloat(value.ErrorsPerCompletion),
	}
}

func sqlWorkloadBaselineMetrics(
	snapshot model.BaselineSnapshot,
	delta model.DigestTemplateDelta,
) model.SQLWorkloadMetrics {
	result := model.SQLWorkloadMetrics{}
	for _, metric := range WorkloadDimensions() {
		series, ok := rankingBaselineSeries(snapshot, delta, metric)
		if !ok || len(series) == 0 {
			continue
		}
		value := median(series)
		sqlWorkloadSetMetric(&result, metric.Metric, &value)
	}
	profile, found := diagnosisTemplateProfile(snapshot, delta)
	if !found || profile.Totals.CountStar == 0 {
		return result
	}
	count := float64(profile.Totals.CountStar)
	result.RowsExaminedPerCompletion = floatPointer(
		float64(profile.Totals.SumRowsExamined) / count,
	)
	result.RowsSentPerCompletion = floatPointer(
		float64(profile.Totals.SumRowsSent) / count,
	)
	result.RowsAffectedPerCompletion = floatPointer(
		float64(profile.Totals.SumRowsAffected) / count,
	)
	result.SortRowsPerCompletion = floatPointer(
		float64(profile.Totals.SumSortRows) / count,
	)
	result.TmpDiskTablesPerCompletion = floatPointer(
		float64(profile.Totals.SumCreatedTmpDiskTables) / count,
	)
	result.NoIndexUsedPerCompletion = floatPointer(
		float64(profile.Totals.SumNoIndexUsed) / count,
	)
	result.ErrorsPerCompletion = floatPointer(
		float64(profile.Totals.SumErrors) / count,
	)
	if profile.Totals.SumTimerWaitPS != nil {
		result.AverageDurationMS = floatPointer(
			float64(*profile.Totals.SumTimerWaitPS) / count / 1e9,
		)
	}
	return result
}

func sqlWorkloadSetMetric(
	target *model.SQLWorkloadMetrics,
	metric string,
	value *float64,
) {
	if value == nil {
		return
	}
	copied := *value
	switch metric {
	case model.RankingMetricCompletions:
		target.CompletionFrequency = &copied
	case model.RankingMetricRowsExamined:
		target.RowsExaminedPerSecond = &copied
	case model.RankingMetricRowsSent:
		target.RowsSentPerSecond = &copied
	case model.RankingMetricRowsAffected:
		target.RowsAffectedPerSecond = &copied
	case model.RankingMetricSortRows:
		target.SortRowsPerSecond = &copied
	case model.RankingMetricTmpDisk:
		target.TmpDiskTablesPerSecond = &copied
	case model.RankingMetricNoIndex:
		target.NoIndexUsedPerSecond = &copied
	case model.RankingMetricErrors:
		target.ErrorsPerSecond = &copied
	}
}

func applySQLWorkloadAssessments(
	roles model.ReportRoles,
	templates map[string]*model.SQLWorkloadTemplate,
) {
	appendAssessments := func(values []model.DiagnosisAssessment) {
		for _, assessment := range values {
			template := templates[diagnosisTemplateIdentityKey(assessment.Template)]
			if template == nil {
				continue
			}
			template.Assessments = append(
				template.Assessments,
				model.SQLWorkloadAssessment{
					ID:          assessment.ID,
					Role:        assessment.Role,
					Confidence:  assessment.Confidence,
					Metric:      assessment.Metric,
					Value:       cloneRankingFloat(assessment.Value),
					ReasonCodes: cloneRankingStrings(assessment.ReasonCodes),
				},
			)
			mergeDiagnosisEvidence(&template.Evidence, assessment.Evidence)
			template.Missing = mergeSQLWorkloadStrings(
				template.Missing,
				assessment.Evidence.Missing,
			)
		}
	}
	appendAssessments(roles.PressureSources)
	appendAssessments(roles.AffectedParties)
	appendAssessments(roles.Amplifiers)
	appendAssessments(roles.Unknown)
}

func applySQLWorkloadSources(
	report *model.SourceReplayReport,
	templates map[string]*model.SQLWorkloadTemplate,
) {
	if report == nil {
		return
	}
	byTemplateID := make(map[string]model.SourceTemplateReport, len(report.Templates))
	for _, template := range report.Templates {
		byTemplateID[template.TemplateID] = template
	}
	for _, template := range templates {
		templateID := sqlWorkloadSourceTemplateID(template.Template)
		if templateID == "" {
			continue
		}
		var observed uint64
		if source, ok := byTemplateID[templateID]; ok {
			for _, group := range source.Sources {
				if !sqlWorkloadSourceScopeMatches(
					template.Template.Scope,
					group.Scope,
				) {
					continue
				}
				observed += group.ObservedSamples
			}
		}
		template.Source = &model.SQLWorkloadSourceSummary{
			ObservationState: report.ObservationState,
			ObservedSamples:  observed,
		}
	}
}

func sqlWorkloadSourceTemplateID(
	identity model.RankingTemplateIdentity,
) string {
	if identity.AttributionTemplateID != nil {
		return *identity.AttributionTemplateID
	}
	if identity.Digest == nil {
		return ""
	}
	return "mysql-digest:" + *identity.Digest
}

func sqlWorkloadSourceScopeMatches(
	templateScope model.DigestScope,
	sourceScope model.SourceScope,
) bool {
	if templateScope == "" || templateScope == model.DigestScopeUnknown {
		return true
	}
	return string(templateScope) == string(sourceScope)
}

func finalizeSQLWorkloadTemplate(template *model.SQLWorkloadTemplate) {
	template.Evidence.Facts = dedupeSQLWorkloadEvidence(template.Evidence.Facts)
	template.Evidence.Inferences = dedupeSQLWorkloadEvidence(template.Evidence.Inferences)
	template.Evidence.Counterevidence = dedupeSQLWorkloadEvidence(template.Evidence.Counterevidence)
	template.Evidence.Missing = uniqueRankingStrings(
		append(template.Evidence.Missing, template.Missing...),
	)
	template.Missing = append([]string{}, template.Evidence.Missing...)
	queue := newSQLWorkloadQueueEvidence()
	appendQueue := func(items []model.RankingEvidenceItem) {
		for _, item := range items {
			if item.Code == model.DiagnosisFactQueueEvidence {
				queue.Evidence = append(queue.Evidence, item)
			}
		}
	}
	appendQueue(template.Evidence.Facts)
	appendQueue(template.Evidence.Inferences)
	queue.Evidence = dedupeSQLWorkloadEvidence(queue.Evidence)
	if containsRankingString(
		template.Evidence.Missing,
		model.DiagnosisReasonQueueUnavailable,
	) {
		queue.Missing = []string{model.DiagnosisReasonQueueUnavailable}
	}
	for _, assessment := range template.Assessments {
		if containsRankingString(
			assessment.ReasonCodes,
			model.DiagnosisReasonQueueUnavailable,
		) && !containsRankingString(
			queue.Missing,
			model.DiagnosisReasonQueueUnavailable,
		) {
			queue.Missing = append(
				queue.Missing,
				model.DiagnosisReasonQueueUnavailable,
			)
		}
	}
	switch {
	case len(queue.Evidence) > 0:
		queue.Status = sqlWorkloadQueueObserved
	case len(queue.Missing) > 0:
		queue.Status = sqlWorkloadQueueMissing
	default:
		queue.Status = sqlWorkloadQueueNotRecorded
	}
	template.QueueEvidence = queue
}

func newSQLWorkloadEvidence() model.RankingEvidenceSet {
	return model.RankingEvidenceSet{
		Facts:           []model.RankingEvidenceItem{},
		Inferences:      []model.RankingEvidenceItem{},
		Counterevidence: []model.RankingEvidenceItem{},
		Missing:         []string{},
	}
}

func newSQLWorkloadQueueEvidence() model.SQLWorkloadQueueEvidence {
	return model.SQLWorkloadQueueEvidence{
		Status:   sqlWorkloadQueueNotRecorded,
		Evidence: []model.RankingEvidenceItem{},
		Missing:  []string{},
	}
}

func mergeRankingEvidence(
	target *model.RankingEvidenceSet,
	value model.RankingEvidenceSet,
) {
	target.Facts = append(target.Facts, value.Facts...)
	target.Inferences = append(target.Inferences, value.Inferences...)
	target.Counterevidence = append(
		target.Counterevidence,
		value.Counterevidence...,
	)
	target.Missing = mergeSQLWorkloadStrings(target.Missing, value.Missing)
}

func mergeDiagnosisEvidence(
	target *model.RankingEvidenceSet,
	value model.DiagnosisEvidenceSet,
) {
	convert := func(items []model.DiagnosisEvidenceItem) []model.RankingEvidenceItem {
		result := make([]model.RankingEvidenceItem, 0, len(items))
		for _, item := range items {
			result = append(result, model.RankingEvidenceItem{
				Code:     item.Code,
				Metric:   item.Metric,
				Value:    cloneRankingFloat(item.Value),
				WindowID: item.WindowID,
			})
		}
		return result
	}
	target.Facts = append(target.Facts, convert(value.Facts)...)
	target.Inferences = append(target.Inferences, convert(value.Inferences)...)
	target.Counterevidence = append(
		target.Counterevidence,
		convert(value.Counterevidence)...,
	)
	target.Missing = mergeSQLWorkloadStrings(target.Missing, value.Missing)
}

func dedupeSQLWorkloadEvidence(
	values []model.RankingEvidenceItem,
) []model.RankingEvidenceItem {
	result := make([]model.RankingEvidenceItem, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, item := range values {
		encoded, err := json.Marshal(item)
		if err != nil {
			continue
		}
		key := string(encoded)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, item)
	}
	return result
}

func mergeSQLWorkloadStrings(current, incoming []string) []string {
	combined := append([]string{}, current...)
	combined = append(combined, incoming...)
	return uniqueRankingStrings(combined)
}

func uniqueRankingStrings(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func cloneRankingQuality(value model.RankingQuality) model.RankingQuality {
	return model.RankingQuality{
		Status:  value.Status,
		Flags:   cloneRankingStrings(value.Flags),
		Missing: cloneRankingStrings(value.Missing),
	}
}

func cloneRankingCandidates(values []model.RankingCandidate) []model.RankingCandidate {
	return append([]model.RankingCandidate{}, values...)
}

func cloneRankingTemplateIdentity(
	value model.RankingTemplateIdentity,
) model.RankingTemplateIdentity {
	result := value
	result.Database = cloneRankingString(value.Database)
	result.Digest = cloneRankingString(value.Digest)
	result.Template = cloneRankingString(value.Template)
	result.AttributionTemplateID = cloneRankingString(value.AttributionTemplateID)
	return result
}

func cloneRankingFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneRankingInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneRankingStrings(values []string) []string {
	return append([]string{}, values...)
}

func containsRankingString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
