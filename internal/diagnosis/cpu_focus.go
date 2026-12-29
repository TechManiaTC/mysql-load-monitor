package diagnosis

import (
	"encoding/json"
	"strconv"

	"mysql-load-monitor/internal/model"
)

type cpuFocusRange struct {
	ID          string
	StartMonoNS int64
	EndMonoNS   int64
}

func BuildCPUFocus(value model.DiagnosisReport) model.CPUFocus {
	focus := model.CPUFocus{
		SchemaVersion:     model.CPUFocusSchemaVersion,
		RuleVersion:       model.CPUFocusRuleVersion,
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		Quality:           cpuFocusBaseQuality(value),
		CandidateGroups:   []model.CPUFocusCandidateGroup{},
		UnknownCandidates: []model.CPUFocusUnknownCandidate{},
	}
	eventFrame, eventMissing := cpuFocusEventFrame(value)
	currentFrame, currentMissing := cpuFocusCurrentFrame(value)
	focus.Event = eventFrame
	focus.Current = currentFrame
	focus.CandidateGroups = cpuFocusCandidateGroups(value)
	focus.UnknownCandidates = cpuFocusUnknownCandidates(value)
	cpuFocusFinalizeQuality(&focus, value, eventMissing, currentMissing)
	return focus
}

func cpuFocusBaseQuality(value model.DiagnosisReport) model.CPUFocusQuality {
	cpu := cpuFocusStreamQuality(value, model.ReportStreamCPU)
	attribution := cpuFocusStreamQuality(value, model.ReportStreamAttribution)
	status := model.QualityOK
	recorded := 0
	notProvided := 0
	for _, stream := range []model.ReportStreamQuality{cpu, attribution} {
		if stream.State == model.ReportStreamStateRecorded {
			recorded++
			status = cpuFocusWorseStatus(status, stream.Status)
		} else {
			notProvided++
		}
	}
	if recorded == 0 {
		status = model.QualityUnavailable
	} else if notProvided > 0 {
		status = cpuFocusWorseStatus(status, model.QualityPartial)
	}
	return model.CPUFocusQuality{
		Status:      status,
		Flags:       uniqueRankingStrings(append(cpu.Flags, attribution.Flags...)),
		Missing:     uniqueRankingStrings(append(cpu.Missing, attribution.Missing...)),
		CPU:         cpu,
		Attribution: attribution,
	}
}

func cpuFocusStreamQuality(
	value model.DiagnosisReport,
	stream string,
) model.ReportStreamQuality {
	for _, item := range value.Quality.Streams {
		if item.Stream != stream {
			continue
		}
		return model.ReportStreamQuality{
			Stream:  item.Stream,
			State:   item.State,
			Status:  item.Status,
			Flags:   cloneRankingStrings(item.Flags),
			Missing: cloneRankingStrings(item.Missing),
		}
	}
	return model.ReportStreamQuality{
		Stream:  stream,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
}

func cpuFocusEventFrame(
	value model.DiagnosisReport,
) (*model.CPUFocusFrame, []string) {
	if len(value.Events.Events) == 0 {
		return nil, []string{model.RankingReasonAttributionUnavailable}
	}
	event := value.Events.Events[len(value.Events.Events)-1]
	anchor, hasResource, valid := cpuFocusEventAnchor(value, event)
	if !hasResource {
		return nil, []string{model.RankingReasonAttributionUnavailable}
	}
	if !valid {
		return nil, []string{model.DiagnosisReasonTimeRangeUnavailable}
	}

	var attribution *model.AttributionIntervalReport
	var attributionRange cpuFocusRange
	if selected, ok := cpuFocusRangeSample(
		value.Time.MonotonicRanges,
		"attribution_interval",
		anchor,
	); ok {
		if interval, found := cpuFocusAttributionByRangeID(
			value.Resources.AttributionIntervals,
			selected.ID,
		); found {
			copied := cpuFocusCloneAttributionInterval(interval)
			attribution = &copied
			attributionRange = selected
		}
	}

	var environment *model.CPUFocusEnvironment
	cpuAnchor := anchor
	if attribution != nil {
		cpuAnchor = attributionRange
	}
	if selected, ok := cpuFocusRangeSample(
		value.Time.MonotonicRanges,
		"cpu_interval",
		cpuAnchor,
	); ok {
		environment = cpuFocusEnvironmentByID(
			value.Resources.CPUIntervals,
			selected.ID,
		)
	}
	if attribution == nil && environment == nil {
		return nil, []string{
			model.CPUFocusReasonCPUUnavailable,
			model.RankingReasonAttributionUnavailable,
		}
	}
	id := ""
	var missing []string
	if attribution != nil {
		id = attributionRange.ID
	} else if environment != nil {
		id = environment.IntervalID
	}
	if attribution == nil {
		missing = append(missing, model.RankingReasonAttributionUnavailable)
	}
	if environment == nil {
		missing = append(missing, model.CPUFocusReasonCPUUnavailable)
	}
	frame := cpuFocusBuildFrame(id, attribution, environment, missing)
	return &frame, nil
}

func cpuFocusCurrentFrame(
	value model.DiagnosisReport,
) (*model.CPUFocusFrame, []string) {
	var attribution *model.AttributionIntervalReport
	var attributionRange cpuFocusRange
	if len(value.Resources.AttributionIntervals) > 0 {
		copied := cpuFocusCloneAttributionInterval(
			value.Resources.AttributionIntervals[len(value.Resources.AttributionIntervals)-1],
		)
		attribution = &copied
		if selected, ok := cpuFocusRangeByID(
			value.Time.MonotonicRanges,
			"attribution_interval",
			DiagnosisAttributionRangeID(copied.Sequence),
		); ok {
			attributionRange = selected
		}
	}

	var environment *model.CPUFocusEnvironment
	if attribution != nil && attributionRange.ID != "" {
		if selected, ok := cpuFocusRangeSample(
			value.Time.MonotonicRanges,
			"cpu_interval",
			attributionRange,
		); ok {
			environment = cpuFocusEnvironmentByID(
				value.Resources.CPUIntervals,
				selected.ID,
			)
		}
	} else if attribution == nil && len(value.Resources.CPUIntervals) > 0 {
		environment = cpuFocusEnvironmentFromInterval(
			value.Resources.CPUIntervals[len(value.Resources.CPUIntervals)-1],
		)
	}
	if attribution == nil && environment == nil {
		return nil, []string{
			model.CPUFocusReasonCPUUnavailable,
			model.RankingReasonAttributionUnavailable,
		}
	}
	id := ""
	var missing []string
	if attribution != nil {
		id = DiagnosisAttributionRangeID(attribution.Sequence)
	} else if environment != nil {
		id = environment.IntervalID
	}
	if attribution == nil {
		missing = append(missing, model.RankingReasonAttributionUnavailable)
	}
	if environment == nil {
		missing = append(missing, model.CPUFocusReasonCPUUnavailable)
	}
	frame := cpuFocusBuildFrame(id, attribution, environment, missing)
	return &frame, nil
}

func cpuFocusBuildFrame(
	id string,
	attribution *model.AttributionIntervalReport,
	environment *model.CPUFocusEnvironment,
	extraMissing []string,
) model.CPUFocusFrame {
	frame := model.CPUFocusFrame{
		ID:          id,
		CPU:         environment,
		Attribution: attribution,
		Quality: model.CPUFocusFrameQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Findings: model.CPUFocusFindings{
			Facts:           []model.CPUFocusFinding{},
			Inferences:      []model.CPUFocusFinding{},
			Counterevidence: []model.CPUFocusFinding{},
			Limitations:     []string{},
		},
	}
	if attribution != nil {
		frame.StartAt = attribution.StartAt.UTC()
		frame.EndAt = attribution.EndAt.UTC()
		frame.Quality.Status = cpuFocusWorseStatus(
			frame.Quality.Status,
			attribution.Quality.Status,
		)
		frame.Quality.Flags = append(
			frame.Quality.Flags,
			attribution.Quality.Flags...,
		)
		frame.Quality.Missing = append(
			frame.Quality.Missing,
			attribution.Quality.Missing...,
		)
	}
	if environment != nil {
		if frame.StartAt.IsZero() {
			frame.StartAt = environment.StartAt.UTC()
			frame.EndAt = environment.EndAt.UTC()
		}
		frame.Quality.Status = cpuFocusWorseStatus(
			frame.Quality.Status,
			environment.Quality.Status,
		)
		frame.Quality.Flags = append(
			frame.Quality.Flags,
			environment.Quality.Flags...,
		)
		frame.Quality.Missing = append(
			frame.Quality.Missing,
			environment.Quality.Missing...,
		)
		frame.Quality.Missing = append(
			frame.Quality.Missing,
			environment.Capacity.Missing...,
		)
	}
	frame.Quality.Missing = append(frame.Quality.Missing, extraMissing...)
	frame.Quality.Flags = uniqueRankingStrings(frame.Quality.Flags)
	frame.Quality.Missing = uniqueRankingStrings(frame.Quality.Missing)
	if attribution == nil && environment == nil {
		frame.Quality.Status = model.QualityUnavailable
	} else if frame.Quality.Status == model.QualityOK &&
		(len(frame.Quality.Flags) > 0 || len(frame.Quality.Missing) > 0) {
		frame.Quality.Status = model.QualityPartial
	}
	frame.Findings = cpuFocusFindings(environment, attribution, id)
	return frame
}

func cpuFocusFindings(
	environment *model.CPUFocusEnvironment,
	attribution *model.AttributionIntervalReport,
	frameID string,
) model.CPUFocusFindings {
	findings := model.CPUFocusFindings{
		Facts:           []model.CPUFocusFinding{},
		Inferences:      []model.CPUFocusFinding{},
		Counterevidence: []model.CPUFocusFinding{},
		Limitations:     []string{},
	}
	addFact := func(item model.CPUFocusFinding) {
		findings.Facts = cpuFocusAppendFinding(findings.Facts, item)
	}
	addInference := func(item model.CPUFocusFinding) {
		findings.Inferences = cpuFocusAppendFinding(findings.Inferences, item)
	}
	addCounterevidence := func(item model.CPUFocusFinding) {
		findings.Counterevidence = cpuFocusAppendFinding(
			findings.Counterevidence,
			item,
		)
	}
	addLimit := func(code string) {
		findings.Limitations = appendUniqueDiagnosisString(
			findings.Limitations,
			code,
		)
	}

	if environment != nil {
		if environment.Host.OtherProcessCores != nil &&
			*environment.Host.OtherProcessCores > 0 {
			addFact(model.CPUFocusFinding{
				Code:     model.CPUFocusFactHostOtherProcess,
				Cores:    cloneRankingFloat(environment.Host.OtherProcessCores),
				WindowID: frameID,
			})
			addInference(model.CPUFocusFinding{
				Code:     model.CPUFocusInferenceHostCompetition,
				Cores:    cloneRankingFloat(environment.Host.OtherProcessCores),
				WindowID: frameID,
			})
			addLimit(model.CPUFocusLimitHostCompetitionUnproven)
		}
		throttled := false
		if environment.Throttling.ThrottledPeriodsDelta != nil &&
			*environment.Throttling.ThrottledPeriodsDelta > 0 {
			throttled = true
		}
		if environment.Throttling.ThrottledTimeNSDelta != nil &&
			*environment.Throttling.ThrottledTimeNSDelta > 0 {
			throttled = true
		}
		if throttled {
			addFact(model.CPUFocusFinding{
				Code:       model.CPUFocusFactCgroupThrottling,
				Count:      cpuFocusCloneUint64(environment.Throttling.ThrottledPeriodsDelta),
				DurationNS: cpuFocusCloneUint64(environment.Throttling.ThrottledTimeNSDelta),
				WindowID:   frameID,
			})
			if environment.Capacity.QuotaCores != nil {
				addLimit(model.CPUFocusLimitCgroupQuotaCeiling)
			}
		}
		if !environment.Capacity.Trusted {
			addLimit(model.CPUFocusLimitCapacityUntrusted)
		}
	}

	if attribution != nil {
		if cpuFocusPositiveTime(
			attribution.SustainedCPUTimeNS,
			attribution.SustainedCores,
		) {
			addFact(model.CPUFocusFinding{
				Code:     model.CPUFocusFactSustainedExecution,
				Cores:    cloneRankingFloat(attribution.SustainedCores),
				WindowID: frameID,
			})
		}
		if cpuFocusPositiveTime(
			attribution.BackgroundCPUTimeNS,
			attribution.BackgroundCores,
		) {
			addFact(model.CPUFocusFinding{
				Code:     model.CPUFocusFactBackgroundCPU,
				Cores:    cloneRankingFloat(attribution.BackgroundCores),
				WindowID: frameID,
			})
			addLimit(model.CPUFocusLimitBackgroundNotSQL)
		}
		if cpuFocusPositiveTime(
			attribution.CollectorCPUTimeNS,
			attribution.CollectorCores,
		) {
			addFact(model.CPUFocusFinding{
				Code:     model.CPUFocusFactCollectorCPU,
				Cores:    cloneRankingFloat(attribution.CollectorCores),
				WindowID: frameID,
			})
		}
		if cpuFocusPositiveTime(
			attribution.UnattributedCPUTimeNS,
			attribution.UnattributedCores,
		) {
			addFact(model.CPUFocusFinding{
				Code:     model.CPUFocusFactUnattributedCPU,
				Cores:    cloneRankingFloat(attribution.UnattributedCores),
				WindowID: frameID,
			})
			addLimit(model.CPUFocusLimitUnattributedRetained)
		}
		if (attribution.ReconciliationErrorNS != nil &&
			*attribution.ReconciliationErrorNS > 0) ||
			containsRankingString(
				attribution.Quality.Flags,
				model.FlagAccountingMismatch,
			) {
			addCounterevidence(model.CPUFocusFinding{
				Code:       model.CPUFocusCounterAccountingMismatch,
				Cores:      cloneRankingFloat(attribution.ReconciliationErrorCores),
				DurationNS: cpuFocusCloneUint64(attribution.ReconciliationErrorNS),
				WindowID:   frameID,
			})
			addLimit(model.CPUFocusLimitAccountingMismatch)
		}
		for _, flag := range attribution.Quality.Flags {
			switch flag {
			case model.AttributionFlagMappingDrift,
				model.AttributionFlagNoOSTID,
				model.AttributionFlagActivitySnapshotMissing,
				model.AttributionFlagThreadCounterRegression:
				addLimit(model.CPUFocusLimitMappingGap)
			case model.AttributionFlagNestedAmbiguity:
				addLimit(model.CPUFocusLimitNestedAmbiguity)
			case model.AttributionFlagEventChanged,
				model.AttributionFlagThreadIdentityChanged:
				addLimit(model.CPUFocusLimitExecutionChanged)
			}
		}
	}
	return findings
}

func cpuFocusAppendFinding(
	values []model.CPUFocusFinding,
	item model.CPUFocusFinding,
) []model.CPUFocusFinding {
	for _, existing := range values {
		if existing.Code == item.Code {
			return values
		}
	}
	return append(values, item)
}

func cpuFocusPositiveTime(timeNS *uint64, cores *float64) bool {
	if timeNS != nil && *timeNS > 0 {
		return true
	}
	return cores != nil && *cores > 0
}

func cpuFocusFinalizeQuality(
	focus *model.CPUFocus,
	value model.DiagnosisReport,
	eventMissing []string,
	currentMissing []string,
) {
	status := focus.Quality.Status
	flags := append([]string{}, focus.Quality.Flags...)
	missing := append([]string{}, focus.Quality.Missing...)
	mergeFrame := func(frame *model.CPUFocusFrame) {
		if frame == nil {
			return
		}
		status = cpuFocusWorseStatus(status, frame.Quality.Status)
		flags = append(flags, frame.Quality.Flags...)
		missing = append(missing, frame.Quality.Missing...)
	}
	mergeFrame(focus.Event)
	mergeFrame(focus.Current)
	missing = append(missing, eventMissing...)
	missing = append(missing, currentMissing...)
	for _, group := range focus.CandidateGroups {
		missing = append(missing, group.Missing...)
	}
	for _, item := range value.Unknowns.RankingCandidates {
		if item.Group != model.CPUFocusGroupCurrent &&
			item.Group != model.CPUFocusGroupEvent {
			continue
		}
		missing = append(missing, item.Candidate.Evidence.Missing...)
	}
	flags = uniqueRankingStrings(flags)
	missing = uniqueRankingStrings(missing)
	if status == model.QualityOK &&
		(len(flags) > 0 || len(missing) > 0) {
		status = model.QualityPartial
	}
	if focus.Event == nil && focus.Current == nil {
		status = cpuFocusWorseStatus(status, model.QualityUnavailable)
	}
	focus.Quality.Status = status
	focus.Quality.Flags = flags
	focus.Quality.Missing = missing
}

func cpuFocusCandidateGroups(
	value model.DiagnosisReport,
) []model.CPUFocusCandidateGroup {
	groups := []model.CPUFocusCandidateGroup{}
	var branch *model.ReportBranch
	for index := range value.Branches {
		if value.Branches[index].Branch == model.ReportBranchCPU {
			branch = &value.Branches[index]
			break
		}
	}
	if branch == nil {
		return groups
	}
	assessments := cpuFocusCPUAssessments(value)
	hasEventGroup := cpuFocusHasEventGroup(value)
	for _, group := range branch.CandidateGroups {
		result := model.CPUFocusCandidateGroup{
			ID:                group.ID,
			Metric:            group.Metric,
			Candidates:        []model.CPUFocusCandidate{},
			OmittedCandidates: group.OmittedCandidates,
			Missing:           cloneRankingStrings(branch.Missing),
		}
		if result.Metric == "" {
			result.Metric = model.RankingMetricCPUCores
		}
		attachAssessment := group.ID == model.CPUFocusGroupEvent ||
			(group.ID == model.CPUFocusGroupCurrent && !hasEventGroup)
		seen := map[string]struct{}{}
		appendCandidate := func(candidate model.RankingCandidate) {
			key := cpuFocusCandidateKey(candidate)
			if _, exists := seen[key]; exists {
				return
			}
			seen[key] = struct{}{}
			var assessment *model.DiagnosisAssessment
			if attachAssessment {
				if found, ok := assessments[diagnosisTemplateIdentityKey(candidate.Template)]; ok {
					copied := found
					assessment = &copied
				}
			}
			result.Candidates = append(
				result.Candidates,
				cpuFocusCandidate(candidate, assessment),
			)
		}
		for _, candidate := range group.Candidates {
			appendCandidate(candidate)
		}
		for _, candidate := range group.BoundaryTies {
			appendCandidate(candidate)
		}
		groups = append(groups, result)
	}
	return groups
}

func cpuFocusUnknownCandidates(
	value model.DiagnosisReport,
) []model.CPUFocusUnknownCandidate {
	result := []model.CPUFocusUnknownCandidate{}
	assessments := cpuFocusCPUAssessments(value)
	hasEventGroup := cpuFocusHasEventGroup(value)
	for _, item := range value.Unknowns.RankingCandidates {
		if item.Group != model.CPUFocusGroupCurrent &&
			item.Group != model.CPUFocusGroupEvent {
			continue
		}
		var assessment *model.DiagnosisAssessment
		attach := item.Group == model.CPUFocusGroupEvent ||
			(item.Group == model.CPUFocusGroupCurrent && !hasEventGroup)
		if attach {
			if found, ok := assessments[diagnosisTemplateIdentityKey(item.Candidate.Template)]; ok {
				copied := found
				assessment = &copied
			}
		}
		result = append(result, model.CPUFocusUnknownCandidate{
			Group:     item.Group,
			Metric:    item.Metric,
			Candidate: cpuFocusCandidate(item.Candidate, assessment),
		})
	}
	return result
}

func cpuFocusCPUAssessments(
	value model.DiagnosisReport,
) map[string]model.DiagnosisAssessment {
	result := map[string]model.DiagnosisAssessment{}
	appendAssessments := func(values []model.DiagnosisAssessment) {
		for _, assessment := range values {
			if assessment.Metric != model.RankingMetricCPUCores {
				continue
			}
			key := diagnosisTemplateIdentityKey(assessment.Template)
			if key == "" {
				continue
			}
			if _, exists := result[key]; !exists {
				result[key] = assessment
			}
		}
	}
	appendAssessments(value.Roles.PressureSources)
	appendAssessments(value.Roles.AffectedParties)
	appendAssessments(value.Roles.Amplifiers)
	appendAssessments(value.Roles.Unknown)
	return result
}

func cpuFocusCandidate(
	candidate model.RankingCandidate,
	assessment *model.DiagnosisAssessment,
) model.CPUFocusCandidate {
	evidence := cpuFocusRankingEvidence(candidate.Template, candidate.Evidence)
	result := model.CPUFocusCandidate{
		Template:                cloneRankingTemplateIdentity(candidate.Template),
		Metric:                  candidate.Metric,
		EvidenceLevel:           candidate.EvidenceLevel,
		Rank:                    candidate.Rank,
		InTopThree:              candidate.InTopThree,
		Tied:                    candidate.Tied,
		TieGroup:                candidate.TieGroup,
		TieSize:                 candidate.TieSize,
		CrossesTopThreeBoundary: candidate.CrossesTopThreeBoundary,
		CurrentValue:            cloneRankingFloat(candidate.CurrentValue),
		Evidence:                evidence,
		ReasonCodes:             cpuFocusUniqueOrder(candidate.ReasonCodes),
		Missing:                 []string{},
	}
	if assessment != nil {
		result.Role = assessment.Role
		result.Confidence = assessment.Confidence
		result.AssessmentID = assessment.ID
		result.AssessmentMetric = assessment.Metric
		result.AssessmentValue = cloneRankingFloat(assessment.Value)
		result.Evidence = cpuFocusMergeEvidence(
			result.Evidence,
			assessment.Evidence,
			assessment.Template,
		)
		result.ReasonCodes = cpuFocusUniqueOrder(append(
			result.ReasonCodes,
			assessment.ReasonCodes...,
		))
	}
	result.Missing = cpuFocusUniqueOrder(result.Evidence.Missing)
	return result
}

func cpuFocusRankingEvidence(
	identity model.RankingTemplateIdentity,
	value model.RankingEvidenceSet,
) model.DiagnosisEvidenceSet {
	template := cloneRankingTemplateIdentity(identity)
	convert := func(
		items []model.RankingEvidenceItem,
	) []model.DiagnosisEvidenceItem {
		result := make([]model.DiagnosisEvidenceItem, 0, len(items))
		for _, item := range items {
			copiedTemplate := template
			result = append(result, model.DiagnosisEvidenceItem{
				Code:     item.Code,
				Metric:   item.Metric,
				Value:    cloneRankingFloat(item.Value),
				WindowID: item.WindowID,
				Template: &copiedTemplate,
			})
		}
		return result
	}
	return model.DiagnosisEvidenceSet{
		Facts:           convert(value.Facts),
		Inferences:      convert(value.Inferences),
		Counterevidence: convert(value.Counterevidence),
		Missing:         cpuFocusUniqueOrder(value.Missing),
	}
}

func cpuFocusMergeEvidence(
	base model.DiagnosisEvidenceSet,
	added model.DiagnosisEvidenceSet,
	identity model.RankingTemplateIdentity,
) model.DiagnosisEvidenceSet {
	template := cloneRankingTemplateIdentity(identity)
	convert := func(
		items []model.DiagnosisEvidenceItem,
	) []model.DiagnosisEvidenceItem {
		result := make([]model.DiagnosisEvidenceItem, 0, len(items))
		for _, item := range items {
			copied := item
			copied.Value = cloneRankingFloat(item.Value)
			if copied.Template == nil {
				value := template
				copied.Template = &value
			} else {
				value := cloneRankingTemplateIdentity(*item.Template)
				copied.Template = &value
			}
			result = append(result, copied)
		}
		return result
	}
	result := cpuFocusRankingEvidence(identity, model.RankingEvidenceSet{})
	result.Facts = cpuFocusDedupeDiagnosisEvidence(append(base.Facts, convert(added.Facts)...))
	result.Inferences = cpuFocusDedupeDiagnosisEvidence(append(base.Inferences, convert(added.Inferences)...))
	result.Counterevidence = cpuFocusDedupeDiagnosisEvidence(append(base.Counterevidence, convert(added.Counterevidence)...))
	result.Missing = cpuFocusUniqueOrder(append(base.Missing, added.Missing...))
	return result
}

func cpuFocusDedupeDiagnosisEvidence(
	values []model.DiagnosisEvidenceItem,
) []model.DiagnosisEvidenceItem {
	result := make([]model.DiagnosisEvidenceItem, 0, len(values))
	seen := map[string]struct{}{}
	for _, item := range values {
		encoded, err := json.Marshal(item)
		if err != nil {
			result = append(result, item)
			continue
		}
		key := string(encoded)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, item)
	}
	return result
}

func cpuFocusCandidateKey(candidate model.RankingCandidate) string {
	return diagnosisTemplateIdentityKey(candidate.Template) +
		"|" + candidate.Metric +
		"|" + candidate.TieGroup +
		"|" + strconv.Itoa(candidate.Rank)
}

func cpuFocusHasEventGroup(value model.DiagnosisReport) bool {
	for _, branch := range value.Branches {
		if branch.Branch != model.ReportBranchCPU {
			continue
		}
		for _, group := range branch.CandidateGroups {
			if group.ID == model.CPUFocusGroupEvent &&
				len(group.Candidates) > 0 {
				return true
			}
		}
	}
	return false
}

func cpuFocusEventAnchor(
	value model.DiagnosisReport,
	event model.BaselineEvent,
) (cpuFocusRange, bool, bool) {
	timings := make(map[string]model.ReportBranchTiming, len(value.Time.BranchTimings))
	for _, timing := range value.Time.BranchTimings {
		timings[timing.BranchID] = timing
	}
	inEvent := make(map[string]struct{}, len(event.BranchIDs))
	for _, branchID := range event.BranchIDs {
		inEvent[branchID] = struct{}{}
	}
	for _, kind := range []string{
		model.BaselineBranchCPU,
		model.BaselineBranchWorkload,
	} {
		var first cpuFocusRange
		present := false
		hasFirst := false
		for _, branch := range value.Events.Branches {
			if branch.Kind != kind {
				continue
			}
			if _, ok := inEvent[branch.ID]; !ok {
				continue
			}
			present = true
			timing, ok := timings[branch.ID]
			if !ok ||
				timing.StartedMonoNS == nil ||
				timing.ConfirmedMonoNS == nil ||
				*timing.StartedMonoNS < 0 ||
				*timing.ConfirmedMonoNS <= *timing.StartedMonoNS {
				return cpuFocusRange{}, true, false
			}
			if !hasFirst || *timing.ConfirmedMonoNS < first.EndMonoNS {
				first = cpuFocusRange{
					ID:          branch.ID,
					StartMonoNS: *timing.StartedMonoNS,
					EndMonoNS:   *timing.ConfirmedMonoNS,
				}
				hasFirst = true
			}
		}
		if present {
			return first, true, hasFirst
		}
	}
	return cpuFocusRange{}, false, true
}

func cpuFocusRangeSample(
	ranges []model.ReportMonotonicRange,
	kind string,
	anchor cpuFocusRange,
) (cpuFocusRange, bool) {
	var selected cpuFocusRange
	hasSelection := false
	var bestDistance int64
	for _, item := range ranges {
		if item.Kind != kind ||
			item.StartMonotonicNS < 0 ||
			item.EndMonotonicNS <= item.StartMonotonicNS ||
			item.StartMonotonicNS >= anchor.EndMonoNS ||
			item.EndMonotonicNS <= anchor.StartMonoNS {
			continue
		}
		distance := item.EndMonotonicNS - anchor.EndMonoNS
		if distance < 0 {
			distance = -distance
		}
		if !hasSelection || distance < bestDistance {
			selected = cpuFocusRange{
				ID:          item.ID,
				StartMonoNS: item.StartMonotonicNS,
				EndMonoNS:   item.EndMonotonicNS,
			}
			bestDistance = distance
			hasSelection = true
		}
	}
	return selected, hasSelection
}

func cpuFocusRangeByID(
	ranges []model.ReportMonotonicRange,
	kind string,
	id string,
) (cpuFocusRange, bool) {
	for _, item := range ranges {
		if item.Kind == kind && item.ID == id {
			return cpuFocusRange{
				ID:          item.ID,
				StartMonoNS: item.StartMonotonicNS,
				EndMonoNS:   item.EndMonotonicNS,
			}, true
		}
	}
	return cpuFocusRange{}, false
}

func cpuFocusAttributionByRangeID(
	values []model.AttributionIntervalReport,
	id string,
) (model.AttributionIntervalReport, bool) {
	for _, value := range values {
		if DiagnosisAttributionRangeID(value.Sequence) == id {
			return value, true
		}
	}
	return model.AttributionIntervalReport{}, false
}

func cpuFocusEnvironmentByID(
	values []model.BaselineCPUInterval,
	id string,
) *model.CPUFocusEnvironment {
	for _, value := range values {
		if value.ID == id {
			return cpuFocusEnvironmentFromInterval(value)
		}
	}
	return nil
}

func cpuFocusEnvironmentFromInterval(
	value model.BaselineCPUInterval,
) *model.CPUFocusEnvironment {
	interval := value.CPU
	return &model.CPUFocusEnvironment{
		IntervalID:        value.ID,
		StartAt:           interval.StartAt.UTC(),
		EndAt:             interval.EndAt.UTC(),
		Host:              interval.Host,
		MySQL:             interval.MySQL,
		Capacity:          cpuFocusCloneCapacityResult(interval.Capacity),
		Throttling:        interval.Throttling,
		BaselineReady:     value.BaselineReady,
		RelativeEvaluated: value.RelativeEvaluated,
		Triggered:         value.Triggered,
		Quality:           cpuFocusCloneCPUQuality(interval.Quality),
	}
}

func cpuFocusCloneCapacityResult(value model.CapacityResult) model.CapacityResult {
	return model.CapacityResult{
		EffectiveCores:   cloneRankingFloat(value.EffectiveCores),
		Confidence:       value.Confidence,
		Trusted:          value.Trusted,
		AffinityCPUs:     cpuFocusCloneUint64(value.AffinityCPUs),
		CPUSetCPUs:       cpuFocusCloneUint64(value.CPUSetCPUs),
		QuotaCores:       cloneRankingFloat(value.QuotaCores),
		MySQLUtilization: cloneRankingFloat(value.MySQLUtilization),
		Missing:          cloneRankingStrings(value.Missing),
	}
}

func cpuFocusCloneCPUQuality(value model.CPUQuality) model.CPUQuality {
	return model.CPUQuality{
		Status:  value.Status,
		Flags:   cloneRankingStrings(value.Flags),
		Missing: cloneRankingStrings(value.Missing),
		GapNS:   cloneRankingInt64(value.GapNS),
	}
}

func cpuFocusCloneAttributionInterval(
	value model.AttributionIntervalReport,
) model.AttributionIntervalReport {
	result := value
	result.Attributions = append(
		[]model.ExecutionCPUAttribution{},
		value.Attributions...,
	)
	result.Quality = model.AttributionQuality{
		Status:  value.Quality.Status,
		Flags:   cloneRankingStrings(value.Quality.Flags),
		Missing: cloneRankingStrings(value.Quality.Missing),
		GapNS:   cloneRankingInt64(value.Quality.GapNS),
	}
	return result
}

func cpuFocusCloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cpuFocusWorseStatus(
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

func cpuFocusUniqueOrder(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}
