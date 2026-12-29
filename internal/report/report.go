package report

import (
	"encoding/json"
	"errors"
	"sort"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/replay"
)

var ErrInvalidReportMode = errors.New("invalid diagnosis report mode")

func Build(
	value model.DiagnosisReplayRecord,
	mode model.ReportMode,
) (model.DiagnosisReport, error) {
	if mode != model.ReportModeLive && mode != model.ReportModeHistorical {
		return model.DiagnosisReport{}, ErrInvalidReportMode
	}
	evaluation, err := replay.EvaluateDiagnosis(value)
	if err != nil {
		return model.DiagnosisReport{}, err
	}
	return build(evaluation, mode), nil
}

func build(
	evaluation replay.DiagnosisEvaluation,
	mode model.ReportMode,
) model.DiagnosisReport {
	now := evaluation.Record
	streams, notProvided := buildTimeStreams(now)
	quality := buildQuality(evaluation, notProvided)
	evidence := buildEvidence(evaluation)
	missing := sortedUnique(append(quality.Missing, evidence.Missing...))
	quality.Missing = append([]string{}, missing...)
	evidence.Missing = append([]string{}, missing...)
	if len(quality.Missing) > 0 {
		quality.Status = worseQuality(quality.Status, model.QualityPartial)
	}
	result := model.DiagnosisReport{
		SchemaVersion:     model.ReportSchemaVersion,
		RuleVersion:       model.ReportRuleVersion,
		ReportType:        model.ReportTypeDiagnosis,
		Mode:              mode,
		InstanceID:        evaluation.Baseline.InstanceID,
		CaptureGeneration: evaluation.Baseline.CaptureGeneration,
		InputRules: model.ReportInputRules{
			CPU:         model.CPURuleVersion,
			Attribution: model.AttributionRuleVersion,
			Digest:      model.DigestRuleVersion,
			Source:      model.SourceRuleVersion,
			Signal:      model.SignalRuleVersion,
			Baseline:    model.BaselineRuleVersion,
			Ranking:     model.RankingRuleVersion,
			Diagnosis:   model.DiagnosisRuleVersion,
		},
		Time:      buildTime(evaluation, streams),
		Quality:   quality,
		Baseline:  buildBaseline(evaluation.Baseline),
		Resources: buildResources(evaluation),
		Branches:  buildBranches(evaluation),
		Roles:     buildRoles(evaluation.Diagnosis),
		Ranking:   cloneRankingReport(evaluation.Ranking),
		Sources:   cloneSourceReportPointer(evaluation.Source),
		Signals:   cloneSlice(evaluation.Baseline.SignalSnapshots),
		Events:    buildEvents(evaluation.Baseline, evaluation.Diagnosis),
		Evidence:  evidence,
		Unknowns:  buildUnknowns(evaluation, notProvided),
	}
	return result
}

func buildTimeStreams(
	value model.DiagnosisReplayRecord,
) ([]model.ReportStreamTime, []string) {
	streams := []model.ReportStreamTime{
		buildCPUStreamTime(value.Baseline.CPU),
		buildAttributionStreamTime(value.Baseline.Attribution),
		buildDigestStreamTime(value.Baseline.Digest),
		buildSourceStreamTime(value.Source),
		buildSignalStreamTime(value.Baseline.Signal),
	}
	notProvided := make([]string, 0)
	for _, stream := range streams {
		if stream.State == model.ReportStreamStateNotProvided {
			notProvided = append(notProvided, stream.Stream)
		}
	}
	return streams, notProvided
}

func buildCPUStreamTime(value *model.CPUReplayRecord) model.ReportStreamTime {
	result := model.ReportStreamTime{
		Stream: model.ReportStreamCPU,
		State:  model.ReportStreamStateNotProvided,
	}
	if value == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.RequestedIntervalNS = int64Pointer(value.RequestedIntervalNS)
	result.SampleCount = len(value.Samples)
	var actual []int64
	for _, sample := range value.Samples {
		includeStreamTime(&result, sample.CapturedAt, sample.MonotonicNS)
		if sample.ActualIntervalNS != nil {
			actual = append(actual, *sample.ActualIntervalNS)
		}
	}
	setActualIntervals(&result, actual)
	return result
}

func buildAttributionStreamTime(
	value *model.AttributionReplayRecord,
) model.ReportStreamTime {
	result := model.ReportStreamTime{
		Stream: model.ReportStreamAttribution,
		State:  model.ReportStreamStateNotProvided,
	}
	if value == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.RequestedIntervalNS = int64Pointer(value.RequestedIntervalNS)
	result.SampleCount = len(value.Rounds)
	var actual []int64
	for _, round := range value.Rounds {
		includeStreamTime(&result, round.Pre.CapturedAt, round.Pre.MonotonicNS)
		includeStreamTime(&result, round.Activity.CapturedAt, round.Activity.MonotonicNS)
		includeStreamTime(&result, round.Post.CapturedAt, round.Post.MonotonicNS)
	}
	replayed, err := replay.ReplayAttribution(*value)
	if err == nil {
		for _, interval := range replayed.Intervals {
			if interval.ActualIntervalNS != nil {
				actual = append(actual, *interval.ActualIntervalNS)
			}
		}
	}
	setActualIntervals(&result, actual)
	return result
}

func buildDigestStreamTime(value *model.DigestReplayRecord) model.ReportStreamTime {
	result := model.ReportStreamTime{
		Stream: model.ReportStreamDigest,
		State:  model.ReportStreamStateNotProvided,
	}
	if value == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.RequestedIntervalNS = int64Pointer(value.RequestedIntervalNS)
	result.SampleCount = len(value.Samples)
	var actual []int64
	for _, sample := range value.Samples {
		includeStreamTime(&result, sample.CapturedAt, sample.MonotonicNS)
		if sample.ActualIntervalNS != nil {
			actual = append(actual, *sample.ActualIntervalNS)
		}
	}
	setActualIntervals(&result, actual)
	return result
}

func buildSourceStreamTime(value *model.SourceReplayRecord) model.ReportStreamTime {
	result := model.ReportStreamTime{
		Stream: model.ReportStreamSource,
		State:  model.ReportStreamStateNotProvided,
	}
	if value == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.RequestedIntervalNS = int64Pointer(value.RequestedIntervalNS)
	result.SampleCount = len(value.Samples)
	var actual []int64
	for _, sample := range value.Samples {
		includeStreamTime(&result, sample.CapturedAt, sample.MonotonicNS)
		if sample.ActualIntervalNS != nil {
			actual = append(actual, *sample.ActualIntervalNS)
		}
	}
	setActualIntervals(&result, actual)
	return result
}

func buildSignalStreamTime(value *model.SignalReplayRecord) model.ReportStreamTime {
	result := model.ReportStreamTime{
		Stream: model.ReportStreamSignal,
		State:  model.ReportStreamStateNotProvided,
	}
	if value == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.RequestedIntervalNS = int64Pointer(value.RequestedIntervalNS)
	result.SampleCount = len(value.Samples)
	var actual []int64
	for _, sample := range value.Samples {
		includeStreamTime(&result, sample.CapturedAt, sample.MonotonicNS)
		if sample.ActualIntervalNS != nil {
			actual = append(actual, *sample.ActualIntervalNS)
		}
	}
	setActualIntervals(&result, actual)
	return result
}

func includeStreamTime(
	stream *model.ReportStreamTime,
	capturedAt time.Time,
	monotonicNS int64,
) {
	captured := capturedAt.UTC()
	if stream.EarliestCapturedAt == nil || captured.Before(*stream.EarliestCapturedAt) {
		value := captured
		stream.EarliestCapturedAt = &value
	}
	if stream.LatestCapturedAt == nil || captured.After(*stream.LatestCapturedAt) {
		value := captured
		stream.LatestCapturedAt = &value
	}
	if stream.FirstObservedMonotonicNS == nil {
		value := monotonicNS
		stream.FirstObservedMonotonicNS = &value
	}
	value := monotonicNS
	stream.LastObservedMonotonicNS = &value
}

func setActualIntervals(
	stream *model.ReportStreamTime,
	values []int64,
) {
	if len(values) == 0 {
		return
	}
	minimum := values[0]
	maximum := values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	stream.ActualIntervalMinNS = int64Pointer(minimum)
	stream.ActualIntervalMaxNS = int64Pointer(maximum)
}

func buildTime(
	evaluation replay.DiagnosisEvaluation,
	streams []model.ReportStreamTime,
) model.ReportTime {
	result := model.ReportTime{
		WallClock:            model.ReportWallClockUTC,
		MonotonicClock:       model.ReportMonotonicHost,
		TimestampUnit:        model.ReportTimestampUnitNS,
		TimestampPrecisionNS: 1,
		Streams:              append([]model.ReportStreamTime{}, streams...),
		Windows:              buildTimeWindows(evaluation.Baseline),
		MonotonicRanges:      buildMonotonicRanges(evaluation.Timebase),
		BranchTimings:        buildBranchTimings(evaluation.Timebase.Branches),
	}
	for _, stream := range streams {
		if stream.EarliestCapturedAt != nil &&
			(result.EarliestCapturedAt == nil ||
				stream.EarliestCapturedAt.Before(*result.EarliestCapturedAt)) {
			value := *stream.EarliestCapturedAt
			result.EarliestCapturedAt = &value
		}
		if stream.LatestCapturedAt != nil &&
			(result.LatestCapturedAt == nil ||
				stream.LatestCapturedAt.After(*result.LatestCapturedAt)) {
			value := *stream.LatestCapturedAt
			result.LatestCapturedAt = &value
		}
		for _, monotonic := range []*int64{
			stream.FirstObservedMonotonicNS,
			stream.LastObservedMonotonicNS,
		} {
			if monotonic == nil {
				continue
			}
			if result.MonotonicStartNS == nil || *monotonic < *result.MonotonicStartNS {
				value := *monotonic
				result.MonotonicStartNS = &value
			}
			if result.MonotonicEndNS == nil || *monotonic > *result.MonotonicEndNS {
				value := *monotonic
				result.MonotonicEndNS = &value
			}
		}
	}
	return result
}

func buildTimeWindows(
	baseline model.BaselineReplayReport,
) []model.ReportTimeWindow {
	windows := make([]model.ReportTimeWindow, 0, len(baseline.Scenes))
	for _, scene := range baseline.Scenes {
		window := model.ReportTimeWindow{
			SceneID:              scene.ID,
			ObservationID:        scene.ObservationID,
			EventID:              cloneStringPointer(scene.EventID),
			TriggeredAt:          scene.TriggeredAt.UTC(),
			TriggeredMonotonicNS: cloneInt64Pointer(scene.TriggeredMonotonicNS),
			PreWindowStart:       scene.PreWindowStart.UTC(),
			PreWindowEnd:         scene.PreWindowEnd.UTC(),
			PostWindowStart:      scene.PostWindowStart.UTC(),
			PostWindowEnd:        scene.PostWindowEnd.UTC(),
		}
		for _, observation := range baseline.Observations {
			if observation.ID != scene.ObservationID {
				continue
			}
			started := observation.StartedAt.UTC()
			window.ObservationStartedAt = &started
			window.ObservationEndedAt = cloneTimePointerUTC(observation.EndedAt)
			break
		}
		if scene.EventID != nil {
			for _, event := range baseline.Events {
				if event.ID != *scene.EventID {
					continue
				}
				started := event.StartedAt.UTC()
				confirmed := event.ConfirmedAt.UTC()
				window.EventStartedAt = &started
				window.EventConfirmedAt = &confirmed
				window.EventRecoveredAt = cloneTimePointerUTC(event.RecoveredAt)
				break
			}
		}
		windows = append(windows, window)
	}
	return windows
}

func buildMonotonicRanges(
	timebase diagnosis.DiagnosisTimebase,
) []model.ReportMonotonicRange {
	result := make([]model.ReportMonotonicRange, 0)
	appendRanges := func(kind string, ranges []diagnosis.DiagnosisTimeRange) {
		for _, value := range ranges {
			result = append(result, model.ReportMonotonicRange{
				Kind:             kind,
				ID:               value.ID,
				StartMonotonicNS: value.StartMonoNS,
				EndMonotonicNS:   value.EndMonoNS,
			})
		}
	}
	appendRanges("cpu_interval", timebase.CPUIntervals)
	appendRanges("template_window", timebase.TemplateWindows)
	appendRanges("signal_snapshot", timebase.Signals)
	appendRanges("attribution_interval", timebase.Attribution)
	appendRanges("source_sample", timebase.Sources)
	return result
}

func buildBranchTimings(
	values []diagnosis.DiagnosisBranchTiming,
) []model.ReportBranchTiming {
	result := make([]model.ReportBranchTiming, 0, len(values))
	for _, value := range values {
		result = append(result, model.ReportBranchTiming{
			BranchID:        value.BranchID,
			StartedMonoNS:   cloneInt64Pointer(value.StartedMonoNS),
			ConfirmedMonoNS: cloneInt64Pointer(value.ConfirmedMonoNS),
			EndedMonoNS:     cloneInt64Pointer(value.EndedMonoNS),
			RecoveredMonoNS: cloneInt64Pointer(value.RecoveredMonoNS),
		})
	}
	return result
}

func buildQuality(
	evaluation replay.DiagnosisEvaluation,
	notProvided []string,
) model.ReportQuality {
	statuses := []model.ReportStreamQuality{
		buildCPUQuality(evaluation.Record.Baseline.CPU, evaluation.Baseline),
		buildAttributionQuality(evaluation.Record.Baseline.Attribution, evaluation.Attribution),
		buildDigestQuality(evaluation.Record.Baseline.Digest),
		buildSourceQuality(evaluation.Source),
		buildSignalQuality(evaluation.Baseline),
	}
	overall := model.QualityOK
	flags := make([]string, 0)
	missing := make([]string, 0)
	for _, stream := range statuses {
		if stream.State == model.ReportStreamStateRecorded {
			overall = worseQuality(overall, stream.Status)
		}
		flags = append(flags, stream.Flags...)
		missing = append(missing, stream.Missing...)
	}
	overall = worseQuality(overall, evaluation.Ranking.Quality.Status)
	flags = append(flags, evaluation.Ranking.Quality.Flags...)
	missing = append(missing, evaluation.Ranking.Quality.Missing...)
	if len(notProvided) > 0 {
		overall = worseQuality(overall, model.QualityPartial)
	}
	flags = sortedUnique(flags)
	missing = sortedUnique(missing)
	if len(missing) > 0 && overall == model.QualityOK {
		overall = model.QualityPartial
	}
	return model.ReportQuality{
		Status:  overall,
		Flags:   flags,
		Missing: missing,
		Streams: statuses,
	}
}

func buildCPUQuality(
	record *model.CPUReplayRecord,
	baseline model.BaselineReplayReport,
) model.ReportStreamQuality {
	result := model.ReportStreamQuality{
		Stream:  model.ReportStreamCPU,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	if record == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.Status = model.QualityOK
	for _, sample := range record.Samples {
		result.Status = worseQuality(result.Status, sample.Quality.Status)
		result.Flags = append(result.Flags, sample.Quality.Flags...)
		result.Missing = append(result.Missing, sample.Quality.Missing...)
		result.Missing = append(result.Missing, sample.Capacity.Missing...)
	}
	for _, interval := range baseline.CPUIntervals {
		result.Status = worseQuality(result.Status, interval.CPU.Quality.Status)
		result.Flags = append(result.Flags, interval.CPU.Quality.Flags...)
		result.Missing = append(result.Missing, interval.CPU.Quality.Missing...)
		result.Missing = append(result.Missing, interval.CPU.Capacity.Missing...)
	}
	result.Flags = sortedUnique(result.Flags)
	result.Missing = sortedUnique(result.Missing)
	return result
}

func buildAttributionQuality(
	record *model.AttributionReplayRecord,
	replayed *model.AttributionReplayReport,
) model.ReportStreamQuality {
	result := model.ReportStreamQuality{
		Stream:  model.ReportStreamAttribution,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	if record == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.Status = model.QualityOK
	for _, round := range record.Rounds {
		for _, quality := range []model.AttributionQuality{
			round.Pre.Quality,
			round.Activity.Quality,
			round.Post.Quality,
		} {
			result.Status = worseQuality(result.Status, quality.Status)
			result.Flags = append(result.Flags, quality.Flags...)
			result.Missing = append(result.Missing, quality.Missing...)
		}
	}
	if replayed != nil {
		for _, interval := range replayed.Intervals {
			result.Status = worseQuality(result.Status, interval.Quality.Status)
			result.Flags = append(result.Flags, interval.Quality.Flags...)
			result.Missing = append(result.Missing, interval.Quality.Missing...)
		}
	}
	result.Flags = sortedUnique(result.Flags)
	result.Missing = sortedUnique(result.Missing)
	return result
}

func buildDigestQuality(record *model.DigestReplayRecord) model.ReportStreamQuality {
	result := model.ReportStreamQuality{
		Stream:  model.ReportStreamDigest,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	if record == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.Status = model.QualityOK
	for _, sample := range record.Samples {
		result.Status = worseQuality(result.Status, sample.Quality.Status)
		result.Flags = append(result.Flags, sample.Quality.Flags...)
		result.Missing = append(result.Missing, sample.Quality.Missing...)
	}
	result.Flags = sortedUnique(result.Flags)
	result.Missing = sortedUnique(result.Missing)
	return result
}

func buildSourceQuality(
	replayed *model.SourceReplayReport,
) model.ReportStreamQuality {
	result := model.ReportStreamQuality{
		Stream:  model.ReportStreamSource,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	if replayed == nil {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.Status = replayed.Quality.Status
	result.Flags = sortedUnique(append([]string{}, replayed.Quality.Flags...))
	result.Missing = sortedUnique(append([]string{}, replayed.Quality.Missing...))
	return result
}

func buildSignalQuality(
	baseline model.BaselineReplayReport,
) model.ReportStreamQuality {
	result := model.ReportStreamQuality{
		Stream:  model.ReportStreamSignal,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	if len(baseline.SignalSnapshots) == 0 {
		return result
	}
	result.State = model.ReportStreamStateRecorded
	result.Status = model.QualityOK
	for _, snapshot := range baseline.SignalSnapshots {
		quality := snapshot.Signal.Quality
		result.Status = worseQuality(result.Status, quality.Status)
		result.Flags = append(result.Flags, quality.Flags...)
		result.Missing = append(result.Missing, quality.Missing...)
		if snapshot.Signal.IO.State != "" &&
			snapshot.Signal.IO.Quality.Status != "" {
			ioQuality := snapshot.Signal.IO.Quality
			result.Status = worseQuality(result.Status, ioQuality.Status)
			result.Flags = append(result.Flags, ioQuality.Flags...)
			result.Missing = append(result.Missing, ioQuality.Missing...)
		}
	}
	result.Flags = sortedUnique(result.Flags)
	result.Missing = sortedUnique(result.Missing)
	return result
}

func buildBaseline(value model.BaselineReplayReport) model.ReportBaseline {
	return model.ReportBaseline{
		ComparableWindowNS: value.ComparableWindowNS,
		Sampling: model.BaselineSamplingReport{
			Changes:  cloneSlice(value.Sampling.Changes),
			Segments: cloneSlice(value.Sampling.Segments),
		},
		Snapshots:       cloneSlice(value.Snapshots),
		TemplateWindows: cloneSlice(value.TemplateWindows),
		Scenes:          cloneSlice(value.Scenes),
	}
}

func buildResources(evaluation replay.DiagnosisEvaluation) model.ReportResources {
	result := model.ReportResources{
		CPUIntervals:         cloneSlice(evaluation.Baseline.CPUIntervals),
		AttributionIntervals: cloneSlice(evaluation.Baseline.AttributionIntervals),
		AttributionRounds:    []model.AttributionRoundReport{},
		Executions:           []model.ExecutionAttributionReport{},
	}
	if evaluation.Attribution != nil {
		result.AttributionIntervals = cloneSlice(evaluation.Attribution.Intervals)
		result.AttributionRounds = cloneSlice(evaluation.Attribution.Rounds)
		result.Executions = cloneSlice(evaluation.Attribution.Executions)
	}
	return result
}

const eventCPUGroup = "event_sustained_execution_cpu"

func buildBranches(evaluation replay.DiagnosisEvaluation) []model.ReportBranch {
	cpu := selectCandidateGroup(
		"current_sustained_execution_cpu",
		evaluation.Ranking.Current.SustainedExecutionCPU.Metric,
		evaluation.Ranking.Current.SustainedExecutionCPU.Candidates,
	)
	cpuGroups := []model.ReportCandidateGroup{cpu}
	if evaluation.Focus != nil && len(evaluation.Focus.CPU) > 0 {
		cpuGroups = append(cpuGroups, selectCandidateGroup(eventCPUGroup, model.RankingMetricCPUCores, evaluation.Focus.CPU))
	}
	workloadGroups := make([]model.ReportCandidateGroup, 0, len(evaluation.Ranking.Current.CompletedWorkload)+1)
	for _, list := range evaluation.Ranking.Current.CompletedWorkload {
		workloadGroups = append(workloadGroups, selectCandidateGroup(
			"current_completed_workload:"+list.Metric,
			list.Metric,
			list.Candidates,
		))
	}
	workloadGroups = append(workloadGroups, selectCandidateGroup(
		"new_work",
		"",
		evaluation.Ranking.NewWork.Candidates,
	))
	signalIDs := make([]string, 0, len(evaluation.Baseline.SignalSnapshots))
	signalMissing := make([]string, 0)
	for _, snapshot := range evaluation.Baseline.SignalSnapshots {
		signalIDs = append(signalIDs, snapshot.ID)
		signalMissing = append(signalMissing, snapshot.Signal.Quality.Missing...)
	}
	return []model.ReportBranch{
		{
			Branch:            model.ReportBranchCPU,
			CandidateGroups:   cpuGroups,
			SignalSnapshotIDs: []string{},
			Missing:           sortedUnique(append([]string{}, evaluation.Ranking.Quality.Missing...)),
		},
		{
			Branch:            model.ReportBranchWorkload,
			CandidateGroups:   workloadGroups,
			SignalSnapshotIDs: []string{},
			Missing:           sortedUnique(append([]string{}, evaluation.Ranking.Quality.Missing...)),
		},
		{
			Branch:            model.ReportBranchLock,
			CandidateGroups:   []model.ReportCandidateGroup{},
			SignalSnapshotIDs: signalIDs,
			Missing:           sortedUnique(append([]string{}, signalMissing...)),
		},
		{
			Branch:            model.ReportBranchConnection,
			CandidateGroups:   []model.ReportCandidateGroup{},
			SignalSnapshotIDs: signalIDs,
			Missing:           sortedUnique(append([]string{}, signalMissing...)),
		},
	}
}

func selectCandidateGroup(
	id string,
	metric string,
	candidates []model.RankingCandidate,
) model.ReportCandidateGroup {
	selected := make([]model.RankingCandidate, 0)
	boundary := make([]model.RankingCandidate, 0)
	for _, candidate := range candidates {
		if candidate.InTopThree || candidate.CrossesTopThreeBoundary {
			selected = append(selected, candidate)
		}
		if candidate.CrossesTopThreeBoundary {
			boundary = append(boundary, candidate)
		}
	}
	return model.ReportCandidateGroup{
		ID:                id,
		Metric:            metric,
		Candidates:        selected,
		BoundaryTies:      boundary,
		OmittedCandidates: len(candidates) - len(selected),
	}
}

func buildRoles(diagnosisReport model.DiagnosisReplayReport) model.ReportRoles {
	result := model.ReportRoles{
		PressureSources: []model.DiagnosisAssessment{},
		AffectedParties: []model.DiagnosisAssessment{},
		Amplifiers:      []model.DiagnosisAssessment{},
		Unknown:         []model.DiagnosisAssessment{},
	}
	for _, assessment := range diagnosisReport.Assessments {
		switch assessment.Role {
		case model.DiagnosisRolePressureSource:
			result.PressureSources = append(result.PressureSources, assessment)
		case model.DiagnosisRoleAffectedParty:
			result.AffectedParties = append(result.AffectedParties, assessment)
		case model.DiagnosisRoleAmplifier:
			result.Amplifiers = append(result.Amplifiers, assessment)
		case model.DiagnosisRoleUnknown:
			result.Unknown = append(result.Unknown, assessment)
		}
	}
	return result
}

func buildEvents(
	baseline model.BaselineReplayReport,
	diagnosisReport model.DiagnosisReplayReport,
) model.ReportEvents {
	return model.ReportEvents{
		Observations:    cloneSlice(baseline.Observations),
		Events:          cloneSlice(baseline.Events),
		Branches:        cloneSlice(baseline.Branches),
		Recoveries:      cloneSlice(baseline.Recoveries),
		ShortPeaks:      cloneSlice(baseline.ShortPeaks),
		Timeline:        cloneSlice(baseline.Timeline),
		DiagnosisEvents: cloneSlice(diagnosisReport.Events),
	}
}

func buildEvidence(
	evaluation replay.DiagnosisEvaluation,
) model.DiagnosisEvidenceSet {
	result := model.DiagnosisEvidenceSet{
		Facts:           []model.DiagnosisEvidenceItem{},
		Inferences:      []model.DiagnosisEvidenceItem{},
		Counterevidence: []model.DiagnosisEvidenceItem{},
		Missing:         []string{},
	}
	seen := make(map[string]struct{})
	appendItem := func(
		values *[]model.DiagnosisEvidenceItem,
		item model.DiagnosisEvidenceItem,
	) {
		encoded, err := json.Marshal(item)
		if err != nil {
			return
		}
		key := string(encoded)
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		*values = append(*values, item)
	}
	appendSet := func(values model.DiagnosisEvidenceSet) {
		for _, item := range values.Facts {
			appendItem(&result.Facts, item)
		}
		for _, item := range values.Inferences {
			appendItem(&result.Inferences, item)
		}
		for _, item := range values.Counterevidence {
			appendItem(&result.Counterevidence, item)
		}
		result.Missing = append(result.Missing, values.Missing...)
	}
	appendRanking := func(
		template model.RankingTemplateIdentity,
		values model.RankingEvidenceSet,
	) {
		copyTemplate := cloneRankingTemplateIdentity(template)
		convert := func(item model.RankingEvidenceItem) model.DiagnosisEvidenceItem {
			return model.DiagnosisEvidenceItem{
				Code:     item.Code,
				Metric:   item.Metric,
				Value:    cloneFloatPointer(item.Value),
				WindowID: item.WindowID,
				Template: &copyTemplate,
			}
		}
		for _, item := range values.Facts {
			appendItem(&result.Facts, convert(item))
		}
		for _, item := range values.Inferences {
			appendItem(&result.Inferences, convert(item))
		}
		for _, item := range values.Counterevidence {
			appendItem(&result.Counterevidence, convert(item))
		}
		result.Missing = append(result.Missing, values.Missing...)
	}

	for _, event := range evaluation.Diagnosis.Events {
		appendSet(event.Evidence)
	}
	for _, assessment := range evaluation.Diagnosis.Assessments {
		appendSet(assessment.Evidence)
	}
	cpu := evaluation.Ranking.Current.SustainedExecutionCPU
	if evaluation.Focus != nil {
		for _, candidate := range evaluation.Focus.CPU {
			appendRanking(candidate.Template, candidate.Evidence)
		}
	}
	for _, candidate := range cpu.Candidates {
		appendRanking(candidate.Template, candidate.Evidence)
	}
	for _, list := range evaluation.Ranking.Current.CompletedWorkload {
		for _, candidate := range list.Candidates {
			appendRanking(candidate.Template, candidate.Evidence)
		}
	}
	for _, candidate := range evaluation.Ranking.NewWork.Candidates {
		appendRanking(candidate.Template, candidate.Evidence)
	}
	result.Missing = append(result.Missing, evaluation.Ranking.Quality.Missing...)
	for _, snapshot := range evaluation.Baseline.SignalSnapshots {
		appendCodes := func(
			values *[]model.DiagnosisEvidenceItem,
			codes []string,
		) {
			for _, code := range codes {
				appendItem(values, model.DiagnosisEvidenceItem{Code: code})
			}
		}
		appendCodes(&result.Facts, snapshot.Signal.Evidence.Facts)
		appendCodes(&result.Inferences, snapshot.Signal.Evidence.Inferences)
		appendCodes(&result.Counterevidence, snapshot.Signal.Evidence.Counterevidence)
		result.Missing = append(result.Missing, snapshot.Signal.Evidence.Missing...)
		result.Missing = append(result.Missing, snapshot.Signal.Quality.Missing...)
	}
	for _, branch := range evaluation.Baseline.Branches {
		eventID := ""
		if branch.EventID != nil {
			eventID = *branch.EventID
		}
		for _, item := range branch.Evidence {
			converted := model.DiagnosisEvidenceItem{
				Code:     item.Code,
				Metric:   item.Metric,
				Value:    cloneFloatPointer(item.Observed),
				EventID:  eventID,
				BranchID: branch.ID,
				Template: baselineEvidenceTemplate(item.Template),
			}
			switch item.Role {
			case "fact":
				appendItem(&result.Facts, converted)
			case "inference":
				appendItem(&result.Inferences, converted)
			case "counterevidence":
				appendItem(&result.Counterevidence, converted)
			}
			result.Missing = append(result.Missing, item.Missing...)
		}
		result.Missing = append(result.Missing, branch.Missing...)
	}
	if evaluation.Source != nil {
		result.Missing = append(result.Missing, evaluation.Source.Quality.Missing...)
	}
	result.Missing = sortedUnique(result.Missing)
	return result
}

func buildUnknowns(
	evaluation replay.DiagnosisEvaluation,
	notProvided []string,
) model.ReportUnknowns {
	result := model.ReportUnknowns{
		NotProvidedStreams:   append([]string{}, notProvided...),
		RankingCandidates:    []model.ReportUnknownRankingCandidate{},
		DiagnosisAssessments: []model.DiagnosisAssessment{},
	}
	appendCandidates := func(
		group string,
		metric string,
		candidates []model.RankingCandidate,
	) {
		for _, candidate := range candidates {
			if candidate.EvidenceLevel != model.RankingEvidenceUnknown {
				continue
			}
			result.RankingCandidates = append(
				result.RankingCandidates,
				model.ReportUnknownRankingCandidate{
					Group:     group,
					Metric:    metric,
					Candidate: candidate,
				},
			)
		}
	}
	cpu := evaluation.Ranking.Current.SustainedExecutionCPU
	appendCandidates("current_sustained_execution_cpu", cpu.Metric, cpu.Candidates)
	if evaluation.Focus != nil {
		appendCandidates(eventCPUGroup, cpu.Metric, evaluation.Focus.CPU)
	}
	for _, list := range evaluation.Ranking.Current.CompletedWorkload {
		appendCandidates("current_completed_workload:"+list.Metric, list.Metric, list.Candidates)
	}
	appendCandidates("new_work", "", evaluation.Ranking.NewWork.Candidates)
	for _, assessment := range evaluation.Diagnosis.Assessments {
		if assessment.Role == model.DiagnosisRoleUnknown ||
			assessment.Confidence == model.DiagnosisConfidenceUnknown {
			result.DiagnosisAssessments = append(result.DiagnosisAssessments, assessment)
		}
	}
	return result
}

func cloneRankingReport(value model.RankingReplayReport) model.RankingReplayReport {
	result := value
	result.Quality.Flags = cloneSlice(value.Quality.Flags)
	result.Quality.Missing = cloneSlice(value.Quality.Missing)
	result.Current.SustainedExecutionCPU.Candidates = cloneSlice(value.Current.SustainedExecutionCPU.Candidates)
	result.Current.CompletedWorkload = make([]model.RankingWorkloadList, 0, len(value.Current.CompletedWorkload))
	for _, list := range value.Current.CompletedWorkload {
		copyList := list
		copyList.Candidates = cloneSlice(list.Candidates)
		result.Current.CompletedWorkload = append(result.Current.CompletedWorkload, copyList)
	}
	result.NewWork.Candidates = cloneSlice(value.NewWork.Candidates)
	result.NewWork.ZeroDenominatorMetrics = cloneSlice(value.NewWork.ZeroDenominatorMetrics)
	return result
}

func cloneSourceReportPointer(
	value *model.SourceReplayReport,
) *model.SourceReplayReport {
	if value == nil {
		return nil
	}
	copyValue := *value
	copyValue.Quality.Flags = cloneSlice(value.Quality.Flags)
	copyValue.Quality.Missing = cloneSlice(value.Quality.Missing)
	copyValue.Templates = make([]model.SourceTemplateReport, 0, len(value.Templates))
	for _, template := range value.Templates {
		copyTemplate := template
		copyTemplate.Sources = cloneSlice(template.Sources)
		copyValue.Templates = append(copyValue.Templates, copyTemplate)
	}
	return &copyValue
}

func cloneRankingTemplateIdentity(
	value model.RankingTemplateIdentity,
) model.RankingTemplateIdentity {
	result := value
	result.Database = cloneStringPointer(value.Database)
	result.Digest = cloneStringPointer(value.Digest)
	result.Template = cloneStringPointer(value.Template)
	result.AttributionTemplateID = cloneStringPointer(value.AttributionTemplateID)
	return result
}

func baselineEvidenceTemplate(
	value *model.BaselineTemplateIdentity,
) *model.RankingTemplateIdentity {
	if value == nil {
		return nil
	}
	digest := value.Digest
	return &model.RankingTemplateIdentity{
		Scope:          value.Scope,
		Database:       cloneStringPointer(value.Database),
		Digest:         &digest,
		Template:       cloneStringPointer(value.Template),
		TemplateStatus: value.TemplateStatus,
	}
}

func cloneFloatPointer(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneSlice[T any](values []T) []T {
	return append([]T{}, values...)
}

func cloneStringPointer(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneInt64Pointer(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func int64Pointer(value int64) *int64 {
	return &value
}

func cloneTimePointerUTC(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := value.UTC()
	return &copyValue
}

func worseQuality(left, right model.QualityStatus) model.QualityStatus {
	if qualityRank(right) > qualityRank(left) {
		return right
	}
	return left
}

func qualityRank(value model.QualityStatus) int {
	switch value {
	case model.QualityInvalid:
		return 3
	case model.QualityUnavailable:
		return 2
	case model.QualityPartial:
		return 1
	case model.QualityOK:
		return 0
	default:
		return 2
	}
}

func sortedUnique(values []string) []string {
	output := append([]string{}, values...)
	sort.Strings(output)
	result := make([]string, 0, len(output))
	for _, value := range output {
		if value == "" || (len(result) > 0 && result[len(result)-1] == value) {
			continue
		}
		result = append(result, value)
	}
	return result
}
