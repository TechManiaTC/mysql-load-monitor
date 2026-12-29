package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

var (
	ErrUnsupportedReportSchemaVersion = errors.New("unsupported report schema version")
	ErrReportRuleVersionMismatch      = errors.New("report rule version mismatch")
	ErrInvalidReportRecord            = errors.New("invalid frozen diagnosis report")
)

func ValidateReport(value model.DiagnosisReport) error {
	if value.SchemaVersion != model.ReportSchemaVersion {
		return ErrUnsupportedReportSchemaVersion
	}
	if value.RuleVersion != model.ReportRuleVersion {
		return ErrReportRuleVersionMismatch
	}
	if value.ReportType != model.ReportTypeDiagnosis ||
		!validReportMode(value.Mode) {
		return invalidReport("metadata")
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) {
		return invalidReport("identity")
	}
	if !validateReportRules(value.InputRules) {
		return invalidReport("input rules")
	}
	if err := validateReportTime(value.Time); err != nil {
		return err
	}
	if err := validateReportQuality(value.Quality); err != nil {
		return err
	}
	if err := validateReportBaseline(value.Baseline); err != nil {
		return err
	}
	if err := validateReportResources(value.Resources); err != nil {
		return err
	}
	if err := validateReportBranches(value.Branches); err != nil {
		return err
	}
	if err := validateReportRoles(value.Roles); err != nil {
		return err
	}
	if err := validateRankingReport(value.Ranking); err != nil {
		return err
	}
	if err := validateSourceReport(value.Sources); err != nil {
		return err
	}
	if err := validateBaselineSignals(value.Signals); err != nil {
		return err
	}
	if err := validateReportEvents(value.Events); err != nil {
		return err
	}
	if !validateDiagnosisEvidence(value.Evidence) {
		return invalidReport("evidence")
	}
	if err := validateReportUnknowns(value.Unknowns); err != nil {
		return err
	}
	return nil
}

func EncodeReport(w io.Writer, value model.DiagnosisReport) error {
	if err := ValidateReport(value); err != nil {
		return err
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return invalidReport("json")
	}
	var normalized model.DiagnosisReport
	if err := json.Unmarshal(encoded, &normalized); err != nil {
		return invalidReport("json")
	}
	NormalizeReportTimes(&normalized)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(normalized); err != nil {
		return invalidReport("encode")
	}
	return nil
}

func DecodeReport(r io.Reader) (model.DiagnosisReport, error) {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	var value model.DiagnosisReport
	if err := decoder.Decode(&value); err != nil {
		return model.DiagnosisReport{}, invalidReport("json")
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return model.DiagnosisReport{}, invalidReport("trailing json")
	}
	NormalizeReportTimes(&value)
	if err := ValidateReport(value); err != nil {
		return model.DiagnosisReport{}, err
	}
	return value, nil
}

func WriteReportFile(path string, value model.DiagnosisReport) error {
	var buffer bytes.Buffer
	if err := EncodeReport(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadReportFile(path string) (model.DiagnosisReport, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.DiagnosisReport{}, err
	}
	defer file.Close()
	return DecodeReport(file)
}

func NormalizeReportTimes(value *model.DiagnosisReport) {
	normalizeOptionalReportTime(&value.Time.EarliestCapturedAt)
	normalizeOptionalReportTime(&value.Time.LatestCapturedAt)
	for index := range value.Time.Streams {
		normalizeOptionalReportTime(&value.Time.Streams[index].EarliestCapturedAt)
		normalizeOptionalReportTime(&value.Time.Streams[index].LatestCapturedAt)
	}
	for index := range value.Time.Windows {
		window := &value.Time.Windows[index]
		window.TriggeredAt = window.TriggeredAt.UTC()
		window.PreWindowStart = window.PreWindowStart.UTC()
		window.PreWindowEnd = window.PreWindowEnd.UTC()
		window.PostWindowStart = window.PostWindowStart.UTC()
		window.PostWindowEnd = window.PostWindowEnd.UTC()
		normalizeOptionalReportTime(&window.ObservationStartedAt)
		normalizeOptionalReportTime(&window.ObservationEndedAt)
		normalizeOptionalReportTime(&window.EventStartedAt)
		normalizeOptionalReportTime(&window.EventConfirmedAt)
		normalizeOptionalReportTime(&window.EventRecoveredAt)
	}
	for index := range value.Baseline.Sampling.Changes {
		value.Baseline.Sampling.Changes[index].EffectiveAt =
			value.Baseline.Sampling.Changes[index].EffectiveAt.UTC()
	}
	for index := range value.Baseline.Sampling.Segments {
		segment := &value.Baseline.Sampling.Segments[index]
		segment.StartAt = segment.StartAt.UTC()
		normalizeOptionalReportTime(&segment.EndAt)
	}
	for index := range value.Baseline.Snapshots {
		value.Baseline.Snapshots[index].FrozenAt =
			value.Baseline.Snapshots[index].FrozenAt.UTC()
		value.Baseline.Snapshots[index].EligibleEnd =
			value.Baseline.Snapshots[index].EligibleEnd.UTC()
	}
	for index := range value.Baseline.TemplateWindows {
		window := &value.Baseline.TemplateWindows[index]
		window.StartAt = window.StartAt.UTC()
		window.EndAt = window.EndAt.UTC()
	}
	for index := range value.Baseline.Scenes {
		normalizeBaselineSceneTimes(&value.Baseline.Scenes[index])
	}
	for index := range value.Resources.CPUIntervals {
		interval := &value.Resources.CPUIntervals[index].CPU
		interval.StartAt = interval.StartAt.UTC()
		interval.EndAt = interval.EndAt.UTC()
	}
	for index := range value.Resources.AttributionIntervals {
		interval := &value.Resources.AttributionIntervals[index]
		interval.StartAt = interval.StartAt.UTC()
		interval.EndAt = interval.EndAt.UTC()
	}
	for index := range value.Resources.AttributionRounds {
		value.Resources.AttributionRounds[index].CapturedAt =
			value.Resources.AttributionRounds[index].CapturedAt.UTC()
	}
	for index := range value.Resources.Executions {
		execution := &value.Resources.Executions[index]
		execution.FirstObservedAt = execution.FirstObservedAt.UTC()
		execution.LastObservedAt = execution.LastObservedAt.UTC()
	}
	for index := range value.Signals {
		value.Signals[index].Signal.CapturedAt =
			value.Signals[index].Signal.CapturedAt.UTC()
	}
	normalizeRankingTimes(&value.Ranking)
	for index := range value.Branches {
		for groupIndex := range value.Branches[index].CandidateGroups {
			group := &value.Branches[index].CandidateGroups[groupIndex]
			normalizeRankingCandidatesTimes(group.Candidates)
			normalizeRankingCandidatesTimes(group.BoundaryTies)
		}
	}
	for index := range value.Unknowns.RankingCandidates {
		normalizeRankingCandidateTime(
			&value.Unknowns.RankingCandidates[index].Candidate,
		)
	}
	for index := range value.Events.Observations {
		observation := &value.Events.Observations[index]
		observation.StartedAt = observation.StartedAt.UTC()
		normalizeOptionalReportTime(&observation.ConfirmedAt)
		normalizeOptionalReportTime(&observation.EndedAt)
	}
	for index := range value.Events.Events {
		event := &value.Events.Events[index]
		event.StartedAt = event.StartedAt.UTC()
		event.ConfirmedAt = event.ConfirmedAt.UTC()
		normalizeOptionalReportTime(&event.RecoveredAt)
	}
	for index := range value.Events.Branches {
		normalizeBaselineBranchTimes(&value.Events.Branches[index])
	}
	for index := range value.Events.Recoveries {
		value.Events.Recoveries[index].At =
			value.Events.Recoveries[index].At.UTC()
	}
	for index := range value.Events.ShortPeaks {
		peak := &value.Events.ShortPeaks[index]
		peak.StartedAt = peak.StartedAt.UTC()
		peak.EndedAt = peak.EndedAt.UTC()
	}
	for index := range value.Events.Timeline {
		value.Events.Timeline[index].At =
			value.Events.Timeline[index].At.UTC()
	}
	for index := range value.Events.DiagnosisEvents {
		event := &value.Events.DiagnosisEvents[index]
		event.StartedAt = event.StartedAt.UTC()
		event.ConfirmedAt = event.ConfirmedAt.UTC()
		normalizeOptionalReportTime(&event.RecoveredAt)
	}
}

func normalizeOptionalReportTime(value **time.Time) {
	if value == nil || *value == nil {
		return
	}
	normalized := (*value).UTC()
	*value = &normalized
}

func normalizeBaselineSceneTimes(value *model.BaselineScene) {
	value.TriggeredAt = value.TriggeredAt.UTC()
	value.PreWindowStart = value.PreWindowStart.UTC()
	value.PreWindowEnd = value.PreWindowEnd.UTC()
	value.PostWindowStart = value.PostWindowStart.UTC()
	value.PostWindowEnd = value.PostWindowEnd.UTC()
	normalizeOptionalReportTime(&value.AvailableEvidenceStart)
	normalizeOptionalReportTime(&value.AvailableEvidenceEnd)
	for index := range value.Gaps {
		value.Gaps[index].StartAt = value.Gaps[index].StartAt.UTC()
		value.Gaps[index].EndAt = value.Gaps[index].EndAt.UTC()
	}
}

func normalizeBaselineBranchTimes(value *model.BaselineBranch) {
	value.StartedAt = value.StartedAt.UTC()
	normalizeOptionalReportTime(&value.ConfirmedAt)
	normalizeOptionalReportTime(&value.EndedAt)
	normalizeOptionalReportTime(&value.RecoveredAt)
	normalizeOptionalReportTime(&value.Recovery.HealthySince)
	normalizeOptionalReportTime(&value.Recovery.InterruptedAt)
	for index := range value.Evidence {
		value.Evidence[index].At = value.Evidence[index].At.UTC()
	}
}

func normalizeRankingTimes(value *model.RankingReplayReport) {
	normalizeRankingCandidatesTimes(
		value.Current.SustainedExecutionCPU.Candidates,
	)
	for index := range value.Current.CompletedWorkload {
		normalizeRankingCandidatesTimes(
			value.Current.CompletedWorkload[index].Candidates,
		)
	}
	normalizeRankingCandidatesTimes(value.NewWork.Candidates)
}

func normalizeRankingCandidatesTimes(values []model.RankingCandidate) {
	for index := range values {
		normalizeRankingCandidateTime(&values[index])
	}
}

func normalizeRankingCandidateTime(value *model.RankingCandidate) {
	if value.FirstAnomalyWindow != nil {
		value.FirstAnomalyWindow.EndAt =
			value.FirstAnomalyWindow.EndAt.UTC()
	}
}

func validateReportRules(value model.ReportInputRules) bool {
	return value.CPU == model.CPURuleVersion &&
		value.Attribution == model.AttributionRuleVersion &&
		value.Digest == model.DigestRuleVersion &&
		value.Source == model.SourceRuleVersion &&
		value.Signal == model.SignalRuleVersion &&
		value.Baseline == model.BaselineRuleVersion &&
		value.Ranking == model.RankingRuleVersion &&
		value.Diagnosis == model.DiagnosisRuleVersion
}

func validReportMode(value model.ReportMode) bool {
	return value == model.ReportModeLive ||
		value == model.ReportModeHistorical
}

func validateReportTime(value model.ReportTime) error {
	if value.WallClock != model.ReportWallClockUTC ||
		value.MonotonicClock != model.ReportMonotonicHost ||
		value.TimestampUnit != model.ReportTimestampUnitNS ||
		value.TimestampPrecisionNS != 1 {
		return invalidReport("time contract")
	}
	if !validOptionalReportTime(value.EarliestCapturedAt) ||
		!validOptionalReportTime(value.LatestCapturedAt) ||
		(value.MonotonicStartNS != nil && *value.MonotonicStartNS < 0) ||
		(value.MonotonicEndNS != nil && *value.MonotonicEndNS < 0) {
		return invalidReport("time bounds")
	}
	if value.Streams == nil || len(value.Streams) != 5 {
		return invalidReport("time streams")
	}
	wantStreams := []string{
		model.ReportStreamCPU,
		model.ReportStreamAttribution,
		model.ReportStreamDigest,
		model.ReportStreamSource,
		model.ReportStreamSignal,
	}
	for index, stream := range value.Streams {
		if stream.Stream != wantStreams[index] ||
			!validReportStreamState(stream.State) ||
			stream.SampleCount < 0 ||
			(stream.RequestedIntervalNS != nil && *stream.RequestedIntervalNS <= 0) ||
			!validOptionalReportTime(stream.EarliestCapturedAt) ||
			!validOptionalReportTime(stream.LatestCapturedAt) ||
			(stream.FirstObservedMonotonicNS != nil && *stream.FirstObservedMonotonicNS < 0) ||
			(stream.LastObservedMonotonicNS != nil && *stream.LastObservedMonotonicNS < 0) ||
			(stream.FirstObservedMonotonicNS != nil &&
				stream.LastObservedMonotonicNS != nil &&
				*stream.FirstObservedMonotonicNS > *stream.LastObservedMonotonicNS) ||
			!validActualIntervalBounds(stream) {
			return invalidReport("time stream")
		}
	}
	if value.Windows == nil {
		return invalidReport("time windows")
	}
	for _, window := range value.Windows {
		if !validReportToken(window.SceneID) ||
			!validReportToken(window.ObservationID) ||
			!validOptionalReportToken(window.EventID) ||
			window.TriggeredAt.IsZero() ||
			!validOptionalNonNegative(window.TriggeredMonotonicNS) ||
			window.PreWindowStart.IsZero() ||
			window.PreWindowEnd.IsZero() ||
			window.PostWindowStart.IsZero() ||
			window.PostWindowEnd.IsZero() ||
			!validOptionalReportTime(window.ObservationStartedAt) ||
			!validOptionalReportTime(window.ObservationEndedAt) ||
			!validOptionalReportTime(window.EventStartedAt) ||
			!validOptionalReportTime(window.EventConfirmedAt) ||
			!validOptionalReportTime(window.EventRecoveredAt) {
			return invalidReport("time window")
		}
	}
	if value.MonotonicRanges == nil || value.BranchTimings == nil {
		return invalidReport("monotonic timebase")
	}
	for _, item := range value.MonotonicRanges {
		switch item.Kind {
		case "cpu_interval",
			"template_window",
			"signal_snapshot",
			"attribution_interval",
			"source_sample":
		default:
			return invalidReport("monotonic range kind")
		}
		if !validReportToken(item.ID) ||
			item.StartMonotonicNS < 0 ||
			item.EndMonotonicNS < item.StartMonotonicNS {
			return invalidReport("monotonic range")
		}
	}
	for _, timing := range value.BranchTimings {
		if !validReportToken(timing.BranchID) ||
			!validOptionalNonNegative(timing.StartedMonoNS) ||
			!validOptionalNonNegative(timing.ConfirmedMonoNS) ||
			!validOptionalNonNegative(timing.EndedMonoNS) ||
			!validOptionalNonNegative(timing.RecoveredMonoNS) {
			return invalidReport("branch timing")
		}
	}
	return nil
}

func validActualIntervalBounds(stream model.ReportStreamTime) bool {
	if stream.ActualIntervalMinNS == nil && stream.ActualIntervalMaxNS == nil {
		return true
	}
	if stream.ActualIntervalMinNS == nil || stream.ActualIntervalMaxNS == nil {
		return false
	}
	return *stream.ActualIntervalMinNS > 0 &&
		*stream.ActualIntervalMaxNS >= *stream.ActualIntervalMinNS
}

func validateReportQuality(value model.ReportQuality) error {
	if !validQualityStatus(value.Status) ||
		!validReportStrings(value.Flags) ||
		!validReportStrings(value.Missing) ||
		value.Streams == nil ||
		len(value.Streams) != 5 {
		return invalidReport("quality")
	}
	wantStreams := []string{
		model.ReportStreamCPU,
		model.ReportStreamAttribution,
		model.ReportStreamDigest,
		model.ReportStreamSource,
		model.ReportStreamSignal,
	}
	for index, stream := range value.Streams {
		if stream.Stream != wantStreams[index] ||
			!validReportStreamState(stream.State) ||
			!validQualityStatus(stream.Status) ||
			!validReportStreamQualityParts(
				stream.Stream,
				stream.Flags,
				stream.Missing,
			) {
			return invalidReport("stream quality")
		}
	}
	return nil
}

func validateReportBaseline(value model.ReportBaseline) error {
	if value.ComparableWindowNS <= 0 ||
		value.Snapshots == nil ||
		value.TemplateWindows == nil ||
		value.Scenes == nil ||
		value.Sampling.Changes == nil ||
		value.Sampling.Segments == nil {
		return invalidReport("baseline")
	}
	for _, change := range value.Sampling.Changes {
		if change.EffectiveAt.IsZero() ||
			!validBaselineSamplingTier(change.Tier) ||
			!validBaselineSamplingReason(change.Reason) ||
			change.ResourceIntervalNS <= 0 ||
			change.DigestIntervalNS <= 0 ||
			change.SignalIntervalNS <= 0 {
			return invalidReport("baseline sampling change")
		}
	}
	for _, segment := range value.Sampling.Segments {
		if segment.StartAt.IsZero() ||
			!validOptionalReportTime(segment.EndAt) ||
			!validBaselineSamplingTier(segment.Tier) ||
			!validBaselineSamplingReason(segment.Reason) ||
			segment.ResourceIntervalNS <= 0 ||
			segment.DigestIntervalNS <= 0 ||
			segment.SignalIntervalNS <= 0 {
			return invalidReport("baseline sampling segment")
		}
	}
	for _, snapshot := range value.Snapshots {
		if !validReportToken(snapshot.ID) ||
			snapshot.FrozenAt.IsZero() ||
			snapshot.EligibleEnd.IsZero() ||
			!validOptionalNonNegative(snapshot.FrozenMonotonicNS) ||
			!validOptionalNonNegative(snapshot.EligibleEndMonotonicNS) ||
			(snapshot.FrozenMonotonicNS == nil) != (snapshot.EligibleEndMonotonicNS == nil) ||
			(snapshot.FrozenMonotonicNS != nil &&
				*snapshot.EligibleEndMonotonicNS > *snapshot.FrozenMonotonicNS) ||
			(snapshot.CPUWindowIDs != nil &&
				!validReportStrings(snapshot.CPUWindowIDs)) ||
			(snapshot.TemplateWindowIDs != nil &&
				!validReportStrings(snapshot.TemplateWindowIDs)) {
			return invalidReport("baseline snapshot")
		}
		for _, template := range snapshot.Templates {
			if !validateBaselineTemplateProfile(template) {
				return invalidReport("baseline template profile")
			}
		}
	}
	for _, window := range value.TemplateWindows {
		if !validReportToken(window.ID) ||
			window.StartAt.IsZero() ||
			window.EndAt.IsZero() ||
			window.ActualDurationNS < 0 ||
			!validBaselineSamplingTier(window.SamplingTier) ||
			!validBaselineSamplingReason(window.SamplingReason) ||
			!validateDigestQuality(window.Quality) {
			return invalidReport("template window")
		}
		for _, template := range window.Templates {
			if !validateDigestTemplateDelta(template) {
				return invalidReport("template delta")
			}
		}
		if window.CommonBucket != nil &&
			!validDigestChangeStatus(window.CommonBucket.Status) {
			return invalidReport("common digest bucket")
		}
	}
	for _, scene := range value.Scenes {
		if !validateBaselineScene(scene) {
			return invalidReport("baseline scene")
		}
	}
	return nil
}

func validateBaselineScene(value model.BaselineScene) bool {
	if !validReportToken(value.ID) ||
		!validReportToken(value.ObservationID) ||
		!validOptionalReportToken(value.EventID) ||
		value.TriggeredAt.IsZero() ||
		!validOptionalNonNegative(value.TriggeredMonotonicNS) ||
		value.PreWindowStart.IsZero() ||
		value.PreWindowEnd.IsZero() ||
		value.PostWindowStart.IsZero() ||
		value.PostWindowEnd.IsZero() ||
		!validOptionalReportTime(value.AvailableEvidenceStart) ||
		!validOptionalReportTime(value.AvailableEvidenceEnd) ||
		!validReportStrings(value.FrozenEvidenceIDs) ||
		!validReportStrings(value.RetainedEvidenceIDs) ||
		!validReportToken(value.Status) {
		return false
	}
	for _, gap := range value.Gaps {
		if !validReportToken(gap.Source) ||
			gap.StartAt.IsZero() ||
			gap.EndAt.IsZero() ||
			!validReportToken(gap.Reason) {
			return false
		}
	}
	return true
}

func validateBaselineTemplateProfile(value model.BaselineTemplateProfile) bool {
	if !validDigestScope(value.Scope) ||
		!validOptionalDatabase(value.Database) ||
		!validRawDigest(value.Digest) ||
		!validateDigestTemplateString(value.Template, value.TemplateStatus) ||
		value.PresentWindows < 0 {
		return false
	}
	return true
}

func validateReportResources(value model.ReportResources) error {
	if value.CPUIntervals == nil ||
		value.AttributionIntervals == nil ||
		value.AttributionRounds == nil ||
		value.Executions == nil {
		return invalidReport("resources")
	}
	for _, interval := range value.CPUIntervals {
		if !validReportToken(interval.ID) ||
			interval.CPU.StartAt.IsZero() ||
			interval.CPU.EndAt.IsZero() ||
			(interval.CPU.Quality.GapNS != nil &&
				*interval.CPU.Quality.GapNS < 0) ||
			!validQualityStatus(interval.CPU.Quality.Status) ||
			!validFlags(interval.CPU.Quality.Flags) ||
			!validReasons(interval.CPU.Quality.Missing) ||
			!validReasons(interval.CPU.Capacity.Missing) ||
			!validCapacityConfidence(interval.CPU.Capacity.Confidence) {
			return invalidReport("CPU interval")
		}
	}
	for _, interval := range value.AttributionIntervals {
		if interval.Sequence == 0 ||
			interval.StartAt.IsZero() ||
			interval.EndAt.IsZero() ||
			!validAttributionQuality(interval.Quality) {
			return invalidReport("attribution interval")
		}
		for _, attribution := range interval.Attributions {
			if !validReportToken(attribution.ExecutionID) ||
				!privacy.ValidTemplate(attribution.TemplateID) ||
				attribution.Cores < 0 {
				return invalidReport("attribution")
			}
		}
	}
	for _, round := range value.AttributionRounds {
		if round.Sequence == 0 ||
			round.CapturedAt.IsZero() ||
			round.MonotonicNS < 0 ||
			!validAccessState(round.Access) ||
			!validAccessState(round.WaitAccess) ||
			!validAttributionQuality(round.Quality) {
			return invalidReport("attribution round")
		}
		for _, execution := range round.ActiveExecutions {
			if !validReportToken(execution.ExecutionID) ||
				!privacy.ValidTemplate(execution.TemplateID) ||
				!validMappingStatus(execution.MappingStatus) ||
				!validWaitFields(
					execution.WaitState,
					execution.WaitEventTemplate,
				) {
				return invalidReport("active execution")
			}
		}
	}
	for _, execution := range value.Executions {
		if !validReportToken(execution.ExecutionID) ||
			!privacy.ValidTemplate(execution.TemplateID) ||
			execution.FirstObservedAt.IsZero() ||
			execution.LastObservedAt.IsZero() ||
			!validExecutionStatus(execution.Status) ||
			!validMappingStatus(execution.MappingStatus) ||
			!validWaitFields(
				execution.WaitState,
				execution.WaitEventTemplate,
			) ||
			!validAttributionQuality(execution.Quality) {
			return invalidReport("execution")
		}
	}
	return nil
}

func validateReportBranches(values []model.ReportBranch) error {
	if values == nil || len(values) != 4 {
		return invalidReport("branches")
	}
	want := []string{
		model.ReportBranchCPU,
		model.ReportBranchWorkload,
		model.ReportBranchLock,
		model.ReportBranchConnection,
	}
	for index, branch := range values {
		if branch.Branch != want[index] ||
			branch.CandidateGroups == nil ||
			!validReportStrings(branch.SignalSnapshotIDs) ||
			!validReportStrings(branch.Missing) {
			return invalidReport("branch")
		}
		for _, group := range branch.CandidateGroups {
			if !validReportToken(group.ID) ||
				(group.Metric != "" && !validReportToken(group.Metric)) ||
				group.Candidates == nil ||
				group.BoundaryTies == nil ||
				group.OmittedCandidates < 0 {
				return invalidReport("candidate group")
			}
			for _, candidate := range group.Candidates {
				if !validateRankingCandidate(candidate) {
					return invalidReport("candidate")
				}
			}
			for _, candidate := range group.BoundaryTies {
				if !validateRankingCandidate(candidate) {
					return invalidReport("boundary candidate")
				}
			}
		}
	}
	return nil
}

func validateReportRoles(value model.ReportRoles) error {
	if value.PressureSources == nil ||
		value.AffectedParties == nil ||
		value.Amplifiers == nil ||
		value.Unknown == nil {
		return invalidReport("roles")
	}
	groups := [][]model.DiagnosisAssessment{
		value.PressureSources,
		value.AffectedParties,
		value.Amplifiers,
		value.Unknown,
	}
	for _, group := range groups {
		for _, assessment := range group {
			if !validateDiagnosisAssessment(assessment) {
				return invalidReport("role assessment")
			}
		}
	}
	return nil
}

func validateRankingReport(value model.RankingReplayReport) error {
	if value.SchemaVersion != model.RankingSchemaVersion ||
		value.RuleVersion != model.RankingRuleVersion ||
		!ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) ||
		!validQualityStatus(value.Quality.Status) ||
		!validReportStrings(value.Quality.Flags) ||
		!validReportStrings(value.Quality.Missing) ||
		value.Current.CompletedWorkload == nil ||
		(value.Current.SustainedExecutionCPU.Metric != "" &&
			!validReportToken(value.Current.SustainedExecutionCPU.Metric)) ||
		value.Current.SustainedExecutionCPU.Candidates == nil ||
		value.NewWork.Candidates == nil ||
		value.NewWork.ZeroDenominatorMetrics == nil {
		return invalidReport("ranking")
	}
	for _, candidate := range value.Current.SustainedExecutionCPU.Candidates {
		if !validateRankingCandidate(candidate) {
			return invalidReport("CPU candidate")
		}
	}
	for _, list := range value.Current.CompletedWorkload {
		if !validReportToken(list.Metric) || list.Candidates == nil {
			return invalidReport("workload list")
		}
		for _, candidate := range list.Candidates {
			if !validateRankingCandidate(candidate) {
				return invalidReport("workload candidate")
			}
		}
	}
	for _, candidate := range value.NewWork.Candidates {
		if !validateRankingCandidate(candidate) {
			return invalidReport("new work candidate")
		}
	}
	if !validReportStrings(value.NewWork.ZeroDenominatorMetrics) {
		return invalidReport("zero denominator metrics")
	}
	return nil
}

func validateRankingCandidate(value model.RankingCandidate) bool {
	if !validateRankingTemplate(value.Template) ||
		(value.Metric != "" && !validReportToken(value.Metric)) ||
		!validRankingEvidenceLevel(value.EvidenceLevel) ||
		value.Rank < 0 ||
		value.TieSize < 0 ||
		(value.TieGroup != "" && !validReportToken(value.TieGroup)) ||
		!validReportStrings(value.ReasonCodes) ||
		!validateRankingEvidence(value.Evidence) {
		return false
	}
	if value.FirstAnomalyWindow != nil {
		if !validReportToken(value.FirstAnomalyWindow.ID) ||
			value.FirstAnomalyWindow.Sequence == 0 ||
			value.FirstAnomalyWindow.EndAt.IsZero() {
			return false
		}
	}
	for _, dimension := range value.Dimensions {
		if !validReportToken(dimension.Metric) {
			return false
		}
	}
	return true
}

func validateRankingEvidence(value model.RankingEvidenceSet) bool {
	if value.Facts == nil ||
		value.Inferences == nil ||
		value.Counterevidence == nil ||
		value.Missing == nil ||
		!validReportStrings(value.Missing) {
		return false
	}
	for _, items := range [][]model.RankingEvidenceItem{
		value.Facts,
		value.Inferences,
		value.Counterevidence,
	} {
		for _, item := range items {
			if !validReportToken(item.Code) ||
				(item.Metric != "" && !validReportToken(item.Metric)) ||
				(item.WindowID != "" && !validReportToken(item.WindowID)) {
				return false
			}
		}
	}
	return true
}

func validateRankingTemplate(value model.RankingTemplateIdentity) bool {
	if !validOptionalDatabase(value.Database) {
		return false
	}
	if value.AttributionTemplateID != nil {
		if !privacy.ValidTemplate(*value.AttributionTemplateID) {
			return false
		}
		return value.Digest == nil &&
			value.Template == nil &&
			value.Scope == "" &&
			value.TemplateStatus == ""
	}
	if !validDigestScope(value.Scope) ||
		value.Digest == nil ||
		!validRawDigest(*value.Digest) {
		return false
	}
	return validateDigestTemplateString(value.Template, value.TemplateStatus)
}

func validateDigestTemplateDelta(value model.DigestTemplateDelta) bool {
	if !validDigestScope(value.Scope) ||
		!validOptionalDatabase(value.Database) ||
		!validRawDigest(value.Digest) ||
		!validateDigestTemplateString(value.Template, value.TemplateStatus) ||
		!validDigestChangeStatus(value.Status) {
		return false
	}
	return true
}

func validateDigestQuality(value model.DigestQuality) bool {
	return validQualityStatus(value.Status) &&
		(value.GapNS == nil || *value.GapNS >= 0) &&
		validDigestFlags(value.Flags) &&
		validDigestReasons(value.Missing)
}

func validateBaselineTemplate(value *model.BaselineTemplateIdentity) bool {
	if value == nil {
		return true
	}
	return validDigestScope(value.Scope) &&
		validOptionalDatabase(value.Database) &&
		validRawDigest(value.Digest) &&
		validateDigestTemplateString(value.Template, value.TemplateStatus)
}

func validateDigestTemplateString(
	value *string,
	status model.DigestTemplateStatus,
) bool {
	switch status {
	case model.DigestTemplateAvailable:
		if value == nil {
			return false
		}
		sanitized, got := privacy.SanitizeDigestText(*value, 1_024)
		return got == model.DigestTemplateAvailable && sanitized == *value
	case model.DigestTemplateMissing,
		model.DigestTemplateUnsafe,
		model.DigestTemplateTruncated,
		model.DigestTemplateNotApplicable:
		return value == nil
	default:
		return false
	}
}

func validateSourceReport(value *model.SourceReplayReport) error {
	if value == nil {
		return nil
	}
	if value.SchemaVersion != model.SourceSchemaVersion ||
		value.RuleVersion != model.SourceRuleVersion ||
		!ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) {
		return invalidReport("source metadata")
	}
	if label, ok := privacy.SafeDatabaseLabel(value.TargetDatabase); !ok || label != value.TargetDatabase {
		return invalidReport("source database")
	}
	if !validQualityStatus(value.Quality.Status) ||
		!validReportStrings(value.Quality.Flags) ||
		!validReportStrings(value.Quality.Missing) ||
		!validSourceObservationState(value.ObservationState) ||
		value.Templates == nil {
		return invalidReport("source quality")
	}
	for _, template := range value.Templates {
		if !validateSourceTemplateReport(template) {
			return invalidReport("source template")
		}
	}
	return nil
}

func validateSourceTemplateReport(value model.SourceTemplateReport) bool {
	if !privacy.ValidTemplate(value.TemplateID) || value.Sources == nil {
		return false
	}
	for _, group := range value.Sources {
		if !validateSourceGroup(group) {
			return false
		}
	}
	return true
}

func validateSourceGroup(value model.SourceGroupReport) bool {
	if !validSourceKind(value.Kind) ||
		!validSourceScope(value.Scope) ||
		!validReportStrings(value.Apps) ||
		value.ObservedSamples == 0 {
		return false
	}
	switch value.Kind {
	case model.SourceKindHTTP:
		if value.Method == nil ||
			value.Route == nil ||
			value.Task != nil ||
			len(value.UnknownReasons) != 0 {
			return false
		}
		for _, app := range value.Apps {
			appCopy := app
			identity := model.SourceIdentity{
				Kind:   model.SourceKindHTTP,
				App:    &appCopy,
				Method: value.Method,
				Route:  value.Route,
			}
			if !privacy.ValidSourceIdentity(identity) {
				return false
			}
		}
		if len(value.Apps) == 0 {
			return privacy.ValidSourceIdentity(model.SourceIdentity{
				Kind:   model.SourceKindHTTP,
				Method: value.Method,
				Route:  value.Route,
			})
		}
	case model.SourceKindTask:
		if value.Method != nil ||
			value.Route != nil ||
			value.Task == nil ||
			len(value.UnknownReasons) != 0 {
			return false
		}
		for _, app := range value.Apps {
			appCopy := app
			identity := model.SourceIdentity{
				Kind: model.SourceKindTask,
				App:  &appCopy,
				Task: value.Task,
			}
			if !privacy.ValidSourceIdentity(identity) {
				return false
			}
		}
		if len(value.Apps) == 0 {
			return privacy.ValidSourceIdentity(model.SourceIdentity{
				Kind: model.SourceKindTask,
				Task: value.Task,
			})
		}
	case model.SourceKindUnknown:
		if len(value.Apps) != 0 ||
			value.Method != nil ||
			value.Route != nil ||
			value.Task != nil ||
			len(value.UnknownReasons) == 0 {
			return false
		}
		for _, reason := range value.UnknownReasons {
			if !privacy.ValidSourceIdentity(model.SourceIdentity{
				Kind:   model.SourceKindUnknown,
				Reason: reason.Reason,
			}) || reason.ObservedSamples == 0 {
				return false
			}
		}
	}
	return true
}

func validateBaselineSignals(values []model.BaselineSignalSnapshot) error {
	if values == nil {
		return invalidReport("signals")
	}
	for _, snapshot := range values {
		signal := snapshot.Signal
		if !validReportToken(snapshot.ID) ||
			signal.Sequence == 0 ||
			(signal.ServerGeneration != "" &&
				!validReportToken(signal.ServerGeneration)) ||
			signal.CapturedAt.IsZero() ||
			signal.MonotonicNS < 0 ||
			(signal.Quality.GapNS != nil && *signal.Quality.GapNS < 0) ||
			!validQualityStatus(signal.Quality.Status) ||
			!validSignalFlags(signal.Quality.Flags) ||
			!validSignalReasons(signal.Quality.Missing) ||
			!validSignalSources(signal.Sources) ||
			!validSignalConnectionState(signal.Connection.ConnectionRefusalState) ||
			!validSignalIOReport(signal.IO) ||
			!validSignalEvidence(signal.Evidence) ||
			signal.RowLocks.Edges == nil ||
			signal.RowLocks.Blockers == nil ||
			signal.RowLocks.Chains == nil ||
			signal.RowLocks.Cycles == nil ||
			signal.RowLocks.Unresolved == nil ||
			signal.Metadata.Objects == nil {
			return invalidReport("signal snapshot")
		}
		for _, transaction := range signal.RowLocks.Edges {
			if !validReportToken(transaction.WaitingTransactionID) ||
				!validReportToken(transaction.BlockingTransactionID) {
				return invalidReport("lock edge")
			}
		}
		for _, blocker := range signal.RowLocks.Blockers {
			if !validReportToken(blocker.TransactionID) ||
				!validConnectionState(blocker.ConnectionState) ||
				blocker.BlockedCount <= 0 ||
				!validReportStrings(blocker.BlockedTransactionIDs) ||
				!validOptionalNonNegative(blocker.MaxWaitDurationNS) {
				return invalidReport("lock blocker")
			}
		}
		for _, chain := range signal.RowLocks.Chains {
			if !validReportToken(chain.WaitingTransactionID) ||
				!validReportToken(chain.TerminalTransactionID) ||
				!validConnectionState(chain.TerminalConnectionState) ||
				!validReportStrings(chain.Path) {
				return invalidReport("lock chain")
			}
		}
		for _, cycle := range signal.RowLocks.Cycles {
			if !validReportStrings(cycle.TransactionIDs) {
				return invalidReport("lock cycle")
			}
		}
		for _, unresolved := range signal.RowLocks.Unresolved {
			if !validReportToken(unresolved.WaitingTransactionID) ||
				!validUnresolvedReason(unresolved.Reason) ||
				!validReportStrings(unresolved.Path) {
				return invalidReport("unresolved lock")
			}
		}
		for _, object := range signal.Metadata.Objects {
			if !validMetadataObjectType(object.ObjectType) ||
				(object.Schema != "" && !validReportToken(object.Schema)) ||
				(object.Name != "" && !validReportToken(object.Name)) ||
				(object.OpaqueID != "" && !validReportToken(object.OpaqueID)) ||
				!validMetadataLockCounts(object.Pending) ||
				!validMetadataLockCounts(object.Granted) ||
				!object.CandidateOnly ||
				object.Limitation != model.MetadataCandidateLimitation {
				return invalidReport("metadata candidate")
			}
		}
	}
	return nil
}

func validSignalIOReport(value model.SignalIOReport) bool {
	if value.State == "" && value.Source == "" &&
		value.Quality.Status == "" {
		return true
	}
	if !validSignalIOState(value.State) ||
		(value.Source != "" && !validSignalSource(value.Source)) ||
		!validQualityStatus(value.Quality.Status) ||
		!validSignalFlags(value.Quality.Flags) ||
		!validSignalReasons(value.Quality.Missing) ||
		(value.Quality.GapNS != nil && *value.Quality.GapNS < 0) {
		return false
	}
	return true
}

func validSignalIOState(value model.IOObservationState) bool {
	switch value {
	case model.IOObservationBaseline,
		model.IOObservationNormal,
		model.IOObservationElevated,
		model.IOObservationRestricted,
		model.IOObservationServerRestarted,
		model.IOObservationCounterRegression,
		model.IOObservationSamplingGap,
		model.IOObservationUnavailable:
		return true
	default:
		return false
	}
}

func validMetadataLockCounts(values []model.SignalMetadataLockCount) bool {
	if values == nil {
		return false
	}
	for _, value := range values {
		if !validMetadataLockType(value.LockType) ||
			!validMetadataLockDuration(value.LockDuration) ||
			value.Count == 0 {
			return false
		}
	}
	return true
}

func validSignalEvidence(value model.SignalEvidenceSet) bool {
	return value.Facts != nil &&
		value.Inferences != nil &&
		value.Counterevidence != nil &&
		value.Missing != nil &&
		validSignalEvidenceCodes(value.Facts, signalFactCodes) &&
		validSignalEvidenceCodes(value.Inferences, signalInferenceCodes) &&
		validSignalEvidenceCodes(value.Counterevidence, signalCounterCodes) &&
		validSignalReasons(value.Missing)
}

var signalFactCodes = map[string]struct{}{
	model.EvidenceFactGlobalStatusObserved:     {},
	model.EvidenceFactRowLockCurrentWaits:      {},
	model.EvidenceFactThreadsConnected:         {},
	model.EvidenceFactThreadsRunning:           {},
	model.EvidenceFactMaxConnections:           {},
	model.EvidenceFactConnectionRefusalCounter: {},
	model.EvidenceFactInnodbDataActivity:       {},
	model.EvidenceFactInnodbWaitPressure:       {},
	model.EvidenceFactInnodbPendingIO:          {},
	model.EvidenceFactTransactionsObserved:     {},
	model.EvidenceFactRowLockEdgesObserved:     {},
	model.EvidenceFactMetadataLocksObserved:    {},
}

var signalInferenceCodes = map[string]struct{}{
	model.EvidenceInferenceRowLockBlockersRanked:      {},
	model.EvidenceInferenceRowLockCycleDetected:       {},
	model.EvidenceInferenceRowLockWaitUnresolved:      {},
	model.EvidenceInferenceMetadataLockCandidates:     {},
	model.EvidenceInferenceConnectionRefusalIncreased: {},
	model.EvidenceInferenceInnodbIOPressure:           {},
}

var signalCounterCodes = map[string]struct{}{
	model.EvidenceCounterNoRowLockWait:         {},
	model.EvidenceCounterNoMetadataLockPending: {},
	model.EvidenceCounterNoConnectionRefusal:   {},
	model.EvidenceCounterNoInnodbIOPressure:    {},
}

func validSignalEvidenceCodes(
	values []string,
	allowed map[string]struct{},
) bool {
	for _, value := range values {
		if _, ok := allowed[value]; !ok {
			return false
		}
	}
	return true
}

func validMetadataObjectType(value string) bool {
	_, ok := allowedMetadataObjectTypes[value]
	return ok
}

func validMetadataLockType(value string) bool {
	_, ok := allowedMetadataLockTypes[value]
	return ok
}

func validMetadataLockDuration(value string) bool {
	_, ok := allowedMetadataLockDurations[value]
	return ok
}

func validUnresolvedReason(value string) bool {
	switch value {
	case model.UnresolvedReasonCycle,
		model.UnresolvedReasonMissingTransaction,
		model.UnresolvedReasonTransactionSnapshotUnavailable,
		model.UnresolvedReasonLockWaitEdgesUnavailable,
		model.UnresolvedReasonWaitEdgeNotVisible,
		model.UnresolvedReasonConnectionMappingIncomplete:
		return true
	default:
		return false
	}
}

func validSignalConnectionState(value model.ConnectionRefusalState) bool {
	switch value {
	case model.RefusalStateBaseline,
		model.RefusalStateNone,
		model.RefusalStateIncreased,
		model.RefusalStateServerRestarted,
		model.RefusalStateCounterRegression,
		model.RefusalStateSamplingGap,
		model.RefusalStateUnavailable:
		return true
	default:
		return false
	}
}

func validateReportEvents(value model.ReportEvents) error {
	if value.Observations == nil ||
		value.Events == nil ||
		value.Branches == nil ||
		value.Recoveries == nil ||
		value.ShortPeaks == nil ||
		value.Timeline == nil ||
		value.DiagnosisEvents == nil {
		return invalidReport("events")
	}
	for _, item := range value.Observations {
		if !validReportToken(item.ID) ||
			item.StartedAt.IsZero() ||
			!validOptionalReportTime(item.ConfirmedAt) ||
			!validOptionalReportTime(item.EndedAt) ||
			!validBaselineObservationState(item.State) ||
			!validOptionalReportToken(item.EventID) ||
			!validReportToken(item.SceneID) ||
			!validReportStrings(item.BranchIDs) {
			return invalidReport("observation")
		}
	}
	for _, item := range value.Events {
		if !validReportToken(item.ID) ||
			item.StartedAt.IsZero() ||
			item.ConfirmedAt.IsZero() ||
			!validOptionalReportTime(item.RecoveredAt) ||
			!validBaselineEventState(item.State) ||
			!validReportStrings(item.ObservationIDs) ||
			!validReportStrings(item.BranchIDs) ||
			!validReportToken(item.SceneID) {
			return invalidReport("event")
		}
	}
	for _, branch := range value.Branches {
		if err := validateBaselineBranch(branch); err != nil {
			return err
		}
	}
	for _, recovery := range value.Recoveries {
		if recovery.At.IsZero() ||
			!validRecoveryScope(recovery.Scope) ||
			!validReportToken(recovery.ObservationID) ||
			(recovery.EventID != "" && !validReportToken(recovery.EventID)) ||
			(recovery.BranchID != "" && !validReportToken(recovery.BranchID)) ||
			recovery.ContinuousValidHealthNS < 0 ||
			recovery.RequiredNS < 0 {
			return invalidReport("recovery")
		}
	}
	for _, peak := range value.ShortPeaks {
		if !validReportToken(peak.ObservationID) ||
			!validReportToken(peak.BranchID) ||
			!validReportToken(peak.SceneID) ||
			peak.StartedAt.IsZero() ||
			peak.EndedAt.IsZero() {
			return invalidReport("short peak")
		}
	}
	for _, entry := range value.Timeline {
		if entry.At.IsZero() ||
			!validBaselineTimelineKind(entry.Kind) ||
			(entry.ObservationID != "" && !validReportToken(entry.ObservationID)) ||
			(entry.EventID != "" && !validReportToken(entry.EventID)) ||
			(entry.BranchID != "" && !validReportToken(entry.BranchID)) ||
			(entry.SceneID != "" && !validReportToken(entry.SceneID)) ||
			(entry.State != "" && !validReportToken(entry.State)) ||
			(entry.Source != "" && !validReportToken(entry.Source)) ||
			(entry.Reason != "" && !validReportToken(entry.Reason)) {
			return invalidReport("timeline")
		}
	}
	for _, event := range value.DiagnosisEvents {
		if !validReportToken(event.EventID) ||
			!validBaselineEventState(event.State) ||
			event.StartedAt.IsZero() ||
			event.ConfirmedAt.IsZero() ||
			!validOptionalReportTime(event.RecoveredAt) ||
			!validReportStrings(event.BranchIDs) ||
			!validReportStrings(event.SignalSnapshotIDs) ||
			!validReportStrings(event.AssessmentIDs) ||
			!validateDiagnosisEvidence(event.Evidence) {
			return invalidReport("diagnosis event")
		}
	}
	return nil
}

func validateBaselineBranch(value model.BaselineBranch) error {
	if !validReportToken(value.ID) ||
		!validBaselineBranchKind(value.Kind) ||
		!validReportToken(value.Key) ||
		(value.ObservationID != "" && !validReportToken(value.ObservationID)) ||
		!validOptionalReportToken(value.EventID) ||
		value.StartedAt.IsZero() ||
		!validOptionalReportTime(value.ConfirmedAt) ||
		!validOptionalReportTime(value.EndedAt) ||
		!validOptionalReportTime(value.RecoveredAt) ||
		!validBaselineBranchStatus(value.Status) ||
		value.Evidence == nil ||
		!validReportStrings(value.Missing) ||
		!validRecoveryProgressState(value.Recovery.State) ||
		(value.Recovery.InterruptReason != "" &&
			!validReportToken(value.Recovery.InterruptReason)) ||
		value.Recovery.HealthyDurationNS < 0 ||
		value.Recovery.RequiredNS < 0 {
		return invalidReport("event branch")
	}
	for _, item := range value.Evidence {
		if item.At.IsZero() ||
			!validBaselineEvidenceRole(item.Role) ||
			!validReportToken(item.Code) ||
			(item.Metric != "" && !validReportToken(item.Metric)) ||
			!validateBaselineTemplate(item.Template) ||
			(item.Missing != nil && !validReportStrings(item.Missing)) {
			return invalidReport("event branch evidence")
		}
	}
	return nil
}

func validateDiagnosisEvidence(value model.DiagnosisEvidenceSet) bool {
	if value.Facts == nil ||
		value.Inferences == nil ||
		value.Counterevidence == nil ||
		value.Missing == nil ||
		!validReportStrings(value.Missing) {
		return false
	}
	for _, items := range [][]model.DiagnosisEvidenceItem{
		value.Facts,
		value.Inferences,
		value.Counterevidence,
	} {
		for _, item := range items {
			if !validReportToken(item.Code) ||
				(item.Metric != "" && !validReportToken(item.Metric)) ||
				(item.WindowID != "" && !validReportToken(item.WindowID)) ||
				(item.EventID != "" && !validReportToken(item.EventID)) ||
				(item.BranchID != "" && !validReportToken(item.BranchID)) ||
				(item.ExecutionID != "" && !validReportToken(item.ExecutionID)) ||
				(item.Template != nil && !validateRankingTemplate(*item.Template)) {
				return false
			}
		}
	}
	return true
}

func validateReportUnknowns(value model.ReportUnknowns) error {
	if value.NotProvidedStreams == nil ||
		value.RankingCandidates == nil ||
		value.DiagnosisAssessments == nil ||
		!validReportStrings(value.NotProvidedStreams) {
		return invalidReport("unknowns")
	}
	for _, stream := range value.NotProvidedStreams {
		if !validReportStreamName(stream) {
			return invalidReport("unknown stream")
		}
	}
	for _, item := range value.RankingCandidates {
		if !validReportToken(item.Group) ||
			(item.Metric != "" && !validReportToken(item.Metric)) ||
			!validateRankingCandidate(item.Candidate) {
			return invalidReport("unknown ranking candidate")
		}
	}
	for _, assessment := range value.DiagnosisAssessments {
		if !validateDiagnosisAssessment(assessment) {
			return invalidReport("unknown diagnosis assessment")
		}
	}
	return nil
}

func validateDiagnosisAssessment(value model.DiagnosisAssessment) bool {
	return validReportToken(value.ID) &&
		validateRankingTemplate(value.Template) &&
		validDiagnosisRole(value.Role) &&
		validDiagnosisConfidence(value.Confidence) &&
		(value.Metric == "" || validReportToken(value.Metric)) &&
		value.Rank >= 0 &&
		value.TieSize >= 0 &&
		(value.TieGroup == "" || validReportToken(value.TieGroup)) &&
		validReportStrings(value.ReasonCodes) &&
		validateDiagnosisEvidence(value.Evidence) &&
		(value.Source == nil || validateSourceTemplateReport(*value.Source))
}

func validReportStreamQualityParts(
	stream string,
	flags []string,
	missing []string,
) bool {
	if flags == nil || missing == nil {
		return false
	}
	switch stream {
	case model.ReportStreamCPU:
		return validFlags(flags) && validReasons(missing)
	case model.ReportStreamAttribution:
		return validAttributionFlags(flags) &&
			validAttributionReasons(missing)
	case model.ReportStreamDigest:
		return validDigestFlags(flags) && validDigestReasons(missing)
	case model.ReportStreamSource:
		return validSourceQualityParts(flags, missing)
	case model.ReportStreamSignal:
		return validSignalFlags(flags) && validSignalReasons(missing)
	default:
		return false
	}
}

func validSourceQualityParts(flags []string, missing []string) bool {
	for _, flag := range flags {
		if _, ok := allowedSourceFlags[flag]; !ok {
			return false
		}
	}
	for _, reason := range missing {
		if _, ok := allowedSourceMissing[reason]; !ok {
			return false
		}
	}
	return true
}

func validCapacityConfidence(value model.CapacityConfidence) bool {
	switch value {
	case model.CapacityHigh,
		model.CapacityMedium,
		model.CapacityLow,
		model.CapacityUnknown:
		return true
	default:
		return false
	}
}

func validMappingStatus(value model.MappingStatus) bool {
	switch value {
	case model.MappingStatusConfirmed,
		model.MappingStatusNoTID,
		model.MappingStatusIncomplete,
		model.MappingStatusDrift:
		return true
	default:
		return false
	}
}

func validExecutionStatus(value model.ExecutionStatus) bool {
	switch value {
	case model.ExecutionStatusActive,
		model.ExecutionStatusCompleted,
		model.ExecutionStatusEndedOrChanged,
		model.ExecutionStatusInterrupted,
		model.ExecutionStatusUnconfirmed:
		return true
	default:
		return false
	}
}

func validWaitFields(state string, template string) bool {
	switch state {
	case model.WaitStateWaiting:
		return strings.HasPrefix(template, "wait-event:") &&
			privacy.ValidTemplate(template)
	case model.WaitStateNotWaiting,
		model.WaitStateUnknown:
		return template == ""
	default:
		return false
	}
}

func validRankingEvidenceLevel(value string) bool {
	switch value {
	case model.RankingEvidenceHigh,
		model.RankingEvidenceMedium,
		model.RankingEvidenceLow,
		model.RankingEvidenceUnknown:
		return true
	default:
		return false
	}
}

func validDigestChangeStatus(value model.DigestChangeStatus) bool {
	switch value {
	case model.DigestChangeUpdated,
		model.DigestChangeNewInWindow,
		model.DigestChangeFirstObserved,
		model.DigestChangeMissingInCurrent,
		model.DigestChangeCounterRegression:
		return true
	default:
		return false
	}
}

func validDiagnosisRole(value string) bool {
	switch value {
	case model.DiagnosisRolePressureSource,
		model.DiagnosisRoleAffectedParty,
		model.DiagnosisRoleAmplifier,
		model.DiagnosisRoleUnknown:
		return true
	default:
		return false
	}
}

func validDiagnosisConfidence(value string) bool {
	switch value {
	case model.DiagnosisConfidenceHigh,
		model.DiagnosisConfidenceMedium,
		model.DiagnosisConfidenceLow,
		model.DiagnosisConfidenceUnknown:
		return true
	default:
		return false
	}
}

func validBaselineObservationState(value string) bool {
	switch value {
	case model.BaselineObservationPending,
		model.BaselineObservationConfirmed,
		model.BaselineObservationRecovered,
		model.BaselineObservationShortPeak:
		return true
	default:
		return false
	}
}

func validBaselineEventState(value string) bool {
	return value == model.BaselineEventActive ||
		value == model.BaselineEventRecovered
}

func validBaselineBranchStatus(value string) bool {
	switch value {
	case model.BaselineBranchPending,
		model.BaselineBranchConfirmed,
		model.BaselineBranchRecovered,
		model.BaselineBranchShortPeak:
		return true
	default:
		return false
	}
}

func validRecoveryScope(value string) bool {
	return value == "branch" || value == "event" || value == "observation"
}

func validRecoveryProgressState(value string) bool {
	switch value {
	case "not_started", "accumulating", "interrupted", "complete":
		return true
	default:
		return false
	}
}

func validBaselineEvidenceRole(value string) bool {
	return value == "fact" ||
		value == "inference" ||
		value == "counterevidence"
}

func validBaselineTimelineKind(value string) bool {
	switch value {
	case model.BaselineTimelineObservationStarted,
		model.BaselineTimelineBranchStarted,
		model.BaselineTimelineSamplingTierChanged,
		model.BaselineTimelineBranchConfirmed,
		model.BaselineTimelineEventConfirmed,
		model.BaselineTimelineShortPeak,
		model.BaselineTimelineRecoveryStarted,
		model.BaselineTimelineRecoveryInterrupted,
		model.BaselineTimelineBranchRecovered,
		model.BaselineTimelineEventRecovered:
		return true
	default:
		return false
	}
}

func validDigestScope(value model.DigestScope) bool {
	switch value {
	case model.DigestScopeTarget,
		model.DigestScopeOther,
		model.DigestScopeUnknown:
		return true
	default:
		return false
	}
}

func validRawDigest(value string) bool {
	normalized, ok := privacy.NormalizeMySQLDigest(value)
	return ok && normalized == value
}

func validOptionalDatabase(value *string) bool {
	if value == nil {
		return true
	}
	label, ok := privacy.SafeDatabaseLabel(*value)
	return ok && label == *value
}

func validSourceKind(value model.SourceKind) bool {
	return value == model.SourceKindHTTP ||
		value == model.SourceKindTask ||
		value == model.SourceKindUnknown
}

func validSourceObservationState(value model.SourceObservationState) bool {
	switch value {
	case model.SourceObservationStateObserved,
		model.SourceObservationStateConfirmedZero,
		model.SourceObservationStateCoverageIncomplete,
		model.SourceObservationStateEvidenceUnavailable:
		return true
	default:
		return false
	}
}

func validBaselineBranchKind(value string) bool {
	return value == model.BaselineBranchCPU ||
		value == model.BaselineBranchLock ||
		value == model.BaselineBranchConnection ||
		value == model.BaselineBranchIO ||
		value == model.BaselineBranchWorkload
}

func validReportStreamState(value model.ReportStreamState) bool {
	return value == model.ReportStreamStateRecorded ||
		value == model.ReportStreamStateNotProvided
}

func validReportStreamName(value string) bool {
	return value == model.ReportStreamCPU ||
		value == model.ReportStreamAttribution ||
		value == model.ReportStreamDigest ||
		value == model.ReportStreamSource ||
		value == model.ReportStreamSignal
}

func validOptionalReportTime(value *time.Time) bool {
	return value == nil || !value.IsZero()
}

func validOptionalReportToken(value *string) bool {
	return value == nil || (*value != "" && validReportToken(*value))
}

func validOptionalNonNegative(value *int64) bool {
	return value == nil || *value >= 0
}

func validReportStrings(values []string) bool {
	if values == nil {
		return false
	}
	for _, value := range values {
		if !validReportToken(value) {
			return false
		}
	}
	return true
}

func validReportToken(value string) bool {
	if value == "" || len(value) > 256 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '-' || r == '$' {
			continue
		}
		return false
	}
	return true
}

func invalidReport(category string) error {
	return fmt.Errorf("%w: %s", ErrInvalidReportRecord, category)
}
