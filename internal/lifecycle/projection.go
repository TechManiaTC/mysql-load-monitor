package lifecycle

import (
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/report"
)

func projectEventHistory(
	input Input,
	baselineRecord model.BaselineReplayRecord,
	sourceRecord *model.SourceReplayRecord,
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	latestTime time.Time,
	observationIDs map[string]string,
	lockSnapshots []model.SignalLockSnapshot,
	connectionSnapshots []model.SignalConnectionSnapshot,
	ioSnapshots []model.SignalIOSnapshot,
) (EventHistory, []Branch, error) {
	end := latestTime
	if event.RecoveredAt != nil {
		end = event.RecoveredAt.UTC()
	}
	slicedBaseline := sliceBaselineRecord(baselineRecord, end)
	slicedSource := sliceSourceRecord(sourceRecord, end)
	mode := model.ReportModeLive
	if event.RecoveredAt != nil {
		mode = model.ReportModeHistorical
	}
	built, err := report.Build(model.DiagnosisReplayRecord{
		SchemaVersion:     model.DiagnosisSchemaVersion,
		RuleVersion:       model.DiagnosisRuleVersion,
		InstanceID:        input.InstanceID,
		CaptureGeneration: baselineRecord.CaptureGeneration,
		Baseline:          slicedBaseline,
		Source:            slicedSource,
	}, mode)
	if err != nil {
		return EventHistory{}, nil, err
	}
	targetID := targetDiagnosisEventID(built, event)
	cpuFocus := diagnosis.BuildCPUFocus(built)
	history := EventHistory{
		CPU:         eventCPUHistoryFromReport(built, event),
		CPUFocus:    &cpuFocus,
		Lock:        projectLockHistory(baseline, event, lockSnapshots),
		Connection:  projectConnectionHistory(baseline, event, connectionSnapshots),
		IO:          projectIOHistory(baseline, event, ioSnapshots),
		Roles:       built.Roles,
		Evidence:    filterEventEvidence(built.Evidence, targetID),
		Unknowns:    built.Unknowns,
		Quality:     built.Quality,
		SQLWorkload: diagnosis.BuildSQLWorkload(built),
		Sources:     built.Sources,
	}
	return history, projectBranches(baseline, event, observationIDs), nil
}

func targetDiagnosisEventID(
	built model.DiagnosisReport,
	event model.BaselineEvent,
) string {
	for _, candidate := range built.Events.Events {
		if candidate.StartedAt.Equal(event.StartedAt) &&
			candidate.ConfirmedAt.Equal(event.ConfirmedAt) &&
			equalTimePointer(candidate.RecoveredAt, event.RecoveredAt) {
			return candidate.ID
		}
	}
	for _, candidate := range built.Events.DiagnosisEvents {
		if candidate.StartedAt.Equal(event.StartedAt) &&
			candidate.ConfirmedAt.Equal(event.ConfirmedAt) &&
			equalTimePointer(candidate.RecoveredAt, event.RecoveredAt) {
			return candidate.EventID
		}
	}
	return ""
}

func filterEventEvidence(
	evidence model.DiagnosisEvidenceSet,
	eventID string,
) model.DiagnosisEvidenceSet {
	result := emptyEvidence()
	result.Facts = filterEvidenceItems(evidence.Facts, eventID)
	result.Inferences = filterEvidenceItems(evidence.Inferences, eventID)
	result.Counterevidence = filterEvidenceItems(
		evidence.Counterevidence,
		eventID,
	)
	result.Missing = append([]string{}, evidence.Missing...)
	return result
}

func filterEvidenceItems(
	items []model.DiagnosisEvidenceItem,
	eventID string,
) []model.DiagnosisEvidenceItem {
	result := make([]model.DiagnosisEvidenceItem, 0, len(items))
	for _, item := range items {
		if item.EventID != "" && eventID != "" && item.EventID != eventID {
			continue
		}
		result = append(result, item)
	}
	return result
}

func eventCPUHistoryFromReport(
	built model.DiagnosisReport,
	event model.BaselineEvent,
) CPUHistory {
	history := CPUHistory{}
	for _, item := range built.Resources.CPUIntervals {
		if !item.Triggered ||
			item.CPU.EndAt.Before(event.StartedAt) ||
			item.CPU.EndAt.After(event.ConfirmedAt) {
			continue
		}
		reading := cpuReadingFromInterval(item.CPU)
		if history.Trigger == nil {
			copyValue := reading
			history.Trigger = &copyValue
		}
		if item.CPU.EndAt.Equal(event.ConfirmedAt) {
			copyValue := reading
			history.Confirmation = &copyValue
		}
	}
	return history
}

func projectBranches(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	observationIDs map[string]string,
) []Branch {
	branchesByID := make(map[string]model.BaselineBranch, len(baseline.Branches))
	for _, branch := range baseline.Branches {
		branchesByID[branch.ID] = branch
	}
	result := make([]Branch, 0, len(event.BranchIDs))
	for _, branchID := range event.BranchIDs {
		branch, ok := branchesByID[branchID]
		if !ok {
			continue
		}
		result = append(result, Branch{
			ID:            branch.ID,
			Kind:          branch.Kind,
			Key:           branch.Key,
			Status:        branch.Status,
			ObservationID: observationIDs[branch.ObservationID],
			StartedAt:     branch.StartedAt.UTC(),
			ConfirmedAt:   cloneTimePointer(branch.ConfirmedAt),
			EndedAt:       cloneTimePointer(branch.EndedAt),
			RecoveredAt:   cloneTimePointer(branch.RecoveredAt),
			Evidence:      append([]model.BaselineEvidenceItem{}, branch.Evidence...),
			Missing:       append([]string{}, branch.Missing...),
			Recovery: model.BaselineRecoveryProgress{
				State:             branch.Recovery.State,
				HealthySince:      cloneTimePointer(branch.Recovery.HealthySince),
				HealthyDurationNS: branch.Recovery.HealthyDurationNS,
				RequiredNS:        branch.Recovery.RequiredNS,
				InterruptedAt:     cloneTimePointer(branch.Recovery.InterruptedAt),
				InterruptReason:   branch.Recovery.InterruptReason,
			},
		})
	}
	return result
}

func equalTimePointer(left, right *time.Time) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.UTC().Equal(right.UTC())
}
