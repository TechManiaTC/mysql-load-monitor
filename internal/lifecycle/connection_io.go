package lifecycle

import (
	"time"

	"mysql-load-monitor/internal/model"
)

func replayConnectionSnapshots(
	baseline model.BaselineReplayReport,
) []model.SignalConnectionSnapshot {
	result := make(
		[]model.SignalConnectionSnapshot,
		0,
		len(baseline.SignalSnapshots),
	)
	for _, item := range baseline.SignalSnapshots {
		snapshot := item.Signal
		result = append(result, model.SignalConnectionSnapshot{
			Sequence:         snapshot.Sequence,
			CapturedAt:       snapshot.CapturedAt.UTC(),
			MonotonicNS:      snapshot.MonotonicNS,
			ServerGeneration: snapshot.ServerGeneration,
			Quality:          cloneSignalQualityValue(snapshot.Quality),
			Sources:          snapshot.Sources,
			Connection:       cloneSignalConnectionReport(snapshot.Connection),
			Evidence:         cloneSignalEvidenceSet(snapshot.Evidence),
		})
	}
	return result
}

func replayIOSnapshots(
	baseline model.BaselineReplayReport,
) []model.SignalIOSnapshot {
	result := make([]model.SignalIOSnapshot, 0, len(baseline.SignalSnapshots))
	for _, item := range baseline.SignalSnapshots {
		snapshot := item.Signal
		result = append(result, model.SignalIOSnapshot{
			Sequence:         snapshot.Sequence,
			CapturedAt:       snapshot.CapturedAt.UTC(),
			MonotonicNS:      snapshot.MonotonicNS,
			ServerGeneration: snapshot.ServerGeneration,
			Quality:          cloneSignalQualityValue(snapshot.Quality),
			Sources:          snapshot.Sources,
			IO:               cloneSignalIOReport(snapshot.IO),
			Evidence:         cloneSignalEvidenceSet(snapshot.Evidence),
		})
	}
	return result
}

func projectConnectionHistory(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	snapshots []model.SignalConnectionSnapshot,
) *ConnectionHistory {
	if len(snapshots) == 0 {
		return nil
	}
	branch, hasBranch := branchForEventKind(
		baseline,
		event,
		model.BaselineBranchConnection,
	)
	start := event.StartedAt.UTC()
	var end *time.Time
	if event.RecoveredAt != nil {
		end = cloneTimePointer(event.RecoveredAt)
	}
	history := &ConnectionHistory{Missing: []string{}}
	if hasBranch {
		start = branch.StartedAt.UTC()
		end = lockHistoryEnd(branch, event)
		history.Missing = append(history.Missing, branch.Missing...)
	}
	var firstAbnormal *model.SignalConnectionSnapshot
	for index := range snapshots {
		snapshot := &snapshots[index]
		if snapshot.CapturedAt.Before(start) {
			continue
		}
		if end != nil && snapshot.CapturedAt.After(*end) {
			continue
		}
		history.Missing = appendUniqueStrings(
			history.Missing,
			snapshot.Quality.Missing...,
		)
		history.Missing = appendUniqueStrings(
			history.Missing,
			snapshot.Evidence.Missing...,
		)
		if history.Latest == nil ||
			snapshot.CapturedAt.After(history.Latest.CapturedAt) {
			history.Latest = snapshot
		}
		if history.Trigger == nil &&
			(snapshot.CapturedAt.Equal(start) ||
				connectionSnapshotAbnormal(*snapshot)) {
			history.Trigger = snapshot
		}
		if history.Confirmation == nil &&
			hasBranch && branch.ConfirmedAt != nil &&
			snapshot.CapturedAt.Equal(branch.ConfirmedAt.UTC()) {
			history.Confirmation = snapshot
		}
		if connectionSnapshotAbnormal(*snapshot) {
			if firstAbnormal == nil {
				firstAbnormal = snapshot
			}
			history.Selected = snapshot
		}
	}
	if history.Trigger == nil {
		history.Trigger = firstAbnormal
	}
	if history.Trigger == nil {
		history.Trigger = history.Latest
	}
	if history.Confirmation == nil {
		history.Confirmation = history.Trigger
	}
	if history.Selected == nil {
		history.Selected = history.Latest
	}
	history.Selected = cloneSignalConnectionSnapshot(history.Selected)
	history.Trigger = cloneSignalConnectionSnapshot(history.Trigger)
	history.Confirmation = cloneSignalConnectionSnapshot(history.Confirmation)
	history.Latest = cloneSignalConnectionSnapshot(history.Latest)
	history.Missing = uniqueSorted(history.Missing)
	return history
}

func projectIOHistory(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	snapshots []model.SignalIOSnapshot,
) *IOHistory {
	if len(snapshots) == 0 {
		return nil
	}
	branch, hasBranch := branchForEventKind(
		baseline,
		event,
		model.BaselineBranchIO,
	)
	start := event.StartedAt.UTC()
	var end *time.Time
	if event.RecoveredAt != nil {
		end = cloneTimePointer(event.RecoveredAt)
	}
	history := &IOHistory{Missing: []string{}}
	if hasBranch {
		start = branch.StartedAt.UTC()
		end = lockHistoryEnd(branch, event)
		history.Missing = append(history.Missing, branch.Missing...)
	}
	var firstAbnormal *model.SignalIOSnapshot
	for index := range snapshots {
		snapshot := &snapshots[index]
		if snapshot.CapturedAt.Before(start) {
			continue
		}
		if end != nil && snapshot.CapturedAt.After(*end) {
			continue
		}
		history.Missing = appendUniqueStrings(
			history.Missing,
			snapshot.Quality.Missing...,
		)
		history.Missing = appendUniqueStrings(
			history.Missing,
			snapshot.IO.Quality.Missing...,
		)
		history.Missing = appendUniqueStrings(
			history.Missing,
			snapshot.Evidence.Missing...,
		)
		if history.Latest == nil ||
			snapshot.CapturedAt.After(history.Latest.CapturedAt) {
			history.Latest = snapshot
		}
		if history.Trigger == nil &&
			(snapshot.CapturedAt.Equal(start) || ioSnapshotAbnormal(*snapshot)) {
			history.Trigger = snapshot
		}
		if history.Confirmation == nil &&
			hasBranch && branch.ConfirmedAt != nil &&
			snapshot.CapturedAt.Equal(branch.ConfirmedAt.UTC()) {
			history.Confirmation = snapshot
		}
		if ioSnapshotAbnormal(*snapshot) {
			if firstAbnormal == nil {
				firstAbnormal = snapshot
			}
			history.Selected = snapshot
		}
	}
	if history.Trigger == nil {
		history.Trigger = firstAbnormal
	}
	if history.Trigger == nil {
		history.Trigger = history.Latest
	}
	if history.Confirmation == nil {
		history.Confirmation = history.Trigger
	}
	if history.Selected == nil {
		history.Selected = history.Latest
	}
	history.Selected = cloneSignalIOSnapshot(history.Selected)
	history.Trigger = cloneSignalIOSnapshot(history.Trigger)
	history.Confirmation = cloneSignalIOSnapshot(history.Confirmation)
	history.Latest = cloneSignalIOSnapshot(history.Latest)
	history.Missing = uniqueSorted(history.Missing)
	return history
}

func branchForEventKind(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	kind string,
) (model.BaselineBranch, bool) {
	branches := make(map[string]model.BaselineBranch, len(baseline.Branches))
	for _, branch := range baseline.Branches {
		branches[branch.ID] = branch
	}
	for _, branchID := range event.BranchIDs {
		if branch, ok := branches[branchID]; ok && branch.Kind == kind {
			return branch, true
		}
	}
	return model.BaselineBranch{}, false
}

func connectionSnapshotForObservation(
	snapshots []model.SignalConnectionSnapshot,
	at time.Time,
) *model.SignalConnectionSnapshot {
	for index := range snapshots {
		if snapshots[index].CapturedAt.Equal(at.UTC()) {
			return cloneSignalConnectionSnapshot(&snapshots[index])
		}
	}
	return nil
}

func ioSnapshotForObservation(
	snapshots []model.SignalIOSnapshot,
	at time.Time,
) *model.SignalIOSnapshot {
	for index := range snapshots {
		if snapshots[index].CapturedAt.Equal(at.UTC()) {
			return cloneSignalIOSnapshot(&snapshots[index])
		}
	}
	return nil
}

func connectionSnapshotAbnormal(snapshot model.SignalConnectionSnapshot) bool {
	connection := snapshot.Connection
	return (connection.ConnectionUtilization != nil &&
		*connection.ConnectionUtilization >= 0.90) ||
		(connection.ConnectionRefusalState == model.RefusalStateIncreased &&
			connection.ConnectionRefusalDelta != nil &&
			*connection.ConnectionRefusalDelta > 0)
}

func ioSnapshotAbnormal(snapshot model.SignalIOSnapshot) bool {
	return snapshot.IO.SynchronizedEvidence ||
		snapshot.IO.State == model.IOObservationElevated
}

func cloneSignalConnectionSnapshot(
	value *model.SignalConnectionSnapshot,
) *model.SignalConnectionSnapshot {
	if value == nil {
		return nil
	}
	output := *value
	output.Quality = cloneSignalQualityValue(value.Quality)
	output.Connection = cloneSignalConnectionReport(value.Connection)
	output.Evidence = cloneSignalEvidenceSet(value.Evidence)
	return &output
}

func cloneSignalIOSnapshot(value *model.SignalIOSnapshot) *model.SignalIOSnapshot {
	if value == nil {
		return nil
	}
	output := *value
	output.Quality = cloneSignalQualityValue(value.Quality)
	output.IO = cloneSignalIOReport(value.IO)
	output.Evidence = cloneSignalEvidenceSet(value.Evidence)
	return &output
}

func mergeConnectionHistories(
	left *ConnectionHistory,
	right *ConnectionHistory,
) *ConnectionHistory {
	if left == nil && right == nil {
		return nil
	}
	if left == nil {
		return cloneConnectionHistory(right)
	}
	if right == nil {
		return cloneConnectionHistory(left)
	}
	result := &ConnectionHistory{
		Trigger:      earlierConnectionSnapshot(left.Trigger, right.Trigger),
		Confirmation: earlierConnectionSnapshot(left.Confirmation, right.Confirmation),
		Latest:       laterConnectionSnapshot(left.Latest, right.Latest),
		Missing: uniqueSorted(append(
			append([]string{}, left.Missing...),
			right.Missing...,
		)),
	}
	result.Selected = left.Selected
	if result.Selected == nil ||
		(right.Selected != nil &&
			connectionSnapshotAbnormal(*right.Selected) &&
			(!connectionSnapshotAbnormal(*result.Selected) ||
				right.Selected.CapturedAt.After(result.Selected.CapturedAt))) {
		result.Selected = right.Selected
	}
	result.Selected = cloneSignalConnectionSnapshot(result.Selected)
	return result
}

func cloneConnectionHistory(value *ConnectionHistory) *ConnectionHistory {
	if value == nil {
		return nil
	}
	return &ConnectionHistory{
		Selected:     cloneSignalConnectionSnapshot(value.Selected),
		Trigger:      cloneSignalConnectionSnapshot(value.Trigger),
		Confirmation: cloneSignalConnectionSnapshot(value.Confirmation),
		Latest:       cloneSignalConnectionSnapshot(value.Latest),
		Missing:      append([]string{}, value.Missing...),
	}
}

func earlierConnectionSnapshot(
	left *model.SignalConnectionSnapshot,
	right *model.SignalConnectionSnapshot,
) *model.SignalConnectionSnapshot {
	if left == nil {
		return cloneSignalConnectionSnapshot(right)
	}
	if right == nil || !right.CapturedAt.Before(left.CapturedAt) {
		return cloneSignalConnectionSnapshot(left)
	}
	return cloneSignalConnectionSnapshot(right)
}

func laterConnectionSnapshot(
	left *model.SignalConnectionSnapshot,
	right *model.SignalConnectionSnapshot,
) *model.SignalConnectionSnapshot {
	if left == nil {
		return cloneSignalConnectionSnapshot(right)
	}
	if right == nil || !right.CapturedAt.After(left.CapturedAt) {
		return cloneSignalConnectionSnapshot(left)
	}
	return cloneSignalConnectionSnapshot(right)
}

func mergeIOHistories(left *IOHistory, right *IOHistory) *IOHistory {
	if left == nil && right == nil {
		return nil
	}
	if left == nil {
		return cloneIOHistory(right)
	}
	if right == nil {
		return cloneIOHistory(left)
	}
	result := &IOHistory{
		Trigger:      earlierIOSnapshot(left.Trigger, right.Trigger),
		Confirmation: earlierIOSnapshot(left.Confirmation, right.Confirmation),
		Latest:       laterIOSnapshot(left.Latest, right.Latest),
		Missing: uniqueSorted(append(
			append([]string{}, left.Missing...),
			right.Missing...,
		)),
	}
	result.Selected = left.Selected
	if result.Selected == nil ||
		(right.Selected != nil &&
			ioSnapshotAbnormal(*right.Selected) &&
			(!ioSnapshotAbnormal(*result.Selected) ||
				right.Selected.CapturedAt.After(result.Selected.CapturedAt))) {
		result.Selected = right.Selected
	}
	result.Selected = cloneSignalIOSnapshot(result.Selected)
	return result
}

func cloneIOHistory(value *IOHistory) *IOHistory {
	if value == nil {
		return nil
	}
	return &IOHistory{
		Selected:     cloneSignalIOSnapshot(value.Selected),
		Trigger:      cloneSignalIOSnapshot(value.Trigger),
		Confirmation: cloneSignalIOSnapshot(value.Confirmation),
		Latest:       cloneSignalIOSnapshot(value.Latest),
		Missing:      append([]string{}, value.Missing...),
	}
}

func earlierIOSnapshot(
	left *model.SignalIOSnapshot,
	right *model.SignalIOSnapshot,
) *model.SignalIOSnapshot {
	if left == nil {
		return cloneSignalIOSnapshot(right)
	}
	if right == nil || !right.CapturedAt.Before(left.CapturedAt) {
		return cloneSignalIOSnapshot(left)
	}
	return cloneSignalIOSnapshot(right)
}

func laterIOSnapshot(
	left *model.SignalIOSnapshot,
	right *model.SignalIOSnapshot,
) *model.SignalIOSnapshot {
	if left == nil {
		return cloneSignalIOSnapshot(right)
	}
	if right == nil || !right.CapturedAt.After(left.CapturedAt) {
		return cloneSignalIOSnapshot(left)
	}
	return cloneSignalIOSnapshot(right)
}

func cloneSignalConnectionReport(
	value model.SignalConnectionReport,
) model.SignalConnectionReport {
	return model.SignalConnectionReport{
		ThreadsConnected:       cloneUint64(value.ThreadsConnected),
		ThreadsRunning:         cloneUint64(value.ThreadsRunning),
		MaxConnections:         cloneUint64(value.MaxConnections),
		ConnectionUtilization:  cloneFloat(value.ConnectionUtilization),
		ConnectionRefusalTotal: cloneUint64(value.ConnectionRefusalTotal),
		ConnectionRefusalDelta: cloneUint64(value.ConnectionRefusalDelta),
		ConnectionRefusalState: value.ConnectionRefusalState,
	}
}

func cloneSignalIOReport(value model.SignalIOReport) model.SignalIOReport {
	return model.SignalIOReport{
		State:                       value.State,
		Source:                      value.Source,
		DataRead:                    cloneUint64(value.DataRead),
		DataReadDelta:               cloneUint64(value.DataReadDelta),
		DataReads:                   cloneUint64(value.DataReads),
		DataReadsDelta:              cloneUint64(value.DataReadsDelta),
		DataWritten:                 cloneUint64(value.DataWritten),
		DataWrittenDelta:            cloneUint64(value.DataWrittenDelta),
		DataWrites:                  cloneUint64(value.DataWrites),
		DataWritesDelta:             cloneUint64(value.DataWritesDelta),
		LogWaits:                    cloneUint64(value.LogWaits),
		LogWaitsDelta:               cloneUint64(value.LogWaitsDelta),
		LogWriteRequests:            cloneUint64(value.LogWriteRequests),
		LogWriteRequestsDelta:       cloneUint64(value.LogWriteRequestsDelta),
		LogWrites:                   cloneUint64(value.LogWrites),
		LogWritesDelta:              cloneUint64(value.LogWritesDelta),
		BufferPoolWaitFree:          cloneUint64(value.BufferPoolWaitFree),
		BufferPoolWaitFreeDelta:     cloneUint64(value.BufferPoolWaitFreeDelta),
		BufferPoolReadRequests:      cloneUint64(value.BufferPoolReadRequests),
		BufferPoolReadRequestsDelta: cloneUint64(value.BufferPoolReadRequestsDelta),
		BufferPoolReads:             cloneUint64(value.BufferPoolReads),
		BufferPoolReadsDelta:        cloneUint64(value.BufferPoolReadsDelta),
		DataPendingReads:            cloneUint64(value.DataPendingReads),
		DataPendingWrites:           cloneUint64(value.DataPendingWrites),
		OSLogPendingFsyncs:          cloneUint64(value.OSLogPendingFsyncs),
		OSLogPendingWrites:          cloneUint64(value.OSLogPendingWrites),
		PressureObserved:            value.PressureObserved,
		ActivityObserved:            value.ActivityObserved,
		SynchronizedEvidence:        value.SynchronizedEvidence,
		Quality:                     cloneSignalQualityValue(value.Quality),
	}
}
