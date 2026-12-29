package lifecycle

import (
	"time"

	"mysql-load-monitor/internal/model"
)

func projectLockHistory(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
	lockSnapshots []model.SignalLockSnapshot,
) *LockHistory {
	branch, ok := lockBranchForEvent(baseline, event)
	if !ok {
		return nil
	}
	if len(lockSnapshots) == 0 {
		return nil
	}
	start := branch.StartedAt.UTC()
	end := lockHistoryEnd(branch, event)
	history := &LockHistory{
		Missing: append([]string{}, branch.Missing...),
	}
	var firstAbnormal *model.SignalLockSnapshot
	for index := range lockSnapshots {
		snapshot := &lockSnapshots[index]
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
			(snapshot.CapturedAt.Equal(start) || lockSnapshotAbnormal(*snapshot)) {
			history.Trigger = snapshot
		}
		if history.Confirmation == nil &&
			branch.ConfirmedAt != nil &&
			snapshot.CapturedAt.Equal(branch.ConfirmedAt.UTC()) {
			history.Confirmation = snapshot
		}
		if lockSnapshotAbnormal(*snapshot) {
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
	history.Selected = cloneSignalLockSnapshot(history.Selected)
	history.Trigger = cloneSignalLockSnapshot(history.Trigger)
	history.Confirmation = cloneSignalLockSnapshot(history.Confirmation)
	history.Latest = cloneSignalLockSnapshot(history.Latest)
	history.Missing = uniqueSorted(history.Missing)
	return history
}

func lockSnapshotForObservation(
	lockSnapshots []model.SignalLockSnapshot,
	at time.Time,
) *model.SignalLockSnapshot {
	for _, snapshot := range lockSnapshots {
		if snapshot.CapturedAt.Equal(at.UTC()) && lockSnapshotRelevant(snapshot) {
			return cloneSignalLockSnapshot(&snapshot)
		}
	}
	return nil
}

func lockBranchForEvent(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
) (model.BaselineBranch, bool) {
	branches := make(map[string]model.BaselineBranch, len(baseline.Branches))
	for _, branch := range baseline.Branches {
		branches[branch.ID] = branch
	}
	for _, branchID := range event.BranchIDs {
		branch, ok := branches[branchID]
		if ok && branch.Kind == model.BaselineBranchLock {
			return branch, true
		}
	}
	return model.BaselineBranch{}, false
}

func lockHistoryEnd(
	branch model.BaselineBranch,
	event model.BaselineEvent,
) *time.Time {
	if branch.RecoveredAt != nil {
		return cloneTimePointer(branch.RecoveredAt)
	}
	if branch.EndedAt != nil {
		return cloneTimePointer(branch.EndedAt)
	}
	if event.RecoveredAt != nil {
		return cloneTimePointer(event.RecoveredAt)
	}
	return nil
}

func mergeLockHistories(left, right *LockHistory) *LockHistory {
	if left == nil && right == nil {
		return nil
	}
	if left == nil {
		return cloneLockHistory(right)
	}
	if right == nil {
		return cloneLockHistory(left)
	}
	result := &LockHistory{
		Trigger:      earlierLockSnapshot(left.Trigger, right.Trigger),
		Confirmation: earlierLockSnapshot(left.Confirmation, right.Confirmation),
		Latest:       laterLockSnapshot(left.Latest, right.Latest),
		Missing: uniqueSorted(append(
			append([]string{}, left.Missing...),
			right.Missing...,
		)),
	}
	result.Selected = left.Selected
	if result.Selected == nil ||
		(right.Selected != nil &&
			lockSnapshotAbnormal(*right.Selected) &&
			(!lockSnapshotAbnormal(*result.Selected) ||
				right.Selected.CapturedAt.After(result.Selected.CapturedAt))) {
		result.Selected = right.Selected
	}
	result.Selected = cloneSignalLockSnapshot(result.Selected)
	return result
}

func cloneLockHistory(value *LockHistory) *LockHistory {
	if value == nil {
		return nil
	}
	return &LockHistory{
		Selected:     cloneSignalLockSnapshot(value.Selected),
		Trigger:      cloneSignalLockSnapshot(value.Trigger),
		Confirmation: cloneSignalLockSnapshot(value.Confirmation),
		Latest:       cloneSignalLockSnapshot(value.Latest),
		Missing:      append([]string{}, value.Missing...),
	}
}

func earlierLockSnapshot(
	left *model.SignalLockSnapshot,
	right *model.SignalLockSnapshot,
) *model.SignalLockSnapshot {
	if left == nil {
		return cloneSignalLockSnapshot(right)
	}
	if right == nil || !right.CapturedAt.Before(left.CapturedAt) {
		return cloneSignalLockSnapshot(left)
	}
	return cloneSignalLockSnapshot(right)
}

func laterLockSnapshot(
	left *model.SignalLockSnapshot,
	right *model.SignalLockSnapshot,
) *model.SignalLockSnapshot {
	if left == nil {
		return cloneSignalLockSnapshot(right)
	}
	if right == nil || !right.CapturedAt.After(left.CapturedAt) {
		return cloneSignalLockSnapshot(left)
	}
	return cloneSignalLockSnapshot(right)
}

func replayLockSnapshots(
	baseline model.BaselineReplayReport,
	rawSamples []model.SignalSample,
) []model.SignalLockSnapshot {
	rawBySequence := make(map[uint64]model.SignalSample, len(rawSamples))
	for _, sample := range rawSamples {
		rawBySequence[sample.Sequence] = sample
	}
	result := make(
		[]model.SignalLockSnapshot,
		0,
		len(baseline.SignalSnapshots),
	)
	for _, item := range baseline.SignalSnapshots {
		raw := rawBySequence[item.Signal.Sequence]
		result = append(
			result,
			signalLockSnapshotFrom(item.Signal, raw),
		)
	}
	return result
}

func signalLockSnapshotFrom(
	snapshot model.SignalSnapshotReport,
	raw model.SignalSample,
) model.SignalLockSnapshot {
	transactions := []model.SignalTransaction{}
	if signalSourceObserved(raw.Sources.Transactions) {
		for _, transaction := range raw.Transactions {
			copyValue := transaction
			copyValue.WaitDurationNS = cloneInt64(transaction.WaitDurationNS)
			transactions = append(transactions, copyValue)
		}
	}
	return model.SignalLockSnapshot{
		Sequence:         snapshot.Sequence,
		CapturedAt:       snapshot.CapturedAt.UTC(),
		MonotonicNS:      snapshot.MonotonicNS,
		ServerGeneration: snapshot.ServerGeneration,
		Quality:          cloneSignalQualityValue(snapshot.Quality),
		Sources:          snapshot.Sources,
		Transactions:     transactions,
		RowLocks:         cloneSignalRowLockReport(snapshot.RowLocks),
		Metadata:         cloneSignalMetadataReport(snapshot.Metadata),
		Evidence:         cloneSignalEvidenceSet(snapshot.Evidence),
	}
}

func lockSnapshotRelevant(snapshot model.SignalLockSnapshot) bool {
	return lockSnapshotAbnormal(snapshot) ||
		metadataPendingCount(snapshot.Metadata) > 0
}

func lockSnapshotAbnormal(snapshot model.SignalLockSnapshot) bool {
	rows := snapshot.RowLocks
	return (rows.CurrentWaits != nil && *rows.CurrentWaits > 0) ||
		len(rows.Edges) > 0 ||
		len(rows.Blockers) > 0 ||
		len(rows.Chains) > 0 ||
		len(rows.Cycles) > 0 ||
		len(rows.Unresolved) > 0 ||
		metadataPendingCount(snapshot.Metadata) > 0
}

func metadataPendingCount(metadata model.SignalMetadataReport) uint64 {
	var total uint64
	for _, object := range metadata.Objects {
		for _, count := range object.Pending {
			total += count.Count
		}
	}
	return total
}

func cloneSignalLockSnapshot(
	value *model.SignalLockSnapshot,
) *model.SignalLockSnapshot {
	if value == nil {
		return nil
	}
	output := *value
	output.Quality = cloneSignalQualityValue(value.Quality)
	output.Transactions = make([]model.SignalTransaction, 0, len(value.Transactions))
	for _, transaction := range value.Transactions {
		copyValue := transaction
		copyValue.WaitDurationNS = cloneInt64(transaction.WaitDurationNS)
		output.Transactions = append(output.Transactions, copyValue)
	}
	output.RowLocks = cloneSignalRowLockReport(value.RowLocks)
	output.Metadata = cloneSignalMetadataReport(value.Metadata)
	output.Evidence = cloneSignalEvidenceSet(value.Evidence)
	return &output
}

func cloneSignalQualityValue(value model.SignalQuality) model.SignalQuality {
	return model.SignalQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
		GapNS:   cloneInt64(value.GapNS),
	}
}

func cloneSignalRowLockReport(value model.SignalRowLockReport) model.SignalRowLockReport {
	output := model.SignalRowLockReport{
		CurrentWaits: cloneUint64(value.CurrentWaits),
		Edges:        append([]model.SignalLockWait{}, value.Edges...),
		Blockers:     make([]model.SignalBlockerRanking, 0, len(value.Blockers)),
		Chains:       make([]model.SignalWaitChain, 0, len(value.Chains)),
		Cycles:       make([]model.SignalLockCycle, 0, len(value.Cycles)),
		Unresolved:   make([]model.SignalUnresolvedWait, 0, len(value.Unresolved)),
	}
	for _, blocker := range value.Blockers {
		copyValue := blocker
		copyValue.BlockedTransactionIDs = append(
			[]string{},
			blocker.BlockedTransactionIDs...,
		)
		copyValue.MaxWaitDurationNS = cloneInt64(blocker.MaxWaitDurationNS)
		output.Blockers = append(output.Blockers, copyValue)
	}
	for _, chain := range value.Chains {
		copyValue := chain
		copyValue.Path = append([]string{}, chain.Path...)
		output.Chains = append(output.Chains, copyValue)
	}
	for _, cycle := range value.Cycles {
		copyValue := cycle
		copyValue.TransactionIDs = append([]string{}, cycle.TransactionIDs...)
		output.Cycles = append(output.Cycles, copyValue)
	}
	for _, unresolved := range value.Unresolved {
		copyValue := unresolved
		copyValue.Path = append([]string{}, unresolved.Path...)
		output.Unresolved = append(output.Unresolved, copyValue)
	}
	return output
}

func cloneSignalMetadataReport(value model.SignalMetadataReport) model.SignalMetadataReport {
	output := model.SignalMetadataReport{
		Objects: make([]model.SignalMetadataCandidate, 0, len(value.Objects)),
	}
	for _, object := range value.Objects {
		copyValue := object
		copyValue.Pending = append(
			[]model.SignalMetadataLockCount{},
			object.Pending...,
		)
		copyValue.Granted = append(
			[]model.SignalMetadataLockCount{},
			object.Granted...,
		)
		output.Objects = append(output.Objects, copyValue)
	}
	return output
}

func cloneSignalEvidenceSet(value model.SignalEvidenceSet) model.SignalEvidenceSet {
	return model.SignalEvidenceSet{
		Facts:           append([]string{}, value.Facts...),
		Inferences:      append([]string{}, value.Inferences...),
		Counterevidence: append([]string{}, value.Counterevidence...),
		Missing:         append([]string{}, value.Missing...),
	}
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func appendUniqueStrings(values []string, additions ...string) []string {
	for _, addition := range additions {
		if addition == "" {
			continue
		}
		found := false
		for _, existing := range values {
			if existing == addition {
				found = true
				break
			}
		}
		if !found {
			values = append(values, addition)
		}
	}
	return values
}
