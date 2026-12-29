package model

type DigestEntryDiff struct {
	Status DigestChangeStatus
	Delta  *DigestCounterDelta
}

func DiffDigestEntry(
	previous *DigestEntry,
	current *DigestEntry,
	previousServerTime *int64,
	currentServerTime *int64,
) DigestEntryDiff {
	switch {
	case previous == nil && current == nil:
		return DigestEntryDiff{}
	case current == nil:
		return DigestEntryDiff{Status: DigestChangeMissingInCurrent}
	case previous == nil:
		if IsDigestEntryNewInWindow(
			*current,
			previousServerTime,
			currentServerTime,
		) {
			delta := DigestDeltaFromCounters(current.Counters)
			return DigestEntryDiff{
				Status: DigestChangeNewInWindow,
				Delta:  &delta,
			}
		}
		return DigestEntryDiff{Status: DigestChangeFirstObserved}
	}
	delta, regressed := SubtractDigestCounters(
		previous.Counters,
		current.Counters,
	)
	if regressed {
		return DigestEntryDiff{Status: DigestChangeCounterRegression}
	}
	return DigestEntryDiff{
		Status: DigestChangeUpdated,
		Delta:  &delta,
	}
}

func IsDigestEntryNewInWindow(
	entry DigestEntry,
	previousServerTime *int64,
	currentServerTime *int64,
) bool {
	return entry.Counters.CountStar > 0 &&
		entry.FirstSeenUnixUS != nil &&
		previousServerTime != nil &&
		currentServerTime != nil &&
		*entry.FirstSeenUnixUS > *previousServerTime &&
		*entry.FirstSeenUnixUS <= *currentServerTime
}

func DigestDeltaFromCounters(counters DigestCounters) DigestCounterDelta {
	return DigestCounterDelta{
		CountStar:               counters.CountStar,
		SumTimerWaitPS:          cloneDigestUint64(counters.SumTimerWaitPS),
		SumRowsExamined:         counters.SumRowsExamined,
		SumRowsSent:             counters.SumRowsSent,
		SumRowsAffected:         counters.SumRowsAffected,
		SumSortRows:             counters.SumSortRows,
		SumCreatedTmpDiskTables: counters.SumCreatedTmpDiskTables,
		SumNoIndexUsed:          counters.SumNoIndexUsed,
		SumErrors:               counters.SumErrors,
	}
}

func SubtractDigestCounters(
	before,
	after DigestCounters,
) (DigestCounterDelta, bool) {
	if DigestCountersRegressed(before, after) {
		return DigestCounterDelta{}, true
	}
	delta := DigestCounterDelta{
		CountStar:               after.CountStar - before.CountStar,
		SumRowsExamined:         after.SumRowsExamined - before.SumRowsExamined,
		SumRowsSent:             after.SumRowsSent - before.SumRowsSent,
		SumRowsAffected:         after.SumRowsAffected - before.SumRowsAffected,
		SumSortRows:             after.SumSortRows - before.SumSortRows,
		SumCreatedTmpDiskTables: after.SumCreatedTmpDiskTables - before.SumCreatedTmpDiskTables,
		SumNoIndexUsed:          after.SumNoIndexUsed - before.SumNoIndexUsed,
		SumErrors:               after.SumErrors - before.SumErrors,
	}
	if before.SumTimerWaitPS != nil && after.SumTimerWaitPS != nil {
		timerDelta := *after.SumTimerWaitPS - *before.SumTimerWaitPS
		delta.SumTimerWaitPS = &timerDelta
	}
	return delta, false
}

func DigestCountersRegressed(before, after DigestCounters) bool {
	if after.CountStar < before.CountStar ||
		after.SumRowsExamined < before.SumRowsExamined ||
		after.SumRowsSent < before.SumRowsSent ||
		after.SumRowsAffected < before.SumRowsAffected ||
		after.SumSortRows < before.SumSortRows ||
		after.SumCreatedTmpDiskTables < before.SumCreatedTmpDiskTables ||
		after.SumNoIndexUsed < before.SumNoIndexUsed ||
		after.SumErrors < before.SumErrors {
		return true
	}
	return before.SumTimerWaitPS != nil &&
		after.SumTimerWaitPS != nil &&
		*after.SumTimerWaitPS < *before.SumTimerWaitPS
}

func cloneDigestUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	clone := *value
	return &clone
}
