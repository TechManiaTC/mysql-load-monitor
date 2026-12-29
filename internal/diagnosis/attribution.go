package diagnosis

import (
	"sort"

	"mysql-load-monitor/internal/model"
)

const (
	AttributionThreadCPUAvailable       = "available"
	AttributionThreadCPUIdentityChanged = "identity_changed"
	AttributionThreadCPUUnavailable     = "unavailable"
	AttributionThreadCPURegression      = "regression"
)

type AttributionExecKey struct {
	ThreadID          uint64
	EventID           uint64
	OSTID             int
	ThreadStartTicks  uint64
	ProcessStartTicks uint64
}

type AttributionThreadMapping struct {
	Activity          model.ActivityThread
	MappingStatus     model.MappingStatus
	ThreadStartTicks  *uint64
	ProcessStartTicks uint64
	ActiveStatement   *model.StatementActivity
	NestedAmbiguity   bool
}

type AttributionRoundAnalysis struct {
	Round         model.AttributionRound
	OrderingValid bool
	ProcessStatus model.MappingStatus
	Mappings      map[int]AttributionThreadMapping
	ByThread      map[uint64]AttributionThreadMapping
	Ended         map[AttributionExecKey]model.ActivityThread
}

type AttributionThreadContinuity struct {
	Previous               AttributionThreadMapping
	Current                AttributionThreadMapping
	Continuous             bool
	MappingDrift           bool
	ThreadIdentityChanged  bool
	ProcessIdentityChanged bool
}

type AttributionRoundContinuity struct {
	NoOSTID                 bool
	MappingDrift            bool
	ActivitySnapshotMissing bool
	Threads                 map[int]AttributionThreadContinuity
}

func AnalyzeAttributionRound(
	round model.AttributionRound,
) AttributionRoundAnalysis {
	analysis := AttributionRoundAnalysis{
		Round: round,
		Mappings: make(
			map[int]AttributionThreadMapping,
			len(round.Activity.Threads),
		),
		ByThread: make(
			map[uint64]AttributionThreadMapping,
			len(round.Activity.Threads),
		),
		Ended: make(map[AttributionExecKey]model.ActivityThread),
	}
	analysis.OrderingValid = round.Pre.MonotonicNS >= 0 &&
		round.Activity.MonotonicNS >= 0 &&
		round.Post.MonotonicNS >= 0 &&
		round.Pre.MonotonicNS <= round.Activity.MonotonicNS &&
		round.Activity.MonotonicNS <= round.Post.MonotonicNS
	analysis.ProcessStatus = attributionProcessMappingStatus(
		round.Pre,
		round.Post,
	)
	duplicateOSTIDs := make(map[int]int)
	for _, thread := range round.Activity.Threads {
		if thread.OSTID != nil {
			duplicateOSTIDs[*thread.OSTID]++
		}
	}

	preThreads := attributionThreadSnapshotMap(round.Pre.Threads)
	postThreads := attributionThreadSnapshotMap(round.Post.Threads)
	for _, thread := range sortedAttributionActivityThreads(round.Activity.Threads) {
		mapping := AttributionThreadMapping{
			Activity:      thread,
			MappingStatus: model.MappingStatusIncomplete,
		}
		activeCount := 0
		var activeCandidate *model.StatementActivity
		for index := range thread.Statements {
			statement := &thread.Statements[index]
			if statement.EndEventID == nil {
				activeCount++
				if activeCount == 1 {
					activeCandidate = statement
				}
			}
		}
		if activeCount == 1 {
			mapping.ActiveStatement = activeCandidate
			mapping.NestedAmbiguity = activeCandidate.Nested
		} else if activeCount > 1 {
			mapping.NestedAmbiguity = true
		}
		if thread.OSTID == nil {
			mapping.MappingStatus = model.MappingStatusNoTID
			analysis.ByThread[thread.ThreadID] = mapping
			continue
		}
		tid := *thread.OSTID
		preThread, hasPre := preThreads[tid]
		postThread, hasPost := postThreads[tid]
		switch {
		case !analysis.OrderingValid ||
			analysis.ProcessStatus == model.MappingStatusDrift ||
			duplicateOSTIDs[tid] > 1:
			mapping.MappingStatus = model.MappingStatusDrift
		case analysis.ProcessStatus != model.MappingStatusConfirmed:
			mapping.MappingStatus = model.MappingStatusIncomplete
		case !hasPre || !hasPost ||
			preThread.StartTimeTicks == nil ||
			postThread.StartTimeTicks == nil:
			mapping.MappingStatus = model.MappingStatusIncomplete
		case *preThread.StartTimeTicks != *postThread.StartTimeTicks:
			mapping.MappingStatus = model.MappingStatusDrift
		default:
			start := *preThread.StartTimeTicks
			mapping.MappingStatus = model.MappingStatusConfirmed
			mapping.ThreadStartTicks = &start
			mapping.ProcessStartTicks = *round.Pre.ProcessStartTimeTicks
		}
		analysis.Mappings[tid] = mapping
		analysis.ByThread[thread.ThreadID] = mapping
		if mapping.MappingStatus != model.MappingStatusConfirmed {
			continue
		}
		key := ConfirmedAttributionKey(thread.ThreadID, mapping)
		for _, statements := range [][]model.StatementActivity{
			thread.Statements,
			thread.History,
		} {
			for _, statement := range statements {
				if statement.EndEventID != nil {
					endedKey := key
					endedKey.EventID = statement.EventID
					analysis.Ended[endedKey] = thread
				}
			}
		}
	}
	return analysis
}

func AnalyzeAttributionContinuity(
	previous,
	current model.AttributionRound,
) AttributionRoundContinuity {
	return analyzeAttributionContinuity(
		AnalyzeAttributionRound(previous),
		AnalyzeAttributionRound(current),
	)
}

func analyzeAttributionContinuity(
	previous,
	current AttributionRoundAnalysis,
) AttributionRoundContinuity {
	result := AttributionRoundContinuity{
		NoOSTID: attributionHasMappingStatus(
			previous,
			model.MappingStatusNoTID,
		) || attributionHasMappingStatus(
			current,
			model.MappingStatusNoTID,
		),
		MappingDrift: attributionHasMappingStatus(
			previous,
			model.MappingStatusDrift,
		) || attributionHasMappingStatus(
			current,
			model.MappingStatusDrift,
		),
		ActivitySnapshotMissing: !AttributionActivityUsable(previous.Round.Activity) ||
			!AttributionActivityUsable(current.Round.Activity),
		Threads: make(map[int]AttributionThreadContinuity),
	}
	previousByThread := confirmedAttributionOSTIDs(previous)
	currentByThread := confirmedAttributionOSTIDs(current)
	for threadID, previousOSTID := range previousByThread {
		if currentOSTID, ok := currentByThread[threadID]; ok &&
			currentOSTID != previousOSTID {
			result.MappingDrift = true
		}
	}
	for ostID, previousMapping := range previous.Mappings {
		currentMapping, ok := current.Mappings[ostID]
		if !ok {
			continue
		}
		continuity := compareAttributionThreadMappings(
			previousMapping,
			currentMapping,
		)
		if continuity.MappingDrift {
			result.MappingDrift = true
		}
		result.Threads[ostID] = continuity
	}
	return result
}

func compareAttributionThreadMappings(
	previous,
	current AttributionThreadMapping,
) AttributionThreadContinuity {
	continuity := AttributionThreadContinuity{
		Previous: previous,
		Current:  current,
	}
	if previous.MappingStatus != model.MappingStatusConfirmed ||
		current.MappingStatus != model.MappingStatusConfirmed {
		return continuity
	}
	continuity.MappingDrift =
		previous.Activity.ThreadID != current.Activity.ThreadID ||
			previous.Activity.Collector != current.Activity.Collector ||
			previous.Activity.Type != current.Activity.Type
	continuity.ThreadIdentityChanged =
		!sameAttributionUint64Pointer(
			previous.ThreadStartTicks,
			current.ThreadStartTicks,
		)
	continuity.ProcessIdentityChanged =
		previous.ProcessStartTicks != current.ProcessStartTicks
	continuity.Continuous =
		!continuity.MappingDrift &&
			!continuity.ThreadIdentityChanged &&
			!continuity.ProcessIdentityChanged
	return continuity
}

func ConfirmedAttributionKey(
	threadID uint64,
	mapping AttributionThreadMapping,
) AttributionExecKey {
	osTID := 0
	if mapping.Activity.OSTID != nil {
		osTID = *mapping.Activity.OSTID
	}
	start := uint64(0)
	if mapping.ThreadStartTicks != nil {
		start = *mapping.ThreadStartTicks
	}
	eventID := uint64(0)
	if mapping.ActiveStatement != nil {
		eventID = mapping.ActiveStatement.EventID
	}
	return AttributionExecKey{
		ThreadID:          threadID,
		EventID:           eventID,
		OSTID:             osTID,
		ThreadStartTicks:  start,
		ProcessStartTicks: mapping.ProcessStartTicks,
	}
}

func CompareAttributionThreadCPU(
	before,
	after model.ThreadCPUSnapshot,
) (uint64, string) {
	if before.StartTimeTicks != nil &&
		after.StartTimeTicks != nil &&
		*before.StartTimeTicks != *after.StartTimeTicks {
		return 0, AttributionThreadCPUIdentityChanged
	}
	if before.StartTimeTicks == nil ||
		after.StartTimeTicks == nil ||
		before.CPUTimeNS == nil ||
		after.CPUTimeNS == nil {
		return 0, AttributionThreadCPUUnavailable
	}
	if *after.CPUTimeNS < *before.CPUTimeNS {
		return 0, AttributionThreadCPURegression
	}
	return *after.CPUTimeNS - *before.CPUTimeNS, AttributionThreadCPUAvailable
}

func AttributionActivityUsable(activity model.ActivitySnapshot) bool {
	return activity.Complete && activity.Access == model.AccessOK
}

func AttributionRoundUsable(round model.AttributionRound) bool {
	return attributionRoundUsable(round, AnalyzeAttributionRound(round))
}

func attributionRoundUsable(
	round model.AttributionRound,
	analysis AttributionRoundAnalysis,
) bool {
	if !analysis.OrderingValid ||
		analysis.ProcessStatus != model.MappingStatusConfirmed ||
		!AttributionActivityUsable(round.Activity) {
		return false
	}
	for _, quality := range []model.AttributionQuality{
		round.Pre.Quality,
		round.Activity.Quality,
		round.Post.Quality,
	} {
		if quality.Status == model.QualityInvalid ||
			quality.Status == model.QualityUnavailable {
			return false
		}
	}
	return true
}

func attributionProcessMappingStatus(
	pre,
	post model.ThreadSnapshot,
) model.MappingStatus {
	if pre.PID != post.PID {
		return model.MappingStatusDrift
	}
	if pre.ProcessStartTimeTicks == nil ||
		post.ProcessStartTimeTicks == nil {
		return model.MappingStatusIncomplete
	}
	if *pre.ProcessStartTimeTicks != *post.ProcessStartTimeTicks {
		return model.MappingStatusDrift
	}
	return model.MappingStatusConfirmed
}

func attributionThreadSnapshotMap(
	threads []model.ThreadCPUSnapshot,
) map[int]model.ThreadCPUSnapshot {
	result := make(map[int]model.ThreadCPUSnapshot, len(threads))
	for _, thread := range threads {
		result[thread.TID] = thread
	}
	return result
}

func attributionHasMappingStatus(
	analysis AttributionRoundAnalysis,
	status model.MappingStatus,
) bool {
	for _, mapping := range analysis.ByThread {
		if mapping.MappingStatus == status {
			return true
		}
	}
	return false
}

func confirmedAttributionOSTIDs(
	analysis AttributionRoundAnalysis,
) map[uint64]int {
	result := make(map[uint64]int, len(analysis.Mappings))
	for ostID, mapping := range analysis.Mappings {
		if mapping.MappingStatus == model.MappingStatusConfirmed {
			result[mapping.Activity.ThreadID] = ostID
		}
	}
	return result
}

func sameAttributionUint64Pointer(left, right *uint64) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func sortedAttributionActivityThreads(
	threads []model.ActivityThread,
) []model.ActivityThread {
	result := append([]model.ActivityThread{}, threads...)
	sort.Slice(result, func(i, j int) bool {
		return result[i].ThreadID < result[j].ThreadID
	})
	return result
}
