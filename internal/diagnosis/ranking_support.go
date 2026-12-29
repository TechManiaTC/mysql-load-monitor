package diagnosis

import (
	"sort"
	"strings"

	"mysql-load-monitor/internal/model"
)

type busyThreadSupportResult struct {
	Counts                         map[string]uint64
	IndependentSeconds             map[string]uint64
	GapDigests                     map[string]struct{}
	ColdCounts                     map[string]uint64
	ColdIndependentSeconds         map[string]uint64
	CommonQueryColdDigests         map[string]struct{}
	RecognizableStatementCells     uint64
	TotalBusyMixedCells            uint64
	ColdRecognizableStatementCells uint64
	TotalColdMixedCells            uint64
	Known                          bool
	Gap                            bool
}

type busyThreadIdentity struct {
	threadID          uint64
	osTID             int
	threadStartTicks  uint64
	processStartTicks uint64
}

type busyThreadCell struct {
	identity busyThreadIdentity
	second   uint64
}

type busyEventKey struct {
	threadID uint64
	eventID  uint64
}

type busyDigestScope struct {
	scope       model.DigestScope
	database    string
	hasDatabase bool
}

type rankingDigestScopeState struct {
	nonzero  bool
	unproven bool
	identity model.RankingTemplateIdentity
}

type rankingDigestScopeResolution struct {
	ambiguous  map[string]struct{}
	identities map[string]model.RankingTemplateIdentity
}

type busyThreadAccumulator struct {
	identity              busyThreadIdentity
	cpuNS                 uint64
	recognizableStatement bool
	statements            []model.StatementActivity
}

type busyColdThreadObservation struct {
	seconds       map[uint64]struct{}
	digestSeconds map[string]map[uint64]struct{}
}

const busyThreadSupportMinimumSeconds = uint64(3)

func evaluateBusyThreadSupport(
	rounds []model.AttributionRound,
	intervals []model.AttributionIntervalReport,
	samples []model.DigestSample,
	window *model.BaselineTemplateWindow,
	requestedIntervalNS int64,
) busyThreadSupportResult {
	startNS, endNS, ok := rankingWindowMonotonicBounds(samples, window)
	if !ok || len(rounds) == 0 {
		return busyThreadSupportResult{}
	}
	intervalsBySequence := make(
		map[uint64]model.AttributionIntervalReport,
		len(intervals),
	)
	for _, interval := range intervals {
		intervalsBySequence[interval.Sequence] = interval
	}
	threadsBySecond := make(
		map[uint64]map[busyThreadIdentity]*busyThreadAccumulator,
	)
	analyses := make([]AttributionRoundAnalysis, len(rounds))
	for index := range rounds {
		analyses[index] = AnalyzeAttributionRound(rounds[index])
	}
	includedIndices := make([]int, 0, len(rounds))
	for index := range rounds {
		at := rounds[index].Activity.MonotonicNS
		if at >= startNS && at <= endNS {
			includedIndices = append(includedIndices, index)
		}
	}
	if len(includedIndices) == 0 {
		return busyThreadSupportResult{}
	}
	threadContinuities := busyThreadOSTIDContinuities(
		analyses,
		includedIndices,
	)
	gapDigests := make(map[string]struct{})
	gapOSTIDs := make(map[int]struct{})
	participatedDigestsByOSTID := make(map[int]map[string]struct{})
	for ostID, continuous := range threadContinuities {
		if !continuous {
			gapOSTIDs[ostID] = struct{}{}
		}
	}
	previousActivityNS := int64(0)
	hasPrevious := false
	anchoredThreads := make(map[uint64]struct{})
	ignoredHistoryEvents := make(map[busyEventKey]struct{})
	for _, roundIndex := range includedIndices {
		round := rounds[roundIndex]
		at := round.Activity.MonotonicNS
		if hasPrevious &&
			requestedIntervalNS > 0 &&
			at-previousActivityNS > 2*requestedIntervalNS {
			return busyThreadSupportResult{Gap: true}
		}
		previousActivityNS = at
		hasPrevious = true
		analysis := analyses[roundIndex]
		if !attributionRoundUsable(round, analysis) {
			return busyThreadSupportResult{Gap: true}
		}
		preThreads := busyThreadSnapshotMap(round.Pre.Threads)
		postThreads := busyThreadSnapshotMap(round.Post.Threads)
		sustained, attributionGap := busySustainedExecutions(
			rounds,
			roundIndex,
			analyses,
			intervalsBySequence,
			gapOSTIDs,
			startNS,
			endNS,
		)
		if attributionGap {
			return busyThreadSupportResult{Gap: true}
		}
		for _, thread := range round.Activity.Threads {
			if _, anchored := anchoredThreads[thread.ThreadID]; anchored {
				continue
			}
			anchoredThreads[thread.ThreadID] = struct{}{}
			for _, statement := range thread.Statements {
				if statement.EndEventID == nil {
					continue
				}
				ignoredHistoryEvents[busyEventKey{
					threadID: thread.ThreadID,
					eventID:  statement.EventID,
				}] = struct{}{}
			}
		}
		second := uint64(at / 1_000_000_000)
		secondThreads := threadsBySecond[second]
		if secondThreads == nil {
			secondThreads = make(map[busyThreadIdentity]*busyThreadAccumulator)
			threadsBySecond[second] = secondThreads
		}
		for _, thread := range round.Activity.Threads {
			if !busyThreadEligibleForeground(thread) {
				continue
			}
			ostID := 0
			hasOSTID := thread.OSTID != nil
			if hasOSTID {
				ostID = *thread.OSTID
				digests := participatedDigestsByOSTID[ostID]
				if digests == nil {
					digests = make(map[string]struct{})
					participatedDigestsByOSTID[ostID] = digests
				}
				addBusyThreadDigests(
					digests,
					thread,
					ignoredHistoryEvents,
				)
			}
			mapping, hasMapping := analysis.ByThread[thread.ThreadID]
			if !hasMapping || mapping.MappingStatus != model.MappingStatusConfirmed {
				if !hasOSTID {
					addBusyThreadDigests(
						gapDigests,
						thread,
						ignoredHistoryEvents,
					)
				} else {
					gapOSTIDs[ostID] = struct{}{}
				}
				continue
			}
			if busyThreadContinuityGap(thread, threadContinuities) {
				gapOSTIDs[ostID] = struct{}{}
				continue
			}
			before, hasBefore := preThreads[ostID]
			after, hasAfter := postThreads[ostID]
			if !hasBefore || !hasAfter {
				gapOSTIDs[ostID] = struct{}{}
				continue
			}
			deltaNS, cpuStatus := CompareAttributionThreadCPU(before, after)
			if cpuStatus != AttributionThreadCPUAvailable {
				gapOSTIDs[ostID] = struct{}{}
				continue
			}
			if deltaNS == 0 ||
				busyThreadAttributedToSustained(thread, sustained) {
				continue
			}
			identity := busyThreadIdentity{
				threadID:          thread.ThreadID,
				osTID:             ostID,
				threadStartTicks:  *mapping.ThreadStartTicks,
				processStartTicks: mapping.ProcessStartTicks,
			}
			accumulator := secondThreads[identity]
			if accumulator == nil {
				accumulator = &busyThreadAccumulator{identity: identity}
				secondThreads[identity] = accumulator
			}
			accumulator.cpuNS += deltaNS
			for _, statement := range thread.Statements {
				if _, ignored := ignoredHistoryEvents[busyEventKey{
					threadID: thread.ThreadID,
					eventID:  statement.EventID,
				}]; ignored {
					continue
				}
				if !statement.Nested &&
					strings.HasPrefix(statement.TemplateID, "mysql-digest:") {
					accumulator.recognizableStatement = true
				}
				accumulator.statements = append(
					accumulator.statements,
					statement,
				)
			}
		}
	}
	for ostID := range gapOSTIDs {
		for digest := range participatedDigestsByOSTID[ostID] {
			gapDigests[digest] = struct{}{}
		}
	}

	cellsByDigest := make(map[string]map[busyThreadCell]struct{})
	secondsByDigest := make(map[string]map[uint64]struct{})
	coldCellsByDigest := make(map[string]map[busyThreadCell]struct{})
	coldSecondsByDigest := make(map[string]map[uint64]struct{})
	coldThreads := make(map[busyThreadIdentity]*busyColdThreadObservation)
	seenEvents := make(map[busyEventKey]struct{})
	recognizableStatementCells := uint64(0)
	totalBusyMixedCells := uint64(0)
	coldRecognizableStatementCells := uint64(0)
	totalColdMixedCells := uint64(0)
	seconds := make([]uint64, 0, len(threadsBySecond))
	for second := range threadsBySecond {
		seconds = append(seconds, second)
	}
	sort.Slice(seconds, func(i, j int) bool {
		return seconds[i] < seconds[j]
	})
	for _, second := range seconds {
		accumulators := threadsBySecond[second]
		threads := make([]*busyThreadAccumulator, 0, len(accumulators))
		totalNS := uint64(0)
		for _, thread := range accumulators {
			threads = append(threads, thread)
			totalNS += thread.cpuNS
		}
		if totalNS == 0 {
			continue
		}
		sort.Slice(threads, func(i, j int) bool {
			if threads[i].cpuNS != threads[j].cpuNS {
				return threads[i].cpuNS > threads[j].cpuNS
			}
			return busyThreadIdentityLess(
				threads[i].identity,
				threads[j].identity,
			)
		})
		threshold := busyEightyPercentThreshold(totalNS)
		cumulative := uint64(0)
		busySetComplete := false
		for _, thread := range threads {
			inBusySet := !busySetComplete
			cumulative += thread.cpuNS
			if inBusySet && cumulative >= threshold {
				busySetComplete = true
			}
			if inBusySet {
				totalBusyMixedCells++
			} else {
				totalColdMixedCells++
				observation := coldThreads[thread.identity]
				if observation == nil {
					observation = &busyColdThreadObservation{
						seconds:       make(map[uint64]struct{}),
						digestSeconds: make(map[string]map[uint64]struct{}),
					}
					coldThreads[thread.identity] = observation
				}
				observation.seconds[second] = struct{}{}
			}
			for _, statement := range thread.statements {
				if statement.Nested ||
					!strings.HasPrefix(statement.TemplateID, "mysql-digest:") {
					continue
				}
				eventKey := busyEventKey{
					threadID: thread.identity.threadID,
					eventID:  statement.EventID,
				}
				if _, seen := seenEvents[eventKey]; seen {
					continue
				}
				seenEvents[eventKey] = struct{}{}
				digest := strings.TrimPrefix(
					statement.TemplateID,
					"mysql-digest:",
				)
				if inBusySet {
					cells := cellsByDigest[digest]
					if cells == nil {
						cells = make(map[busyThreadCell]struct{})
						cellsByDigest[digest] = cells
					}
					cells[busyThreadCell{
						identity: thread.identity,
						second:   second,
					}] = struct{}{}
					independent := secondsByDigest[digest]
					if independent == nil {
						independent = make(map[uint64]struct{})
						secondsByDigest[digest] = independent
					}
					independent[second] = struct{}{}
					continue
				}
				cells := coldCellsByDigest[digest]
				if cells == nil {
					cells = make(map[busyThreadCell]struct{})
					coldCellsByDigest[digest] = cells
				}
				cells[busyThreadCell{
					identity: thread.identity,
					second:   second,
				}] = struct{}{}
				independent := coldSecondsByDigest[digest]
				if independent == nil {
					independent = make(map[uint64]struct{})
					coldSecondsByDigest[digest] = independent
				}
				independent[second] = struct{}{}
				observation := coldThreads[thread.identity]
				digestSeconds := observation.digestSeconds[digest]
				if digestSeconds == nil {
					digestSeconds = make(map[uint64]struct{})
					observation.digestSeconds[digest] = digestSeconds
				}
				digestSeconds[second] = struct{}{}
			}
			if inBusySet && thread.recognizableStatement {
				recognizableStatementCells++
			} else if !inBusySet && thread.recognizableStatement {
				coldRecognizableStatementCells++
			}
		}
	}
	counts := make(map[string]uint64, len(cellsByDigest))
	for digest, cells := range cellsByDigest {
		counts[digest] = uint64(len(cells))
	}
	independentSeconds := make(map[string]uint64, len(secondsByDigest))
	for digest, uniqueSeconds := range secondsByDigest {
		independentSeconds[digest] = uint64(len(uniqueSeconds))
	}
	coldCounts := make(map[string]uint64, len(coldCellsByDigest))
	for digest, cells := range coldCellsByDigest {
		coldCounts[digest] = uint64(len(cells))
	}
	coldIndependentSeconds := make(
		map[string]uint64,
		len(coldSecondsByDigest),
	)
	for digest, uniqueSeconds := range coldSecondsByDigest {
		coldIndependentSeconds[digest] = uint64(len(uniqueSeconds))
	}
	return busyThreadSupportResult{
		Counts:                         counts,
		IndependentSeconds:             independentSeconds,
		ColdCounts:                     coldCounts,
		ColdIndependentSeconds:         coldIndependentSeconds,
		CommonQueryColdDigests:         busyCommonQueryColdDigests(coldIndependentSeconds, coldThreads),
		GapDigests:                     gapDigests,
		RecognizableStatementCells:     recognizableStatementCells,
		TotalBusyMixedCells:            totalBusyMixedCells,
		ColdRecognizableStatementCells: coldRecognizableStatementCells,
		TotalColdMixedCells:            totalColdMixedCells,
		Known:                          true,
	}
}

func busyCommonQueryColdDigests(
	independentSeconds map[string]uint64,
	coldThreads map[busyThreadIdentity]*busyColdThreadObservation,
) map[string]struct{} {
	var common map[string]struct{}
	for digest, seconds := range independentSeconds {
		if seconds < busyThreadSupportMinimumSeconds {
			continue
		}
		stableCommonPattern := len(coldThreads) > 0
		for _, thread := range coldThreads {
			hits := thread.digestSeconds[digest]
			if uint64(len(hits)) < busyThreadSupportMinimumSeconds ||
				busyColdDigestGrew(thread, hits) {
				stableCommonPattern = false
				break
			}
		}
		if !stableCommonPattern {
			continue
		}
		if common == nil {
			common = make(map[string]struct{})
		}
		common[digest] = struct{}{}
	}
	return common
}

func busyColdDigestGrew(
	thread *busyColdThreadObservation,
	hits map[uint64]struct{},
) bool {
	firstHit := uint64(0)
	hasFirstHit := false
	for second := range hits {
		if !hasFirstHit || second < firstHit {
			firstHit = second
			hasFirstHit = true
		}
	}
	if !hasFirstHit {
		return false
	}
	for second := range thread.seconds {
		if second < firstHit {
			return true
		}
	}
	return false
}

func resolveRankingDigestScopes(
	report model.BaselineReplayReport,
	samples []model.DigestSample,
) rankingDigestScopeResolution {
	statesByDigest := make(map[string]map[busyDigestScope]*rankingDigestScopeState)
	state := func(
		digest string,
		scope model.DigestScope,
		database *string,
		identity model.RankingTemplateIdentity,
	) *rankingDigestScopeState {
		scopeKey := busyDigestScope{scope: scope}
		if database != nil {
			scopeKey.database = *database
			scopeKey.hasDatabase = true
		}
		states := statesByDigest[digest]
		if states == nil {
			states = make(map[busyDigestScope]*rankingDigestScopeState)
			statesByDigest[digest] = states
		}
		current := states[scopeKey]
		if current == nil {
			current = &rankingDigestScopeState{identity: identity}
			states[scopeKey] = current
		}
		return current
	}
	for index := range report.TemplateWindows {
		window := &report.TemplateWindows[index]
		windowComplete := window.Comparable &&
			window.Quality.Status == model.QualityOK &&
			len(window.Quality.Flags) == 0 &&
			len(window.Quality.Missing) == 0 &&
			window.Quality.GapNS == nil
		for _, delta := range window.Templates {
			current := state(
				delta.Digest,
				delta.Scope,
				delta.Database,
				rankingIdentity(delta),
			)
			activity := digestDeltaActivity(delta)
			if windowComplete {
				current.apply(activity)
			} else if activity == digestActivityPositive {
				current.nonzero = true
			} else {
				current.unproven = true
			}
		}
	}
	for _, snapshot := range report.Snapshots {
		snapshotComplete := rankingSnapshotComplete(snapshot) &&
			len(snapshot.TemplateWindowIDs) == snapshot.TemplateValidWindows
		for _, profile := range snapshot.Templates {
			current := state(
				profile.Digest,
				profile.Scope,
				profile.Database,
				rankingProfileIdentity(profile),
			)
			activity := digestProfileActivity(profile, snapshot)
			if !snapshotComplete && activity != digestActivityPositive {
				activity = digestActivityUnknown
			}
			current.apply(activity)
		}
	}
	samplesContinuous := digestSamplesContinuous(samples)
	for _, sample := range samples {
		for _, entry := range sample.Entries {
			if entry.Digest != nil {
				_ = state(
					*entry.Digest,
					entry.Scope,
					entry.Database,
					rankingDigestEntryIdentity(entry),
				)
			}
		}
	}
	if len(samples) > 0 && !samplesContinuous {
		for _, states := range statesByDigest {
			for _, current := range states {
				current.unproven = true
			}
		}
	}
	if samplesContinuous {
		applyDigestSampleTransitions(
			samples,
			statesByDigest,
			state,
		)
	}
	result := rankingDigestScopeResolution{
		ambiguous:  make(map[string]struct{}),
		identities: make(map[string]model.RankingTemplateIdentity),
	}
	for digest, states := range statesByDigest {
		if len(states) == 1 {
			for _, current := range states {
				result.identities[digest] = current.identity
			}
			continue
		}
		active := 0
		var activeIdentity model.RankingTemplateIdentity
		for _, current := range states {
			if current.nonzero || current.unproven {
				active++
				activeIdentity = current.identity
			}
		}
		switch active {
		case 0:
			result.ambiguous[digest] = struct{}{}
			result.identities[digest] = ambiguousDigestIdentity(
				digest,
				states,
			)
		case 1:
			result.identities[digest] = activeIdentity
		default:
			result.ambiguous[digest] = struct{}{}
			result.identities[digest] = ambiguousDigestIdentity(
				digest,
				states,
			)
		}
	}
	return result
}

func ambiguousDigestIdentity(
	digest string,
	states map[busyDigestScope]*rankingDigestScopeState,
) model.RankingTemplateIdentity {
	result := model.RankingTemplateIdentity{
		Scope:          model.DigestScopeUnknown,
		Digest:         &digest,
		TemplateStatus: model.DigestTemplateMissing,
	}
	var selected *model.RankingTemplateIdentity
	for _, current := range states {
		identity := current.identity
		if identity.TemplateStatus == "" {
			identity.TemplateStatus = model.DigestTemplateMissing
		}
		if selected == nil {
			copyIdentity := identity
			copyIdentity.Database = nil
			copyIdentity.Template = cloneRankingString(identity.Template)
			selected = &copyIdentity
			continue
		}
		if selected.TemplateStatus != identity.TemplateStatus ||
			!equalOptionalRankingString(selected.Template, identity.Template) {
			result.Template = nil
			if selected.TemplateStatus == model.DigestTemplateUnsafe ||
				identity.TemplateStatus == model.DigestTemplateUnsafe {
				result.TemplateStatus = model.DigestTemplateUnsafe
			}
			return result
		}
	}
	if selected != nil {
		result.TemplateStatus = selected.TemplateStatus
		result.Template = cloneRankingString(selected.Template)
	}
	return result
}

func equalOptionalRankingString(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

type digestActivity int

const (
	digestActivityZero digestActivity = iota
	digestActivityPositive
	digestActivityUnknown
)

func (state *rankingDigestScopeState) apply(activity digestActivity) {
	switch activity {
	case digestActivityPositive:
		state.nonzero = true
	case digestActivityUnknown:
		state.unproven = true
	}
}

func digestDeltaActivity(delta model.DigestTemplateDelta) digestActivity {
	if delta.Status != model.DigestChangeUpdated || delta.Delta == nil || delta.Metrics == nil {
		return digestActivityUnknown
	}
	result := digestActivityZero
	merge := func(activity digestActivity) {
		if activity == digestActivityPositive {
			result = digestActivityPositive
		} else if activity == digestActivityUnknown && result == digestActivityZero {
			result = digestActivityUnknown
		}
	}
	merge(digestCounterDeltaActivity(*delta.Delta))
	merge(digestMetricsActivity(*delta.Metrics))
	return result
}

func digestCounterDeltaActivity(delta model.DigestCounterDelta) digestActivity {
	if digestPositiveCounters(
		delta.CountStar,
		delta.SumRowsExamined,
		delta.SumRowsSent,
		delta.SumRowsAffected,
		delta.SumSortRows,
		delta.SumCreatedTmpDiskTables,
		delta.SumNoIndexUsed,
		delta.SumErrors,
	) {
		return digestActivityPositive
	}
	return optionalCounterActivity(delta.SumTimerWaitPS)
}

func digestMetricsActivity(metrics model.DigestMetrics) digestActivity {
	values := []float64{
		metrics.CompletionsPerSecond,
		metrics.RowsExaminedPerSecond,
		metrics.RowsSentPerSecond,
		metrics.RowsAffectedPerSecond,
		metrics.SortRowsPerSecond,
		metrics.TmpDiskTablesPerSecond,
		metrics.NoIndexUsedPerSecond,
		metrics.ErrorsPerSecond,
	}
	result := digestActivityZero
	for _, value := range values {
		switch {
		case value > 0:
			return digestActivityPositive
		case value < 0 || value != value:
			result = digestActivityUnknown
		}
	}
	optional := []*float64{
		metrics.AverageDurationMilliseconds,
		metrics.RowsExaminedPerCompletion,
		metrics.RowsSentPerCompletion,
		metrics.RowsAffectedPerCompletion,
		metrics.SortRowsPerCompletion,
		metrics.TmpDiskTablesPerCompletion,
		metrics.NoIndexUsedPerCompletion,
		metrics.ErrorsPerCompletion,
	}
	for _, value := range optional {
		if value == nil {
			continue
		}
		switch {
		case *value > 0:
			return digestActivityPositive
		case *value < 0 || *value != *value:
			result = digestActivityUnknown
		}
	}
	return result
}

func digestProfileActivity(
	profile model.BaselineTemplateProfile,
	snapshot model.BaselineSnapshot,
) digestActivity {
	if profile.PresentWindows != snapshot.TemplateValidWindows ||
		len(profile.CompletionsPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.RowsExaminedPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.RowsSentPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.RowsAffectedPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.SortRowsPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.TmpDiskTablesPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.NoIndexUsedPerSecond) != snapshot.TemplateValidWindows ||
		len(profile.ErrorsPerSecond) != snapshot.TemplateValidWindows ||
		profile.Totals.TotalDurationNS <= 0 {
		return digestActivityUnknown
	}
	if digestPositiveCounters(
		profile.Totals.CountStar,
		profile.Totals.SumRowsExamined,
		profile.Totals.SumRowsSent,
		profile.Totals.SumRowsAffected,
		profile.Totals.SumSortRows,
		profile.Totals.SumCreatedTmpDiskTables,
		profile.Totals.SumNoIndexUsed,
		profile.Totals.SumErrors,
	) {
		return digestActivityPositive
	}
	result := optionalCounterActivity(profile.Totals.SumTimerWaitPS)
	if result == digestActivityPositive {
		return result
	}
	series := [][]float64{
		profile.CompletionsPerSecond,
		profile.RowsExaminedPerSecond,
		profile.RowsSentPerSecond,
		profile.RowsAffectedPerSecond,
		profile.SortRowsPerSecond,
		profile.TmpDiskTablesPerSecond,
		profile.NoIndexUsedPerSecond,
		profile.ErrorsPerSecond,
	}
	for _, values := range series {
		for _, value := range values {
			switch {
			case value > 0:
				return digestActivityPositive
			case value < 0 || value != value:
				result = digestActivityUnknown
			}
		}
	}
	return result
}

type digestSampleKey struct {
	scope     busyDigestScope
	digest    string
	hasDigest bool
}

func applyDigestSampleTransitions(
	samples []model.DigestSample,
	statesByDigest map[string]map[busyDigestScope]*rankingDigestScopeState,
	state func(string, model.DigestScope, *string, model.RankingTemplateIdentity) *rankingDigestScopeState,
) {
	for index := 1; index < len(samples); index++ {
		previous := samples[index-1]
		current := samples[index]
		previousEntries := digestSampleEntriesByKey(previous.Entries)
		currentEntries := digestSampleEntriesByKey(current.Entries)
		keys := make(map[digestSampleKey]struct{}, len(previousEntries)+len(currentEntries))
		for key := range previousEntries {
			keys[key] = struct{}{}
		}
		for key := range currentEntries {
			keys[key] = struct{}{}
		}
		for key := range keys {
			var before, after *model.DigestEntry
			if value, ok := previousEntries[key]; ok {
				before = &value
			}
			if value, ok := currentEntries[key]; ok {
				after = &value
			}
			diff := model.DiffDigestEntry(
				before,
				after,
				previous.ServerTimeUnixUS,
				current.ServerTimeUnixUS,
			)
			activity := digestTransitionActivity(diff)
			if !key.hasDigest {
				if activity != digestActivityZero {
					markAllDigestScopesUnproven(statesByDigest)
				}
				continue
			}
			entry := after
			if entry == nil {
				entry = before
			}
			currentState := state(
				key.digest,
				entry.Scope,
				entry.Database,
				rankingDigestEntryIdentity(*entry),
			)
			currentState.apply(activity)
		}
	}
}

func digestSampleEntriesByKey(
	entries []model.DigestEntry,
) map[digestSampleKey]model.DigestEntry {
	output := make(map[digestSampleKey]model.DigestEntry, len(entries))
	for _, entry := range entries {
		scope := busyDigestScope{scope: entry.Scope}
		if entry.Database != nil {
			scope.database = *entry.Database
			scope.hasDatabase = true
		}
		key := digestSampleKey{scope: scope}
		if entry.Digest != nil {
			key.digest = *entry.Digest
			key.hasDigest = true
		}
		output[key] = entry
	}
	return output
}

func digestTransitionActivity(diff model.DigestEntryDiff) digestActivity {
	if diff.Delta == nil {
		return digestActivityUnknown
	}
	switch diff.Status {
	case model.DigestChangeUpdated, model.DigestChangeNewInWindow:
		return digestCounterDeltaActivity(*diff.Delta)
	default:
		return digestActivityUnknown
	}
}

func markAllDigestScopesUnproven(
	statesByDigest map[string]map[busyDigestScope]*rankingDigestScopeState,
) {
	for _, states := range statesByDigest {
		for _, current := range states {
			current.unproven = true
		}
	}
}

func digestPositiveCounters(values ...uint64) bool {
	for _, value := range values {
		if value > 0 {
			return true
		}
	}
	return false
}

func optionalCounterActivity(value *uint64) digestActivity {
	if value == nil {
		return digestActivityUnknown
	}
	if *value > 0 {
		return digestActivityPositive
	}
	return digestActivityZero
}

func digestSamplesContinuous(samples []model.DigestSample) bool {
	if len(samples) == 0 {
		return true
	}
	type sampleKey struct {
		scope  busyDigestScope
		digest string
	}
	var generation *model.DigestServerGeneration
	previous := make(map[sampleKey]model.DigestCounters)
	for index, sample := range samples {
		if !sample.Complete || sample.Quality.Status != model.QualityOK ||
			len(sample.Quality.Flags) > 0 || len(sample.Quality.Missing) > 0 ||
			sample.Quality.GapNS != nil || sample.ServerGeneration == nil ||
			sample.MonotonicNS < 0 {
			return false
		}
		if sample.Capacity.DigestsSize != nil &&
			*sample.Capacity.DigestsSize > 0 &&
			uint64(len(sample.Entries)) >= *sample.Capacity.DigestsSize {
			return false
		}
		if index > 0 {
			previousSample := samples[index-1]
			if sample.Sequence <= previousSample.Sequence ||
				sample.MonotonicNS <= previousSample.MonotonicNS ||
				digestGapClueChanged(
					previousSample.GapClues,
					sample.GapClues,
				) {
				return false
			}
		}
		if generation == nil {
			generation = sample.ServerGeneration
		} else if !model.SameDigestServerGeneration(
			generation,
			sample.ServerGeneration,
		) {
			return false
		}
		currentKeys := make(map[sampleKey]struct{}, len(sample.Entries))
		for _, entry := range sample.Entries {
			if entry.Digest == nil {
				if entry.Counters.CountStar > 0 {
					return false
				}
				continue
			}
			key := busyDigestScope{scope: entry.Scope}
			if entry.Database != nil {
				key.database = *entry.Database
				key.hasDatabase = true
			}
			sampleEntryKey := sampleKey{scope: key, digest: *entry.Digest}
			currentKeys[sampleEntryKey] = struct{}{}
			if before, ok := previous[sampleEntryKey]; ok &&
				model.DigestCountersRegressed(before, entry.Counters) {
				return false
			}
			previous[sampleEntryKey] = entry.Counters
		}
		for key := range previous {
			if _, ok := currentKeys[key]; !ok {
				return false
			}
		}
	}
	return true
}

func digestGapClueChanged(
	previous,
	current model.DigestGapClueSnapshot,
) bool {
	for _, pair := range [][2]*uint64{
		{previous.QueryCacheHits, current.QueryCacheHits},
		{previous.PreparedStatementExecutes, current.PreparedStatementExecutes},
		{previous.DigestLost, current.DigestLost},
	} {
		if pair[0] != nil && pair[1] != nil && *pair[0] != *pair[1] {
			return true
		}
	}
	return false
}

func rankingProfileIdentity(
	profile model.BaselineTemplateProfile,
) model.RankingTemplateIdentity {
	digest := profile.Digest
	return model.RankingTemplateIdentity{
		Scope:          profile.Scope,
		Database:       cloneRankingString(profile.Database),
		Digest:         &digest,
		Template:       cloneRankingString(profile.Template),
		TemplateStatus: profile.TemplateStatus,
	}
}

func rankingDigestEntryIdentity(
	entry model.DigestEntry,
) model.RankingTemplateIdentity {
	if entry.Digest == nil {
		return model.RankingTemplateIdentity{}
	}
	digest := *entry.Digest
	return model.RankingTemplateIdentity{
		Scope:          entry.Scope,
		Database:       cloneRankingString(entry.Database),
		Digest:         &digest,
		Template:       cloneRankingString(entry.Template),
		TemplateStatus: entry.TemplateStatus,
	}
}

func busySustainedExecutions(
	rounds []model.AttributionRound,
	roundIndex int,
	analyses []AttributionRoundAnalysis,
	intervalsBySequence map[uint64]model.AttributionIntervalReport,
	gapOSTIDs map[int]struct{},
	windowStartNS,
	windowEndNS int64,
) (map[busyEventKey]struct{}, bool) {
	result := make(map[busyEventKey]struct{})
	addInterval := func(sequence uint64, previousIndex int) bool {
		interval, ok := intervalsBySequence[sequence]
		if !ok {
			return false
		}
		overlaps := busyIntervalOverlapsWindow(
			rounds[previousIndex].Post.MonotonicNS,
			rounds[previousIndex+1].Pre.MonotonicNS,
			windowStartNS,
			windowEndNS,
		)
		if overlaps {
			globalGap, intervalGapOSTIDs := busyIntervalContinuityGap(
				interval.Quality,
				analyses[previousIndex],
				analyses[previousIndex+1],
			)
			if globalGap {
				return true
			}
			for ostID := range intervalGapOSTIDs {
				gapOSTIDs[ostID] = struct{}{}
			}
		}
		for _, attribution := range interval.Attributions {
			if attribution.CPUTimeNS == 0 {
				continue
			}
			result[busyEventKey{
				threadID: attribution.ThreadID,
				eventID:  attribution.EventID,
			}] = struct{}{}
		}
		return false
	}
	if roundIndex > 0 {
		if addInterval(rounds[roundIndex].Sequence, roundIndex-1) {
			return result, true
		}
	}
	if roundIndex+1 < len(rounds) {
		if addInterval(rounds[roundIndex+1].Sequence, roundIndex) {
			return result, true
		}
	}
	return result, false
}

func busyIntervalOverlapsWindow(
	intervalStartNS,
	intervalEndNS,
	windowStartNS,
	windowEndNS int64,
) bool {
	if intervalStartNS < 0 || intervalEndNS < 0 {
		return true
	}
	if intervalStartNS <= windowStartNS && intervalEndNS <= windowStartNS {
		return false
	}
	if intervalStartNS >= windowEndNS && intervalEndNS >= windowEndNS {
		return false
	}
	if intervalEndNS <= intervalStartNS {
		return true
	}
	return intervalStartNS < windowEndNS &&
		intervalEndNS > windowStartNS
}

func busyIntervalContinuityGap(
	quality model.AttributionQuality,
	previous,
	current AttributionRoundAnalysis,
) (bool, map[int]struct{}) {
	var continuity AttributionRoundContinuity
	hasContinuity := false
	continuityValue := func() AttributionRoundContinuity {
		if !hasContinuity {
			continuity = analyzeAttributionContinuity(previous, current)
			hasContinuity = true
		}
		return continuity
	}
	var gapOSTIDs map[int]struct{}
	addOSTIDs := func(values map[int]struct{}) {
		if len(values) == 0 {
			return
		}
		if gapOSTIDs == nil {
			gapOSTIDs = make(map[int]struct{})
		}
		for ostID := range values {
			gapOSTIDs[ostID] = struct{}{}
		}
	}
	for _, flag := range quality.Flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagProcessCounterRegression,
			model.AttributionFlagActivitySnapshotMissing:
			return true, nil
		case model.AttributionFlagMappingDrift:
			if !continuityValue().MappingDrift {
				return true, nil
			}
		case model.AttributionFlagNoOSTID:
			if !continuityValue().NoOSTID {
				return true, nil
			}
		case model.AttributionFlagThreadIdentityChanged:
			found, ostIDs := busyThreadCPUStatusOSTIDs(
				previous,
				current,
				AttributionThreadCPUIdentityChanged,
			)
			if !found {
				return true, nil
			}
			addOSTIDs(ostIDs)
		case model.AttributionFlagThreadCounterRegression:
			found, ostIDs := busyThreadCPUStatusOSTIDs(
				previous,
				current,
				AttributionThreadCPURegression,
			)
			if !found {
				return true, nil
			}
			addOSTIDs(ostIDs)
		}
	}
	return false, gapOSTIDs
}

func busyThreadCPUStatusOSTIDs(
	previous,
	current AttributionRoundAnalysis,
	wantedStatus string,
) (bool, map[int]struct{}) {
	previousThreads := busyThreadSnapshotMap(previous.Round.Post.Threads)
	currentThreads := busyThreadSnapshotMap(current.Round.Pre.Threads)
	found := false
	ostIDs := make(map[int]struct{})
	for tid, before := range previousThreads {
		after, ok := currentThreads[tid]
		if !ok {
			continue
		}
		_, status := CompareAttributionThreadCPU(before, after)
		if status != wantedStatus {
			continue
		}
		found = true
		ostIDs[tid] = struct{}{}
	}
	return found, ostIDs
}

func busyThreadEligibleForeground(thread model.ActivityThread) bool {
	return !thread.Collector &&
		thread.Type == model.ActivityThreadForeground
}

func busyThreadContinuityGap(
	thread model.ActivityThread,
	continuities map[int]bool,
) bool {
	if thread.OSTID == nil {
		return true
	}
	continuous, ok := continuities[*thread.OSTID]
	return !ok || !continuous
}

func busyThreadOSTIDContinuities(
	analyses []AttributionRoundAnalysis,
	includedIndices []int,
) map[int]bool {
	type ostidObservation struct {
		first int
	}
	roundMappings := make([]map[int]AttributionThreadMapping, len(includedIndices))
	observed := make(map[int]ostidObservation)
	duplicateOSTID := make(map[int]bool)
	ostIDsByThread := make(map[uint64]map[int]struct{})
	noOSTIDThreads := make(map[uint64]struct{})
	for position, roundIndex := range includedIndices {
		analysis := analyses[roundIndex]
		perRound := make(map[int]AttributionThreadMapping)
		for _, thread := range analysis.Round.Activity.Threads {
			if thread.OSTID == nil {
				noOSTIDThreads[thread.ThreadID] = struct{}{}
				continue
			}
			ostID := *thread.OSTID
			if _, duplicate := perRound[ostID]; duplicate {
				duplicateOSTID[ostID] = true
				continue
			}
			mapping, ok := analysis.ByThread[thread.ThreadID]
			if !ok {
				mapping = AttributionThreadMapping{
					Activity:      thread,
					MappingStatus: model.MappingStatusIncomplete,
				}
				duplicateOSTID[ostID] = true
			}
			perRound[ostID] = mapping
			_, seen := observed[ostID]
			if !seen {
				observed[ostID] = ostidObservation{
					first: position,
				}
			}
			threadOSTIDs := ostIDsByThread[thread.ThreadID]
			if threadOSTIDs == nil {
				threadOSTIDs = make(map[int]struct{})
				ostIDsByThread[thread.ThreadID] = threadOSTIDs
			}
			threadOSTIDs[ostID] = struct{}{}
		}
		roundMappings[position] = perRound
	}

	continuities := make(map[int]bool, len(observed))
	for ostID, span := range observed {
		continuous := !duplicateOSTID[ostID]
		var baseline AttributionThreadMapping
		hasBaseline := false
		for position := span.first; position < len(includedIndices); position++ {
			mapping, present := roundMappings[position][ostID]
			if !present {
				continuous = false
				continue
			}
			if !hasBaseline {
				baseline = mapping
				hasBaseline = true
			}
			if !compareAttributionThreadMappings(
				baseline,
				mapping,
			).Continuous {
				continuous = false
			}
		}
		continuities[ostID] = continuous
	}
	for threadID, ostIDs := range ostIDsByThread {
		_, hasNoOSTID := noOSTIDThreads[threadID]
		if len(ostIDs) <= 1 && !hasNoOSTID {
			continue
		}
		for ostID := range ostIDs {
			continuities[ostID] = false
		}
	}
	return continuities
}

func addBusyThreadDigests(
	digests map[string]struct{},
	thread model.ActivityThread,
	ignored map[busyEventKey]struct{},
) {
	for _, statement := range thread.Statements {
		if statement.Nested {
			continue
		}
		if ignored != nil {
			if _, skip := ignored[busyEventKey{
				threadID: thread.ThreadID,
				eventID:  statement.EventID,
			}]; skip {
				continue
			}
		}
		digest, ok := strings.CutPrefix(
			statement.TemplateID,
			"mysql-digest:",
		)
		if !ok || digest == "" {
			continue
		}
		digests[digest] = struct{}{}
	}
}

func busyThreadAttributedToSustained(
	thread model.ActivityThread,
	sustained map[busyEventKey]struct{},
) bool {
	for _, statement := range thread.Statements {
		if statement.Nested {
			continue
		}
		if _, attributed := sustained[busyEventKey{
			threadID: thread.ThreadID,
			eventID:  statement.EventID,
		}]; attributed {
			return true
		}
	}
	return false
}

func busyEightyPercentThreshold(totalNS uint64) uint64 {
	threshold := (totalNS / 5) * 4
	remainder := totalNS % 5
	if remainder != 0 {
		threshold += (remainder*4 + 4) / 5
	}
	return threshold
}

func busyThreadIdentityLess(left, right busyThreadIdentity) bool {
	if left.threadID != right.threadID {
		return left.threadID < right.threadID
	}
	if left.osTID != right.osTID {
		return left.osTID < right.osTID
	}
	if left.threadStartTicks != right.threadStartTicks {
		return left.threadStartTicks < right.threadStartTicks
	}
	return left.processStartTicks < right.processStartTicks
}

func busyThreadSupportConfirmed(
	support busyThreadSupportResult,
	digest string,
) bool {
	return support.IndependentSeconds[digest] >=
		busyThreadSupportMinimumSeconds
}

func rankingWindowMonotonicBounds(
	samples []model.DigestSample,
	window *model.BaselineTemplateWindow,
) (int64, int64, bool) {
	if window == nil || len(window.SourceIntervalSequences) == 0 {
		return 0, 0, false
	}
	bySequence := make(map[uint64]model.DigestSample, len(samples))
	for _, sample := range samples {
		bySequence[sample.Sequence] = sample
	}
	first := window.SourceIntervalSequences[0]
	last := window.SourceIntervalSequences[len(window.SourceIntervalSequences)-1]
	if first <= 1 {
		return 0, 0, false
	}
	startSample, hasStart := bySequence[first-1]
	endSample, hasEnd := bySequence[last]
	if !hasStart || !hasEnd ||
		startSample.MonotonicNS < 0 ||
		endSample.MonotonicNS <= startSample.MonotonicNS {
		return 0, 0, false
	}
	return startSample.MonotonicNS, endSample.MonotonicNS, true
}

func busyThreadSnapshotMap(
	threads []model.ThreadCPUSnapshot,
) map[int]model.ThreadCPUSnapshot {
	output := make(map[int]model.ThreadCPUSnapshot, len(threads))
	for _, thread := range threads {
		output[thread.TID] = thread
	}
	return output
}
