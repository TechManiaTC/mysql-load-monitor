package lifecycle

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

var ErrInvalidInput = errors.New("lifecycle: invalid input")

func Build(input Input) (Result, error) {
	if !record.ValidIdentifier(input.InstanceID) {
		return Result{}, fmt.Errorf("%w: instance identity", ErrInvalidInput)
	}
	result := Result{
		SchemaVersion:       SchemaVersion,
		RuleVersion:         RuleVersion,
		InstanceID:          input.InstanceID,
		Events:              []Event{},
		Observations:        []ObservationRecord{},
		Windows:             []model.EventWindow{},
		Timeline:            []model.BaselineTimelineEntry{},
		NotificationIntents: []NotificationIntent{},
		Current: CurrentState{
			InstanceID: input.InstanceID,
			State:      "no_data",
			CPU:        missingCPUReading(),
		},
	}
	batches := append([]Batch{}, input.Batches...)
	if len(batches) == 0 {
		return result, nil
	}
	sort.SliceStable(batches, func(i, j int) bool {
		if !batches[i].CollectedAt.Equal(batches[j].CollectedAt) {
			return batches[i].CollectedAt.Before(batches[j].CollectedAt)
		}
		if batches[i].MonotonicNS != batches[j].MonotonicNS {
			return batches[i].MonotonicNS < batches[j].MonotonicNS
		}
		if batches[i].CaptureGeneration != batches[j].CaptureGeneration {
			return batches[i].CaptureGeneration < batches[j].CaptureGeneration
		}
		return batches[i].Sequence < batches[j].Sequence
	})

	streamGeneration := lifecycleStreamGeneration(input.InstanceID)
	if record.ValidIdentifier(batches[0].CaptureGeneration) {
		streamGeneration = batches[0].CaptureGeneration
	}
	gapEpochs, epochReasons, epochGenerations := batchGapInfo(batches)
	application := analyzeApplication(
		input.InstanceID,
		input.TargetDatabase,
		batches,
		gapEpochs,
	)
	result.Current.Application = application.Current
	streams := normalizeStreams(batches, gapEpochs)
	baselineRecord, sourceRecord, err := buildReplayRecords(
		input,
		streamGeneration,
		streams,
	)
	if err != nil {
		return Result{}, err
	}
	if baselineRecord.CPU == nil &&
		baselineRecord.Digest == nil &&
		baselineRecord.Signal == nil &&
		baselineRecord.Attribution == nil {
		last := batches[len(batches)-1]
		observedAt := last.CollectedAt.UTC()
		monotonicNS := last.MonotonicNS
		result.Current.ObservedAt = &observedAt
		result.Current.MonotonicNS = &monotonicNS
		if application.Current != nil {
			integrateApplication(
				&result,
				application,
				input,
				batches,
				observedAt,
				nil,
			)
			if len(result.Events) > 0 {
				applyJointAssessments(
					&result,
					input,
					batches,
					streams,
					nil,
					application,
					observedAt,
				)
				result.Windows = buildEventWindows(
					result.Events,
					result.Observations,
					result.Timeline,
					model.BaselineReplayReport{},
					input.TargetDatabase,
					application,
					streams,
					batches,
					streamGeneration,
					epochReasons,
					epochGenerations,
				)
			}
			if len(result.Events) > 0 || len(result.Observations) > 0 {
				refreshCurrentSummary(&result)
			}
		}
		refreshNotificationIntents(
			&result,
			input.PreviousEvents,
			input.NotificationReceivedAt,
		)
		return result, nil
	}
	baseline, err := replay.ReplayBaseline(baselineRecord)
	if err != nil {
		return Result{}, err
	}

	last := batches[len(batches)-1]
	observedAt := last.CollectedAt.UTC()
	monotonicNS := last.MonotonicNS
	result.Current.ObservedAt = &observedAt
	result.Current.MonotonicNS = &monotonicNS
	result.Current.CPU = currentCPUReading(baseline, streams.CPU)

	eventCandidates := make([]eventIdentityCandidate, 0, len(baseline.Events))
	latestTime := batches[len(batches)-1].CollectedAt.UTC()
	for _, baselineEvent := range baseline.Events {
		eventCandidates = append(eventCandidates, eventIdentityCandidate{
			baselineID: baselineEvent.ID,
			state:      baselineEvent.State,
			symptom:    eventSymptom(baseline, baselineEvent),
			startedAt:  baselineEvent.StartedAt.UTC(),
			confirmed:  baselineEvent.ConfirmedAt.UTC(),
			recovered:  cloneTimePointer(baselineEvent.RecoveredAt),
			support:    eventSupportKeys(batches, baselineEvent, latestTime),
		})
	}
	eventIDByBaselineID, _ := assignEventIDs(
		input.InstanceID,
		input.PreviousEvents,
		eventCandidates,
		latestTime,
	)
	observationIDMap, sceneIDMap := stableSceneIdentifiers(input.InstanceID, baseline)
	scenesByObservation := make(map[string]model.BaselineScene, len(baseline.Scenes))
	for _, scene := range baseline.Scenes {
		scenesByObservation[scene.ObservationID] = scene
	}
	lockSnapshots := replayLockSnapshots(baseline, streams.Signal)
	connectionSnapshots := replayConnectionSnapshots(baseline)
	ioSnapshots := replayIOSnapshots(baseline)
	for _, baselineObservation := range baseline.Observations {
		observationID := observationIDMap[baselineObservation.ID]
		scene := scenesByObservation[baselineObservation.ID]
		observation := ObservationRecord{
			ID:                     observationID,
			SceneID:                sceneIDMap[baselineObservation.SceneID],
			InstanceID:             input.InstanceID,
			State:                  baselineObservation.State,
			StartedAt:              baselineObservation.StartedAt.UTC(),
			ConfirmedAt:            cloneTimePointer(baselineObservation.ConfirmedAt),
			EndedAt:                cloneTimePointer(baselineObservation.EndedAt),
			TriggeredAt:            scene.TriggeredAt.UTC(),
			TriggeredMonotonicNS:   cloneInt64(scene.TriggeredMonotonicNS),
			PreWindowStart:         scene.PreWindowStart.UTC(),
			PreWindowEnd:           scene.PreWindowEnd.UTC(),
			PostWindowStart:        scene.PostWindowStart.UTC(),
			PostWindowEnd:          scene.PostWindowEnd.UTC(),
			FrozenEvidenceIDs:      append([]string{}, scene.FrozenEvidenceIDs...),
			RetainedEvidenceIDs:    append([]string{}, scene.RetainedEvidenceIDs...),
			AvailableEvidenceStart: cloneTimePointer(scene.AvailableEvidenceStart),
			AvailableEvidenceEnd:   cloneTimePointer(scene.AvailableEvidenceEnd),
			Gaps:                   append([]model.BaselineSceneGap{}, scene.Gaps...),
			Timeline:               []model.BaselineTimelineEntry{},
			Lock: lockSnapshotForObservation(
				lockSnapshots,
				scene.TriggeredAt,
			),
			Connection: connectionSnapshotForObservation(
				connectionSnapshots,
				scene.TriggeredAt,
			),
			IO: ioSnapshotForObservation(
				ioSnapshots,
				scene.TriggeredAt,
			),
		}
		if baselineObservation.EventID != nil {
			if stableEventID, ok := eventIDByBaselineID[*baselineObservation.EventID]; ok {
				value := stableEventID
				observation.EventID = &value
			}
		}
		for _, entry := range baseline.Timeline {
			if entry.ObservationID != baselineObservation.ID {
				continue
			}
			entry.ObservationID = observation.ID
			entry.SceneID = observation.SceneID
			if entry.EventID != "" {
				if mapped, ok := eventIDByBaselineID[entry.EventID]; ok {
					entry.EventID = mapped
				}
			}
			observation.Timeline = append(observation.Timeline, entry)
		}
		result.Observations = append(result.Observations, observation)
	}

	for _, baselineEvent := range baseline.Events {
		observationID := ""
		if len(baselineEvent.ObservationIDs) > 0 {
			observationID = observationIDMap[baselineEvent.ObservationIDs[0]]
		}
		event := Event{
			ID:            eventIDByBaselineID[baselineEvent.ID],
			InstanceID:    input.InstanceID,
			State:         baselineEvent.State,
			Confirmed:     true,
			Symptom:       eventSymptom(baseline, baselineEvent),
			StartedAt:     baselineEvent.StartedAt.UTC(),
			ConfirmedAt:   baselineEvent.ConfirmedAt.UTC(),
			RecoveredAt:   cloneTimePointer(baselineEvent.RecoveredAt),
			ObservationID: observationID,
			SceneID:       sceneIDMap[baselineEvent.SceneID],
			BranchIDs:     append([]string{}, baselineEvent.BranchIDs...),
			Branches:      []Branch{},
			History: EventHistory{
				Roles: model.ReportRoles{
					PressureSources: []model.DiagnosisAssessment{},
					AffectedParties: []model.DiagnosisAssessment{},
					Amplifiers:      []model.DiagnosisAssessment{},
					Unknown:         []model.DiagnosisAssessment{},
				},
				Evidence: emptyEvidence(),
				Unknowns: emptyUnknowns(),
				Quality: model.ReportQuality{
					Status:  model.QualityOK,
					Flags:   []string{},
					Missing: []string{},
					Streams: []model.ReportStreamQuality{},
				},
			},
			Timeline:    []model.BaselineTimelineEntry{},
			SupportKeys: eventSupportKeys(batches, baselineEvent, latestTime),
		}
		for _, entry := range baseline.Timeline {
			if !timelineEntryBelongsToEvent(entry, baselineEvent) {
				continue
			}
			entry.ObservationID = observationIDMap[entry.ObservationID]
			entry.SceneID = sceneIDMap[entry.SceneID]
			event.Timeline = append(event.Timeline, entry)
		}
		event.CaptureGeneration = eventGeneration(batches, baselineEvent.StartedAt)
		history, branches, projectionErr := projectEventHistory(
			input,
			baselineRecord,
			sourceRecord,
			baseline,
			baselineEvent,
			latestTime,
			observationIDMap,
			lockSnapshots,
			connectionSnapshots,
			ioSnapshots,
		)
		if projectionErr != nil {
			return Result{}, projectionErr
		}
		event.History = history
		event.Branches = branches
		result.Events = append(result.Events, event)
	}
	for _, entry := range baseline.Timeline {
		if entry.ObservationID != "" {
			entry.ObservationID = observationIDMap[entry.ObservationID]
		}
		if entry.SceneID != "" {
			entry.SceneID = sceneIDMap[entry.SceneID]
		}
		if entry.EventID != "" {
			if mapped, ok := eventIDByBaselineID[entry.EventID]; ok {
				entry.EventID = mapped
			}
		}
		result.Timeline = append(result.Timeline, entry)
	}
	if application.Current != nil {
		integrateApplication(
			&result,
			application,
			input,
			batches,
			latestTime,
			&baseline,
		)
	}
	refreshNotificationIntents(
		&result,
		input.PreviousEvents,
		input.NotificationReceivedAt,
	)
	if len(result.Events) > 0 {
		applyJointAssessments(
			&result,
			input,
			batches,
			streams,
			&baseline,
			application,
			latestTime,
		)
	}
	result.Windows = buildEventWindows(
		result.Events,
		result.Observations,
		result.Timeline,
		baseline,
		input.TargetDatabase,
		application,
		streams,
		batches,
		streamGeneration,
		epochReasons,
		epochGenerations,
	)
	refreshCurrentSummary(&result)
	return result, nil
}

func timelineEntryBelongsToEvent(
	entry model.BaselineTimelineEntry,
	event model.BaselineEvent,
) bool {
	if entry.EventID != "" {
		return entry.EventID == event.ID
	}
	if entry.BranchID != "" &&
		stringInSlice(event.BranchIDs, entry.BranchID) {
		return true
	}
	if entry.ObservationID != "" &&
		stringInSlice(event.ObservationIDs, entry.ObservationID) {
		return true
	}
	return entry.SceneID != "" && entry.SceneID == event.SceneID
}

func stringInSlice(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func findPreviousEvent(values []PreviousEvent, id string) *PreviousEvent {
	for index := range values {
		if values[index].ID == id {
			return &values[index]
		}
	}
	return nil
}

func stableSceneIdentifiers(
	instanceID string,
	baseline model.BaselineReplayReport,
) (map[string]string, map[string]string) {
	observationIDs := make(map[string]string, len(baseline.Observations))
	sceneIDs := make(map[string]string, len(baseline.Scenes))
	for index, observation := range baseline.Observations {
		seed := fmt.Sprintf("%d", index)
		for _, scene := range baseline.Scenes {
			if scene.ObservationID != observation.ID {
				continue
			}
			seed = fmt.Sprintf(
				"%d:%d",
				scene.TriggeredAt.UTC().UnixNano(),
				monotonicValue(scene.TriggeredMonotonicNS),
			)
			break
		}
		observationIDs[observation.ID] = stableIdentifier("obs", instanceID, seed)
	}
	for _, scene := range baseline.Scenes {
		seed := fmt.Sprintf(
			"%d:%d",
			scene.TriggeredAt.UTC().UnixNano(),
			monotonicValue(scene.TriggeredMonotonicNS),
		)
		sceneIDs[scene.ID] = stableIdentifier("scene", instanceID, seed)
	}
	return observationIDs, sceneIDs
}

func monotonicValue(value *int64) int64 {
	if value == nil {
		return -1
	}
	return *value
}

func batchGapInfo(batches []Batch) ([]int, map[int][]string, map[int]string) {
	epochs := make([]int, len(batches))
	reasonsByEpoch := make(map[int][]string)
	generationsByEpoch := make(map[int]string)
	previousByGeneration := make(map[string]Batch)
	epoch := 0
	var previous Batch
	lastServerGeneration := ""
	hasServerGeneration := false
	for index, batch := range batches {
		gap := false
		reasons := make([]string, 0, 3)
		if index > 0 {
			if batch.CaptureGeneration != previous.CaptureGeneration {
				gap = true
				reasons = append(reasons, "capture_generation_changed")
			}
			if batch.MonotonicNS < previous.MonotonicNS {
				gap = true
				reasons = append(reasons, model.FlagMonotonicRegression)
			}
		}
		if previousBatch, exists := previousByGeneration[batch.CaptureGeneration]; exists {
			if batch.Sequence <= previousBatch.Sequence ||
				batch.Sequence > previousBatch.Sequence+1 {
				gap = true
				reasons = append(reasons, model.FlagSamplingGap)
			}
		}
		batchFlags := batchGapFlags(batch.Quality.Flags)
		if len(batchFlags) > 0 {
			gap = true
			reasons = append(reasons, batchFlags...)
		}
		serverGeneration := batchServerGeneration(batch)
		if serverGeneration != "" {
			if hasServerGeneration &&
				!sameServerGeneration(lastServerGeneration, serverGeneration) {
				gap = true
				reasons = append(reasons, model.FlagServerGenerationChanged)
			}
			lastServerGeneration = serverGeneration
			hasServerGeneration = true
		}
		if gap {
			epoch++
			reasonsByEpoch[epoch] = uniqueSorted(reasons)
		}
		epochs[index] = epoch
		if _, exists := generationsByEpoch[epoch]; !exists {
			generationsByEpoch[epoch] = batch.CaptureGeneration
		}
		previousByGeneration[batch.CaptureGeneration] = batch
		previous = batch
	}
	return epochs, reasonsByEpoch, generationsByEpoch
}

func batchGapFlags(flags []string) []string {
	result := make([]string, 0, 2)
	for _, flag := range flags {
		switch flag {
		case "sampling_gap",
			"collection_failed",
			"database_disconnected",
			"clock_uncertain",
			"server_generation_changed":
			if flag == "server_generation_changed" {
				flag = model.FlagServerGenerationChanged
			}
			result = append(result, flag)
		}
	}
	return uniqueSorted(result)
}

func batchServerGeneration(batch Batch) string {
	if batch.Observations == nil {
		return ""
	}
	if batch.Observations.ServerGeneration != "" {
		return batch.Observations.ServerGeneration
	}
	if batch.Observations.Signal != nil {
		return batch.Observations.Signal.ServerGeneration
	}
	if batch.Observations.Digest != nil &&
		batch.Observations.Digest.ServerGeneration != nil {
		generation := batch.Observations.Digest.ServerGeneration
		return fmt.Sprintf("%s:%d", generation.UUID, generation.StartedAtUnixSeconds)
	}
	if batch.Observations.Source != nil &&
		batch.Observations.Source.ServerGeneration != nil {
		generation := batch.Observations.Source.ServerGeneration
		return fmt.Sprintf("%s:%d", generation.UUID, generation.StartedAtUnixSeconds)
	}
	return ""
}

func sameServerGeneration(left, right string) bool {
	if left == right {
		return true
	}
	leftUUID, leftStarted, leftOK := splitServerGeneration(left)
	rightUUID, rightStarted, rightOK := splitServerGeneration(right)
	if !leftOK || !rightOK || leftUUID != rightUUID {
		return false
	}
	difference := leftStarted - rightStarted
	if difference < 0 {
		difference = -difference
	}
	return difference <= 1
}

func splitServerGeneration(value string) (string, int64, bool) {
	index := -1
	for pos := len(value) - 1; pos >= 0; pos-- {
		if value[pos] == ':' || value[pos] == '@' {
			index = pos
			break
		}
	}
	if index <= 0 || index >= len(value)-1 {
		return "", 0, false
	}
	startedAt, err := strconv.ParseInt(value[index+1:], 10, 64)
	if err != nil || startedAt < 0 {
		return "", 0, false
	}
	return value[:index], startedAt, true
}

func addCPUQualityFlag(quality *model.CPUQuality, flag string) {
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func currentCPUReading(
	baseline model.BaselineReplayReport,
	samples []model.CPUSample,
) CPUReading {
	if len(samples) == 0 {
		return missingCPUReading()
	}
	latest := samples[len(samples)-1]
	capturedAt := latest.CapturedAt.UTC()
	if len(baseline.CPUIntervals) == 0 {
		reading := missingCPUReading()
		reading.ObservedAt = &capturedAt
		reading.LogicalCPUs = cloneInt(latest.Host.LogicalCPUs)
		reading.Missing = []string{"insufficient_cpu_samples"}
		mergeCPUReadingSample(&reading, latest)
		return reading
	}
	interval := baseline.CPUIntervals[len(baseline.CPUIntervals)-1].CPU
	reading := cpuReadingFromInterval(interval)
	reading.ObservedAt = &capturedAt
	mergeCPUReadingSample(&reading, latest)
	return reading
}

func mergeCPUReadingSample(reading *CPUReading, sample model.CPUSample) {
	reading.Quality.Flags = uniqueSorted(append(
		reading.Quality.Flags,
		sample.Quality.Flags...,
	))
	reading.Quality.Missing = uniqueSorted(append(
		reading.Quality.Missing,
		sample.Quality.Missing...,
	))
	reading.Missing = uniqueSorted(append(
		reading.Missing,
		sample.Quality.Missing...,
	))
	reading.Missing = uniqueSorted(append(
		reading.Missing,
		sample.Capacity.Missing...,
	))
	if sample.Quality.Status == model.QualityInvalid {
		reading.Quality.Status = model.QualityInvalid
	} else if reading.Quality.Status == model.QualityOK &&
		(sample.Quality.Status != model.QualityOK ||
			len(sample.Quality.Flags) > 0 ||
			len(sample.Quality.Missing) > 0) {
		reading.Quality.Status = model.QualityPartial
	}
}

func cpuReadingFromInterval(interval model.CPUIntervalReport) CPUReading {
	quality := interval.Quality
	quality.Flags = append([]string{}, interval.Quality.Flags...)
	quality.Missing = append([]string{}, interval.Quality.Missing...)
	missing := append([]string{}, interval.Quality.Missing...)
	missing = append(missing, interval.Capacity.Missing...)
	missing = uniqueSorted(missing)
	reading := CPUReading{
		MySQLCores:         cloneFloat(interval.MySQL.Cores),
		LogicalCPUs:        cloneInt(interval.Host.LogicalCPUs),
		EffectiveCores:     cloneFloat(interval.Capacity.EffectiveCores),
		CapacityConfidence: interval.Capacity.Confidence,
		CapacityTrusted:    interval.Capacity.Trusted,
		MySQLUtilization:   cloneFloat(interval.Capacity.MySQLUtilization),
		Quality:            quality,
		Missing:            missing,
	}
	observedAt := interval.EndAt.UTC()
	reading.ObservedAt = &observedAt
	return reading
}

func eventSymptom(
	baseline model.BaselineReplayReport,
	event model.BaselineEvent,
) string {
	branches := make(map[string]model.BaselineBranch, len(baseline.Branches))
	for _, branch := range baseline.Branches {
		branches[branch.ID] = branch
	}
	for _, branchID := range event.BranchIDs {
		if branch, ok := branches[branchID]; ok && branch.Kind == model.BaselineBranchCPU {
			return model.BaselineBranchCPU
		}
	}
	if len(event.BranchIDs) > 0 {
		if branch, ok := branches[event.BranchIDs[0]]; ok {
			return branch.Kind
		}
	}
	return "unknown"
}

func eventSupportKeys(
	batches []Batch,
	event model.BaselineEvent,
	latestTime time.Time,
) []string {
	end := latestTime.UTC()
	if event.RecoveredAt != nil {
		end = event.RecoveredAt.UTC()
	}
	keys := make([]string, 0)
	for _, batch := range batches {
		collectedAt := batch.CollectedAt.UTC()
		if collectedAt.Before(event.StartedAt.UTC()) || collectedAt.After(end.UTC()) {
			continue
		}
		keys = append(keys, fmt.Sprintf("%s:%d", batch.CaptureGeneration, batch.Sequence))
	}
	return uniqueStrings(keys)
}

type eventIdentityCandidate struct {
	baselineID string
	state      string
	symptom    string
	startedAt  time.Time
	confirmed  time.Time
	recovered  *time.Time
	support    []string
}

type eventMatchScore struct {
	shared    int
	overlapNS int64
	exact     bool
}

func assignEventIDs(
	instanceID string,
	previous []PreviousEvent,
	candidates []eventIdentityCandidate,
	latestTime time.Time,
) (map[string]string, map[string]bool) {
	ids := make(map[string]string, len(candidates))
	matched := make(map[string]bool, len(candidates))
	usedPrior := make(map[int]bool, len(previous))
	usedIDs := make(map[string]bool, len(candidates)+len(previous))
	for _, prior := range previous {
		usedIDs[prior.ID] = true
	}
	for _, candidate := range candidates {
		bestIndex := -1
		var bestScore eventMatchScore
		candidateEnd := latestTime
		if candidate.recovered != nil {
			candidateEnd = candidate.recovered.UTC()
		}
		for index, prior := range previous {
			if usedPrior[index] || prior.ID == "" {
				continue
			}
			priorEnd := latestTime
			if prior.RecoveredAt != nil {
				priorEnd = prior.RecoveredAt.UTC()
			}
			score := eventMatchScore{
				shared:    sharedStringCount(candidate.support, prior.SupportKeys),
				overlapNS: intervalOverlapNS(candidate.startedAt, candidateEnd, prior.StartedAt.UTC(), priorEnd),
				exact: candidate.startedAt.Equal(prior.StartedAt.UTC()) &&
					candidate.confirmed.Equal(prior.ConfirmedAt.UTC()),
			}
			if score.shared == 0 && score.overlapNS == 0 && !score.exact {
				continue
			}
			if bestIndex == -1 || betterEventMatch(score, bestScore) {
				bestIndex = index
				bestScore = score
			}
		}
		if bestIndex >= 0 {
			usedPrior[bestIndex] = true
			ids[candidate.baselineID] = previous[bestIndex].ID
			matched[candidate.baselineID] = true
			continue
		}
		seedKey := candidate.startedAt.UTC().Format(time.RFC3339Nano)
		if len(candidate.support) > 0 {
			seedKey = candidate.support[0]
		}
		id := stableIdentifier(
			"evt",
			instanceID,
			candidate.symptom,
			seedKey,
			candidate.baselineID,
		)
		if usedIDs[id] {
			id = stableIdentifier(
				"evt",
				instanceID,
				candidate.symptom,
				seedKey,
				candidate.baselineID,
				"collision",
			)
		}
		usedIDs[id] = true
		ids[candidate.baselineID] = id
	}
	return ids, matched
}

func sharedStringCount(left, right []string) int {
	if len(left) == 0 || len(right) == 0 {
		return 0
	}
	set := make(map[string]struct{}, len(right))
	for _, value := range right {
		set[value] = struct{}{}
	}
	count := 0
	for _, value := range left {
		if _, ok := set[value]; ok {
			count++
		}
	}
	return count
}

func intervalOverlapNS(
	leftStart time.Time,
	leftEnd time.Time,
	rightStart time.Time,
	rightEnd time.Time,
) int64 {
	start := leftStart
	if rightStart.After(start) {
		start = rightStart
	}
	end := leftEnd
	if rightEnd.Before(end) {
		end = rightEnd
	}
	if !end.After(start) {
		return 0
	}
	return end.Sub(start).Nanoseconds()
}

func betterEventMatch(left, right eventMatchScore) bool {
	if left.shared != right.shared {
		return left.shared > right.shared
	}
	if left.overlapNS != right.overlapNS {
		return left.overlapNS > right.overlapNS
	}
	return left.exact && !right.exact
}

func eventGeneration(batches []Batch, startedAt time.Time) string {
	startedAt = startedAt.UTC()
	for _, batch := range batches {
		if batchContainsCapturedAt(batch.Observations, startedAt) {
			return batch.CaptureGeneration
		}
	}
	for _, batch := range batches {
		if !batch.CollectedAt.IsZero() &&
			!batch.CollectedAt.UTC().Before(startedAt) {
			return batch.CaptureGeneration
		}
	}
	return ""
}

func batchContainsCapturedAt(
	observations *protocol.Observations,
	at time.Time,
) bool {
	if observations == nil {
		return false
	}
	if observations.CPU != nil &&
		observations.CPU.CapturedAt.UTC().Equal(at) {
		return true
	}
	if observations.Digest != nil &&
		observations.Digest.CapturedAt.UTC().Equal(at) {
		return true
	}
	if observations.Source != nil &&
		observations.Source.CapturedAt.UTC().Equal(at) {
		return true
	}
	if observations.Signal != nil &&
		observations.Signal.CapturedAt.UTC().Equal(at) {
		return true
	}
	if observations.Attribution != nil {
		round := observations.Attribution
		if round.Pre.CapturedAt.UTC().Equal(at) ||
			round.Activity.CapturedAt.UTC().Equal(at) ||
			round.Post.CapturedAt.UTC().Equal(at) {
			return true
		}
	}
	if observations.Application != nil &&
		observations.Application.AttemptedAt.UTC().Equal(at) {
		return true
	}
	return false
}

func activeEventID(events []Event) *string {
	for index := len(events) - 1; index >= 0; index-- {
		if events[index].State == model.BaselineEventActive {
			value := events[index].ID
			return &value
		}
	}
	return nil
}

func latestEventID(events []Event) *string {
	if len(events) == 0 {
		return nil
	}
	value := events[len(events)-1].ID
	return &value
}

func unconfirmedObservationID(observations []ObservationRecord) *string {
	for index := len(observations) - 1; index >= 0; index-- {
		observation := observations[index]
		if observation.EventID != nil {
			continue
		}
		if observation.State == model.BaselineObservationPending ||
			observation.State == model.BaselineObservationShortPeak {
			value := observation.ID
			return &value
		}
	}
	return nil
}

func missingCPUReading() CPUReading {
	return CPUReading{
		CapacityConfidence: model.CapacityUnknown,
		Quality: model.CPUQuality{
			Status:  model.QualityUnavailable,
			Flags:   []string{},
			Missing: []string{"cpu_observation_missing"},
		},
		Missing: []string{"cpu_observation_missing"},
	}
}

func emptyEvidence() model.DiagnosisEvidenceSet {
	return model.DiagnosisEvidenceSet{
		Facts:           []model.DiagnosisEvidenceItem{},
		Inferences:      []model.DiagnosisEvidenceItem{},
		Counterevidence: []model.DiagnosisEvidenceItem{},
		Missing:         []string{},
	}
}

func emptyUnknowns() model.ReportUnknowns {
	return model.ReportUnknowns{
		NotProvidedStreams:   []string{},
		RankingCandidates:    []model.ReportUnknownRankingCandidate{},
		DiagnosisAssessments: []model.DiagnosisAssessment{},
	}
}

func lifecycleStreamGeneration(instanceID string) string {
	return stableIdentifier("lifecycle", instanceID)
}

func stableIdentifier(prefix string, parts ...string) string {
	hash := sha256.New()
	for _, part := range parts {
		_, _ = hash.Write([]byte(part))
		_, _ = hash.Write([]byte{0})
	}
	sum := hash.Sum(nil)
	return prefix + "-" + hex.EncodeToString(sum[:8])
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	output := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		output = append(output, value)
	}
	return output
}

func uniqueSorted(values []string) []string {
	output := uniqueStrings(values)
	sort.Strings(output)
	return output
}

func cloneFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneInt(value *int) *int {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneTimePointer(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := value.UTC()
	return &copyValue
}
