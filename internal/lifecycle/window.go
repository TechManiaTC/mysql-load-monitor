package lifecycle

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
)

const eventWindowRetainedDuration = 5 * time.Minute

const (
	eventWindowFullResolutionLimit = 30 * time.Minute
	eventWindowRawEdgeDuration     = 5 * time.Minute
	eventWindowMaxMiddleBuckets    = 240
	eventWindowMinBucketDuration   = 15 * time.Second
)

func buildEventWindows(
	events []Event,
	observations []ObservationRecord,
	timeline []model.BaselineTimelineEntry,
	baseline model.BaselineReplayReport,
	targetDatabase string,
	analysis applicationAnalysis,
	streams normalizedStreams,
	batches []Batch,
	streamGeneration string,
	epochReasons map[int][]string,
	epochGenerations map[int]string,
) []model.EventWindow {
	if len(events) == 0 {
		return []model.EventWindow{}
	}
	observationByID := make(map[string]ObservationRecord, len(observations))
	for _, observation := range observations {
		observationByID[observation.ID] = observation
	}
	cpuSegmentation := buildCPUSegments(
		streams.CPU,
		streams.CPUOrigins,
		epochReasons,
	)
	latestCollectedAt := batches[len(batches)-1].CollectedAt.UTC()
	windows := make([]model.EventWindow, 0, len(events))
	for _, event := range events {
		observationGaps := []model.BaselineSceneGap{}
		window := model.EventWindow{
			SchemaVersion: model.EventWindowSchemaVersion,
			RuleVersion:   model.EventWindowRuleVersion,
			GeneratedAt:   latestCollectedAt,
			AsOf:          latestCollectedAt,
			Time: model.EventWindowTime{
				WallClock:            "utc",
				MonotonicClock:       "host_monotonic",
				TimestampUnit:        "nanosecond",
				TimestampPrecisionNS: 1,
			},
			Event: model.EventWindowEvent{
				ID:                event.ID,
				InstanceID:        event.InstanceID,
				State:             event.State,
				Symptom:           event.Symptom,
				CaptureGeneration: event.CaptureGeneration,
				ObservationID:     event.ObservationID,
				SceneID:           event.SceneID,
				StartedAt:         event.StartedAt.UTC(),
				ConfirmedAt:       event.ConfirmedAt.UTC(),
				RecoveredAt:       cloneTimePointer(event.RecoveredAt),
				Branches:          windowEventBranches(event.Branches),
				Lock:              selectedEventLockSnapshot(event),
			},
			Quality: model.EventWindowQuality{
				Status:  model.QualityOK,
				Flags:   []string{},
				Missing: []string{},
			},
			Gaps:                  []model.EventWindowGap{},
			Tracks:                []model.EventWindowTrack{},
			Sampling:              []model.BaselineSamplingSegment{},
			Timeline:              []model.BaselineTimelineEntry{},
			SceneGaps:             []model.BaselineSceneGap{},
			AttributionExecutions: []model.ExecutionAttributionReport{},
			Joint:                 cloneJointAssessment(event.History.Joint),
		}
		sustainedEnd := latestCollectedAt
		if sustainedEnd.Before(event.StartedAt.UTC()) {
			sustainedEnd = event.StartedAt.UTC()
		}
		if event.RecoveredAt != nil {
			sustainedEnd = event.RecoveredAt.UTC()
		}
		preStart := event.StartedAt.UTC().Add(-eventWindowRetainedDuration)
		preEnd := event.StartedAt.UTC()
		if observation, ok := observationByID[event.ObservationID]; ok {
			if !observation.PreWindowStart.IsZero() {
				preStart = observation.PreWindowStart.UTC()
				preEnd = observation.PreWindowEnd.UTC()
			}
			observationGaps = append(observationGaps, observation.Gaps...)
		}
		windowEnd := sustainedEnd
		var postStart, postEnd *time.Time
		if event.RecoveredAt != nil {
			start := event.RecoveredAt.UTC()
			end := start.Add(eventWindowRetainedDuration)
			postStart = &start
			postEnd = &end
			windowEnd = end
		}
		postWindowPending := event.RecoveredAt != nil &&
			latestCollectedAt.Before(windowEnd)
		window.Bounds = model.EventWindowBounds{
			PreWindowStart:  preStart,
			PreWindowEnd:    preEnd,
			SustainedStart:  event.StartedAt.UTC(),
			SustainedEnd:    sustainedEnd,
			PostWindowStart: postStart,
			PostWindowEnd:   postEnd,
			WindowStart:     preStart,
			WindowEnd:       windowEnd,
		}
		defaultResolution := windowMiddleBucketDuration(window.Bounds, 0)
		if defaultResolution <= 0 {
			defaultResolution = time.Second
		}
		window.Policy = model.EventWindowPolicy{
			RetainedDurationNS:    int64(eventWindowRetainedDuration),
			FullResolutionLimitNS: int64(eventWindowFullResolutionLimit),
			RawEdgeDurationNS:     int64(eventWindowRawEdgeDuration),
			DefaultResolutionNS:   int64(defaultResolution),
			MaxMiddleBuckets:      eventWindowMaxMiddleBuckets,
		}
		window.Query = model.EventWindowQuery{
			InstanceID:            event.InstanceID,
			From:                  preStart,
			To:                    windowEnd,
			EffectiveResolutionNS: int64(defaultResolution),
		}
		window.SceneGaps = filterSceneGaps(
			observationGaps,
			preStart,
			windowEnd,
		)
		cpuTrack, capacityTrack := buildCPUTracks(
			window.Bounds,
			baseline.CPUIntervals,
			streams.CPU,
			cpuSegmentation,
			postWindowPending,
		)
		workloadTrack := buildWorkloadTrack(
			window.Bounds,
			baseline.TemplateWindows,
			streams.Digest,
			streams.DigestOrigins,
			epochReasons,
			postWindowPending,
		)
		attributionTrack, activityTrack, attributionExecutions := buildAttributionTracks(
			window.Bounds,
			event.InstanceID,
			streamGeneration,
			streams.Attribution,
			streams.AttributionOrigins,
			epochReasons,
			epochGenerations,
			postWindowPending,
		)
		waitTrack, signalTrack := buildSignalTracks(
			window.Bounds,
			baseline.SignalSnapshots,
			streams.Signal,
			streams.SignalOrigins,
			epochReasons,
			postWindowPending,
		)
		window.Tracks = append(
			window.Tracks,
			cpuTrack,
			capacityTrack,
			attributionTrack,
			workloadTrack,
			activityTrack,
			waitTrack,
			signalTrack,
		)
		if len(analysis.Samples) > 0 {
			window.Tracks = append(
				window.Tracks,
				buildApplicationTracks(
					window.Bounds,
					event,
					targetDatabase,
					analysis,
					postWindowPending,
				)...,
			)
		}
		availableStart, availableEnd := windowTrackAvailability(window.Tracks)
		window.Bounds.AvailableStart = availableStart
		window.Bounds.AvailableEnd = availableEnd
		window.Bounds.PostWindowPending = postWindowPending
		window.AttributionExecutions = append(
			window.AttributionExecutions,
			attributionExecutions...,
		)
		window.Sampling = filterWindowSampling(
			baseline.Sampling.Segments,
			preStart,
			windowEnd,
		)
		window.Timeline = filterWindowTimeline(
			windowEventTimeline(timeline, event),
			preStart,
			windowEnd,
		)
		for index := range window.Tracks {
			window.Tracks[index] = downsampleWindowTrack(
				window.Tracks[index],
				window.Bounds,
				0,
			)
			mergeWindowTrackQuality(&window.Quality, window.Tracks[index].Quality)
			for _, sample := range window.Tracks[index].Samples {
				if sample.Downsampled {
					window.Downsampled = true
					break
				}
			}
		}
		window.Gaps = collectWindowGaps(window.Tracks)
		finalizeWindowAvailability(&window)
		windows = append(windows, window)
	}
	return windows
}

func windowEventBranches(branches []Branch) []model.EventWindowBranch {
	result := make([]model.EventWindowBranch, 0, len(branches))
	for _, branch := range branches {
		result = append(result, model.EventWindowBranch{
			ID:            branch.ID,
			Kind:          branch.Kind,
			Status:        branch.Status,
			ObservationID: branch.ObservationID,
			StartedAt:     branch.StartedAt.UTC(),
			ConfirmedAt:   cloneTimePointer(branch.ConfirmedAt),
			EndedAt:       cloneTimePointer(branch.EndedAt),
			RecoveredAt:   cloneTimePointer(branch.RecoveredAt),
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

func selectedEventLockSnapshot(event Event) *model.SignalLockSnapshot {
	if event.History.Lock == nil {
		return nil
	}
	return cloneSignalLockSnapshot(event.History.Lock.Selected)
}

func windowEventTimeline(
	entries []model.BaselineTimelineEntry,
	event Event,
) []model.BaselineTimelineEntry {
	result := []model.BaselineTimelineEntry{}
	for _, entry := range entries {
		if entry.EventID != "" {
			if entry.EventID == event.ID {
				result = append(result, entry)
			}
			continue
		}
		if entry.ObservationID != "" &&
			entry.ObservationID != event.ObservationID {
			continue
		}
		if entry.SceneID != "" && entry.SceneID != event.SceneID {
			continue
		}
		result = append(result, entry)
	}
	return result
}

func windowTrackAvailability(
	tracks []model.EventWindowTrack,
) (*time.Time, *time.Time) {
	var start, end *time.Time
	for _, track := range tracks {
		for _, sample := range track.Samples {
			sampleStart := sample.CapturedAt.UTC()
			if sample.StartAt != nil {
				sampleStart = sample.StartAt.UTC()
			}
			sampleEnd := sample.CapturedAt.UTC()
			if sample.EndAt != nil {
				sampleEnd = sample.EndAt.UTC()
			}
			if start == nil || sampleStart.Before(*start) {
				value := sampleStart
				start = &value
			}
			if end == nil || sampleEnd.After(*end) {
				value := sampleEnd
				end = &value
			}
		}
	}
	return start, end
}

func finalizeWindowAvailability(window *model.EventWindow) {
	window.Quality = model.EventWindowQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
	hasSamples := false
	for index := range window.Tracks {
		track := &window.Tracks[index]
		if track.State == "" {
			if len(track.Samples) > 0 {
				track.State = model.EventWindowStateAvailable
			} else {
				track.State = model.EventWindowStateUnavailable
			}
		}
		if track.State == model.EventWindowStateAvailable ||
			len(track.Samples) > 0 ||
			track.Pagination.TotalSamples > 0 {
			hasSamples = true
		}
		mergeWindowTrackQuality(&window.Quality, track.Quality)
	}
	switch {
	case !hasSamples:
		window.State = model.EventWindowStateUnavailable
		if window.Quality.Status == model.QualityOK {
			window.Quality.Status = model.QualityUnavailable
		}
	case window.Quality.Status == model.QualityOK:
		window.State = model.EventWindowStateAvailable
	default:
		window.State = model.EventWindowStatePartial
	}
}

func buildCPUTracks(
	bounds model.EventWindowBounds,
	intervals []model.BaselineCPUInterval,
	samples []model.CPUSample,
	segmentation cpuSegmentation,
	postWindowPending bool,
) (
	model.EventWindowTrack,
	model.EventWindowTrack,
) {
	cpu := model.EventWindowTrack{
		Key:   model.WindowTrackResourceCPU,
		Label: "CPU 使用量",
		Units: map[string]string{
			"mysql_cores":         "cores",
			"host_busy_cores":     "cores",
			"other_process_cores": "cores",
			"logical_cpus":        "count",
		},
		Quality: model.EventWindowQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Gaps:     []model.EventWindowGap{},
		Segments: clipWindowSegments(segmentation.Segments, bounds),
		Samples:  []model.EventWindowSample{},
	}
	capacity := model.EventWindowTrack{
		Key:   model.WindowTrackResourceCapacity,
		Label: "CPU 容量与限流",
		Units: map[string]string{
			"effective_cores":         "cores",
			"mysql_utilization":       "ratio",
			"affinity_cpus":           "count",
			"cpuset_cpus":             "count",
			"quota_cores":             "cores",
			"throttled_periods_delta": "periods",
			"throttled_time_ns_delta": "nanoseconds",
		},
		Quality: model.EventWindowQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Gaps:     []model.EventWindowGap{},
		Segments: clipWindowSegments(segmentation.Segments, bounds),
		Samples:  []model.EventWindowSample{},
	}
	for _, item := range intervals {
		index, indexed := segmentation.IndexBySequence[item.CPU.Sequence]
		if !indexed || index <= 0 {
			continue
		}
		segmentID := segmentation.ByIndex[index]
		if segmentID == "" || segmentation.ByIndex[index-1] != segmentID {
			continue
		}
		if hasWindowDiffBreakFlag(item.CPU.Quality.Flags) {
			continue
		}
		interval := item.CPU
		if interval.StartAt.Before(bounds.WindowStart) ||
			interval.EndAt.After(bounds.WindowEnd) ||
			interval.EndAt.Before(interval.StartAt) {
			continue
		}
		capturedAt := interval.EndAt.UTC()
		startAt := interval.StartAt.UTC()
		startMonotonicNS := samples[index-1].MonotonicNS
		endMonotonicNS := samples[index].MonotonicNS
		values := map[string]float64{}
		if interval.MySQL.Cores != nil {
			values["mysql_cores"] = *interval.MySQL.Cores
		}
		if interval.Host.BusyCores != nil {
			values["host_busy_cores"] = *interval.Host.BusyCores
		}
		if interval.Host.OtherProcessCores != nil {
			values["other_process_cores"] = *interval.Host.OtherProcessCores
		}
		if interval.Host.LogicalCPUs != nil {
			values["logical_cpus"] = float64(*interval.Host.LogicalCPUs)
		}
		detail, _ := json.Marshal(interval)
		sample := model.EventWindowSample{
			ID:               "cpu:" + item.ID,
			CapturedAt:       capturedAt,
			MonotonicNS:      endMonotonicNS,
			StartAt:          &startAt,
			EndAt:            &capturedAt,
			StartMonotonicNS: cloneInt64(&startMonotonicNS),
			EndMonotonicNS:   cloneInt64(&endMonotonicNS),
			Provenance:       model.WindowProvenanceWindowStatistic,
			Source:           "replay_baseline",
			Aggregation:      model.WindowAggregationNone,
			RawSampleCount:   1,
			SegmentID:        segmentID,
			Values:           values,
			Quality:          eventWindowQualityFromCPU(interval.Quality),
			Missing:          append([]string{}, interval.Quality.Missing...),
			Details:          detail,
		}
		cpu.Samples = append(cpu.Samples, sample)
		mergeWindowSampleQuality(&cpu.Quality, sample.Quality)

		capacityValues := map[string]float64{}
		if interval.Capacity.EffectiveCores != nil {
			capacityValues["effective_cores"] = *interval.Capacity.EffectiveCores
		}
		if interval.Capacity.MySQLUtilization != nil {
			capacityValues["mysql_utilization"] = *interval.Capacity.MySQLUtilization
		}
		if interval.Capacity.AffinityCPUs != nil {
			capacityValues["affinity_cpus"] = float64(*interval.Capacity.AffinityCPUs)
		}
		if interval.Capacity.CPUSetCPUs != nil {
			capacityValues["cpuset_cpus"] = float64(*interval.Capacity.CPUSetCPUs)
		}
		if interval.Capacity.QuotaCores != nil {
			capacityValues["quota_cores"] = *interval.Capacity.QuotaCores
		}
		if interval.Throttling.ThrottledPeriodsDelta != nil {
			capacityValues["throttled_periods_delta"] = float64(*interval.Throttling.ThrottledPeriodsDelta)
		}
		if interval.Throttling.ThrottledTimeNSDelta != nil {
			capacityValues["throttled_time_ns_delta"] = float64(*interval.Throttling.ThrottledTimeNSDelta)
		}
		capacityDetails, _ := json.Marshal(struct {
			Capacity   model.CapacityResult   `json:"capacity"`
			Throttling model.ThrottlingResult `json:"throttling"`
		}{
			Capacity:   interval.Capacity,
			Throttling: interval.Throttling,
		})
		capacitySample := model.EventWindowSample{
			ID:               "capacity:" + item.ID,
			CapturedAt:       capturedAt,
			MonotonicNS:      endMonotonicNS,
			StartAt:          &startAt,
			EndAt:            &capturedAt,
			StartMonotonicNS: cloneInt64(&startMonotonicNS),
			EndMonotonicNS:   cloneInt64(&endMonotonicNS),
			Provenance:       model.WindowProvenanceWindowStatistic,
			Source:           "replay_baseline",
			Aggregation:      model.WindowAggregationNone,
			RawSampleCount:   1,
			SegmentID:        segmentID,
			Values:           capacityValues,
			Quality:          eventWindowQualityFromCPU(interval.Quality),
			Missing:          append([]string{}, interval.Quality.Missing...),
			Details:          capacityDetails,
		}
		capacity.Samples = append(capacity.Samples, capacitySample)
		mergeWindowSampleQuality(&capacity.Quality, capacitySample.Quality)

	}
	sortWindowSamples(cpu.Samples)
	sortWindowSamples(capacity.Samples)
	addWindowTrackGaps(&cpu, bounds, postWindowPending)
	addWindowTrackGaps(&capacity, bounds, postWindowPending)
	return cpu, capacity
}

type cpuSegmentation struct {
	Segments        []model.EventWindowSegment
	ByIndex         []string
	IndexBySequence map[uint64]int
}

func buildCPUSegments(
	samples []model.CPUSample,
	origins []streamOrigin,
	epochReasons map[int][]string,
) cpuSegmentation {
	builder := newWindowSegmentBuilder("cpu", len(samples), true)
	for index, sample := range samples {
		reasons := []string{}
		if index > 0 && index-1 < len(origins) && index < len(origins) {
			reasons = cpuSegmentBreakReasons(
				samples[index-1],
				sample,
				origins[index-1],
				origins[index],
				epochReasons,
			)
		}
		builder.Add(
			index,
			sample.CapturedAt,
			sample.MonotonicNS,
			sample.Sequence,
			reasons,
		)
	}
	built := builder.Build()
	return cpuSegmentation{
		Segments:        built.Segments,
		ByIndex:         built.ByIndex,
		IndexBySequence: built.IndexBySequence,
	}
}

func cpuSegmentBreakReasons(
	previous model.CPUSample,
	current model.CPUSample,
	previousOrigin streamOrigin,
	currentOrigin streamOrigin,
	epochReasons map[int][]string,
) []string {
	reasons := []string{}
	if previousOrigin.GapEpoch != currentOrigin.GapEpoch {
		values := epochReasons[currentOrigin.GapEpoch]
		if len(values) == 0 {
			values = []string{model.FlagSamplingGap}
		}
		reasons = append(reasons, values...)
	}
	reasons = append(reasons, current.Quality.Flags...)
	if current.MonotonicNS <= previous.MonotonicNS {
		reasons = append(reasons, model.FlagMonotonicRegression)
	} else if current.MonotonicNS-previous.MonotonicNS > int64(2*time.Second) {
		reasons = append(reasons, model.FlagSamplingGap)
	}
	if !sameStringPointer(previous.Host.BootID, current.Host.BootID) {
		reasons = append(reasons, model.FlagBootGenerationChanged)
	}
	if previous.Host.ClockTicksPerSecond != nil &&
		current.Host.ClockTicksPerSecond != nil &&
		*previous.Host.ClockTicksPerSecond != *current.Host.ClockTicksPerSecond {
		reasons = append(reasons, model.FlagClockTickChanged)
	}
	if previous.Target.PID != current.Target.PID ||
		!sameUint64Pointer(
			previous.Target.StartTimeTicks,
			current.Target.StartTimeTicks,
		) {
		reasons = append(reasons, model.FlagProcessRestarted)
	}
	if previous.Target.CPUTicks != nil &&
		current.Target.CPUTicks != nil &&
		*current.Target.CPUTicks < *previous.Target.CPUTicks {
		reasons = append(reasons, model.FlagProcessCounterRegression)
	}
	if previous.Host.BusyTicks != nil &&
		current.Host.BusyTicks != nil &&
		*current.Host.BusyTicks < *previous.Host.BusyTicks {
		reasons = append(reasons, model.FlagHostCounterRegression)
	}
	if (previous.Capacity.ThrottledPeriods != nil &&
		current.Capacity.ThrottledPeriods != nil &&
		*current.Capacity.ThrottledPeriods <
			*previous.Capacity.ThrottledPeriods) ||
		(previous.Capacity.ThrottledTimeNS != nil &&
			current.Capacity.ThrottledTimeNS != nil &&
			*current.Capacity.ThrottledTimeNS <
				*previous.Capacity.ThrottledTimeNS) {
		reasons = append(reasons, model.FlagThrottlingCounterRegression)
	}
	return uniqueWindowBreakReasons(reasons)
}

func uniqueWindowBreakReasons(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range uniqueSorted(values) {
		switch value {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagBootGenerationChanged,
			model.FlagProcessCounterRegression,
			model.FlagHostCounterRegression,
			model.FlagThrottlingCounterRegression,
			model.FlagServerGenerationChanged,
			model.FlagConnectionRefusalRegression,
			model.FlagInnodbIOCounterRegression,
			model.FlagClockTickChanged,
			model.DigestFlagCounterRegression,
			model.DigestFlagIncompleteSnapshot,
			model.DigestFlagGapClueCounterRegression,
			model.DigestReasonServerGenerationUnavailable,
			model.AttributionFlagThreadIdentityChanged,
			model.AttributionFlagThreadCounterRegression,
			"capture_generation_changed",
			"collection_failed",
			"database_disconnected",
			"clock_uncertain":
			result = append(result, value)
		}
	}
	return result
}

func hasWindowDiffBreakFlag(flags []string) bool {
	for _, flag := range flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagBootGenerationChanged,
			model.FlagProcessCounterRegression,
			model.FlagHostCounterRegression,
			model.FlagThrottlingCounterRegression,
			model.FlagServerGenerationChanged,
			model.FlagConnectionRefusalRegression,
			model.FlagInnodbIOCounterRegression:
			return true
		}
	}
	return false
}

func sameStringPointer(left, right *string) bool {
	if left == nil || right == nil {
		return true
	}
	return *left == *right
}

func sameUint64Pointer(left, right *uint64) bool {
	if left == nil || right == nil {
		return true
	}
	return *left == *right
}

func clipWindowSegments(
	segments []model.EventWindowSegment,
	bounds model.EventWindowBounds,
) []model.EventWindowSegment {
	result := make([]model.EventWindowSegment, 0, len(segments))
	for _, segment := range segments {
		if segment.EndAt.Before(bounds.WindowStart) ||
			segment.StartAt.After(bounds.WindowEnd) {
			continue
		}
		copyValue := segment
		copyValue.BreakReasons = append([]string{}, segment.BreakReasons...)
		result = append(result, copyValue)
	}
	return result
}

func addWindowTrackGaps(
	track *model.EventWindowTrack,
	bounds model.EventWindowBounds,
	postWindowPending bool,
) {
	for index := 1; index < len(track.Segments); index++ {
		previous := track.Segments[index-1]
		current := track.Segments[index]
		if current.BreakReasons == nil {
			continue
		}
		for _, reason := range current.BreakReasons {
			appendWindowGap(
				&track.Gaps,
				track.Key,
				"continuity",
				previous.EndAt,
				current.StartAt,
				&previous.EndMonotonicNS,
				&current.StartMonotonicNS,
				reason,
			)
			markWindowTrackPartial(&track.Quality, reason)
		}
	}
	if len(track.Samples) == 0 {
		appendWindowGap(
			&track.Gaps,
			track.Key,
			"event_window",
			bounds.WindowStart,
			bounds.WindowEnd,
			nil,
			nil,
			"evidence_unavailable",
		)
		markWindowTrackPartial(&track.Quality, "evidence_unavailable")
		return
	}
	first := track.Samples[0]
	firstStart := first.CapturedAt.UTC()
	if first.StartAt != nil {
		firstStart = first.StartAt.UTC()
	}
	if firstStart.After(bounds.WindowStart) {
		appendWindowGap(
			&track.Gaps,
			track.Key,
			"event_window",
			bounds.WindowStart,
			firstStart,
			nil,
			first.StartMonotonicNS,
			"window_start_truncated",
		)
		markWindowTrackPartial(&track.Quality, "window_start_truncated")
	}
	last := track.Samples[len(track.Samples)-1]
	lastEnd := last.CapturedAt.UTC()
	if last.EndAt != nil {
		lastEnd = last.EndAt.UTC()
	}
	if lastEnd.Before(bounds.WindowEnd) {
		reason := "window_end_truncated"
		if postWindowPending {
			reason = "post_window_pending"
		}
		appendWindowGap(
			&track.Gaps,
			track.Key,
			"event_window",
			lastEnd,
			bounds.WindowEnd,
			last.EndMonotonicNS,
			nil,
			reason,
		)
		markWindowTrackPartial(&track.Quality, reason)
	}
}

func appendWindowGap(
	target *[]model.EventWindowGap,
	track string,
	source string,
	startAt time.Time,
	endAt time.Time,
	startMono *int64,
	endMono *int64,
	reason string,
) {
	if endAt.Before(startAt) {
		endAt = startAt
	}
	for _, existing := range *target {
		if existing.Track == track &&
			existing.Source == source &&
			existing.StartAt.Equal(startAt) &&
			existing.EndAt.Equal(endAt) &&
			existing.Reason == reason {
			return
		}
	}
	*target = append(*target, model.EventWindowGap{
		Track:            track,
		Source:           source,
		StartAt:          startAt.UTC(),
		EndAt:            endAt.UTC(),
		StartMonotonicNS: cloneInt64(startMono),
		EndMonotonicNS:   cloneInt64(endMono),
		Reason:           reason,
	})
}

func markWindowTrackPartial(quality *model.EventWindowQuality, reason string) {
	if quality.Status == model.QualityOK {
		quality.Status = model.QualityPartial
	}
	quality.Flags = uniqueSorted(append(quality.Flags, reason))
}

func collectWindowGaps(tracks []model.EventWindowTrack) []model.EventWindowGap {
	result := []model.EventWindowGap{}
	for _, track := range tracks {
		for _, gap := range track.Gaps {
			appendWindowGap(
				&result,
				gap.Track,
				gap.Source,
				gap.StartAt,
				gap.EndAt,
				gap.StartMonotonicNS,
				gap.EndMonotonicNS,
				gap.Reason,
			)
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		if !result[i].StartAt.Equal(result[j].StartAt) {
			return result[i].StartAt.Before(result[j].StartAt)
		}
		if result[i].Track != result[j].Track {
			return result[i].Track < result[j].Track
		}
		return result[i].Reason < result[j].Reason
	})
	return result
}

func eventWindowQualityFromCPU(value model.CPUQuality) model.EventWindowQuality {
	return model.EventWindowQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
	}
}

func mergeWindowTrackQuality(target *model.EventWindowQuality, value model.EventWindowQuality) {
	target.Status = worseWindowQuality(target.Status, value.Status)
	target.Flags = uniqueSorted(append(target.Flags, value.Flags...))
	target.Missing = uniqueSorted(append(target.Missing, value.Missing...))
}

func mergeWindowSampleQuality(target *model.EventWindowQuality, value model.EventWindowQuality) {
	target.Status = worseWindowQuality(target.Status, value.Status)
	target.Flags = uniqueSorted(append(target.Flags, value.Flags...))
	target.Missing = uniqueSorted(append(target.Missing, value.Missing...))
}

func worseWindowQuality(left, right model.QualityStatus) model.QualityStatus {
	rank := func(value model.QualityStatus) int {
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
	if rank(right) > rank(left) {
		return right
	}
	return left
}

func sortWindowSamples(samples []model.EventWindowSample) {
	sort.SliceStable(samples, func(i, j int) bool {
		if !samples[i].CapturedAt.Equal(samples[j].CapturedAt) {
			return samples[i].CapturedAt.Before(samples[j].CapturedAt)
		}
		if samples[i].MonotonicNS != samples[j].MonotonicNS {
			return samples[i].MonotonicNS < samples[j].MonotonicNS
		}
		return samples[i].ID < samples[j].ID
	})
}

type windowBucketKey struct {
	segment string
	series  string
	bucket  int64
}

func downsampleWindowTrack(
	track model.EventWindowTrack,
	bounds model.EventWindowBounds,
	requestedResolution time.Duration,
) model.EventWindowTrack {
	if len(track.Samples) == 0 {
		return track
	}
	markWindowTrackLandmarks(&track, bounds)
	bucketDuration := windowMiddleBucketDuration(bounds, requestedResolution)
	if bucketDuration <= 0 {
		return track
	}
	middleStart := bounds.SustainedStart.Add(eventWindowRawEdgeDuration)
	middleEnd := bounds.SustainedEnd.Add(-eventWindowRawEdgeDuration)
	if !middleEnd.After(middleStart) {
		return track
	}
	rawSamples := make([]model.EventWindowSample, 0, len(track.Samples))
	groups := make(map[windowBucketKey][]model.EventWindowSample)
	for _, sample := range track.Samples {
		startAt := sample.CapturedAt
		if sample.StartAt != nil {
			startAt = sample.StartAt.UTC()
		}
		endAt := sample.CapturedAt
		if sample.EndAt != nil {
			endAt = sample.EndAt.UTC()
		}
		inMiddle := !startAt.Before(middleStart) && !endAt.After(middleEnd)
		if !inMiddle || len(sample.LandmarkReasons) > 0 {
			rawSamples = append(rawSamples, sample)
			continue
		}
		bucket := int64(bucketDuration)
		offset := startAt.Sub(middleStart).Nanoseconds()
		if offset < 0 {
			rawSamples = append(rawSamples, sample)
			continue
		}
		key := windowBucketKey{
			segment: sample.SegmentID,
			series:  windowSeriesKey(sample),
			bucket:  offset / bucket,
		}
		groups[key] = append(groups[key], sample)
	}
	for key, samples := range groups {
		if len(samples) == 1 {
			rawSamples = append(rawSamples, samples[0])
			continue
		}
		rawSamples = append(
			rawSamples,
			windowBucketSample(track.Key, key, samples),
		)
	}
	sortWindowSamples(rawSamples)
	track.Samples = rawSamples
	return track
}

func windowMiddleBucketDuration(
	bounds model.EventWindowBounds,
	requestedResolution time.Duration,
) time.Duration {
	middleStart := bounds.SustainedStart.Add(eventWindowRawEdgeDuration)
	middleEnd := bounds.SustainedEnd.Add(-eventWindowRawEdgeDuration)
	middleDuration := middleEnd.Sub(middleStart)
	if middleDuration <= 0 {
		return 0
	}
	if bounds.SustainedEnd.Sub(bounds.SustainedStart) <= eventWindowFullResolutionLimit &&
		requestedResolution <= 0 {
		return 0
	}
	duration := requestedResolution
	if duration <= 0 {
		rawBucketSeconds := math.Ceil(
			middleDuration.Seconds() / float64(eventWindowMaxMiddleBuckets),
		)
		duration = time.Duration(rawBucketSeconds) * time.Second
		if duration < eventWindowMinBucketDuration {
			duration = eventWindowMinBucketDuration
		}
	}
	return duration
}

func windowSeriesKey(sample model.EventWindowSample) string {
	labels := windowSeriesLabels(sample.Labels)
	if len(labels) == 0 {
		return ""
	}
	encoded, _ := json.Marshal(labels)
	return string(encoded)
}

func windowSeriesLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	selected := map[string]string{}
	for _, key := range []string{
		"series",
		"scope",
		"database",
		"digest",
		"template_status",
		"change_status",
		"connection_refusal_state",
	} {
		if value, ok := labels[key]; ok && value != "" {
			selected[key] = value
		}
	}
	if len(selected) == 0 {
		return nil
	}
	return selected
}

func windowBucketSample(
	trackKey string,
	key windowBucketKey,
	samples []model.EventWindowSample,
) model.EventWindowSample {
	first := samples[0]
	last := samples[len(samples)-1]
	for _, sample := range samples[1:] {
		if sample.CapturedAt.Before(first.CapturedAt) {
			first = sample
		}
		if sample.CapturedAt.After(last.CapturedAt) {
			last = sample
		}
	}
	result := model.EventWindowSample{
		ID:               fmt.Sprintf("bucket:%s:%s:%d:%s", trackKey, key.segment, key.bucket, key.series),
		CapturedAt:       first.CapturedAt.UTC(),
		MonotonicNS:      first.MonotonicNS,
		StartAt:          first.StartAt,
		EndAt:            last.EndAt,
		StartMonotonicNS: first.StartMonotonicNS,
		EndMonotonicNS:   last.EndMonotonicNS,
		Provenance:       model.WindowProvenanceDownsampledStatistic,
		Source:           first.Source,
		Downsampled:      true,
		Aggregation:      model.WindowAggregationBucketSummary,
		RawSampleCount:   0,
		SegmentID:        first.SegmentID,
		Labels:           windowSeriesLabels(first.Labels),
		Values:           map[string]float64{},
		Summaries:        map[string]model.EventWindowStatistic{},
		Quality: model.EventWindowQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Missing: []string{},
	}
	if result.StartAt == nil {
		start := first.CapturedAt.UTC()
		result.StartAt = &start
	}
	if result.EndAt == nil {
		end := last.CapturedAt.UTC()
		result.EndAt = &end
	}
	startMono := first.MonotonicNS
	endMono := last.MonotonicNS
	if first.StartMonotonicNS != nil {
		startMono = *first.StartMonotonicNS
	}
	if last.EndMonotonicNS != nil {
		endMono = *last.EndMonotonicNS
	}
	result.StartMonotonicNS = &startMono
	result.EndMonotonicNS = &endMono
	type metricAccumulator struct {
		summary  model.EventWindowStatistic
		weight   float64
		weighted float64
	}
	accumulators := make(map[string]*metricAccumulator)
	addValue := func(
		name string,
		minimum float64,
		maximum float64,
		average float64,
		first float64,
		last float64,
		count int,
	) {
		if count <= 0 {
			count = 1
		}
		acc := accumulators[name]
		if acc == nil {
			acc = &metricAccumulator{
				summary: model.EventWindowStatistic{
					Min:   minimum,
					Max:   maximum,
					First: first,
					Last:  last,
					Count: count,
				},
			}
			accumulators[name] = acc
		} else {
			if minimum < acc.summary.Min {
				acc.summary.Min = minimum
			}
			if maximum > acc.summary.Max {
				acc.summary.Max = maximum
			}
			acc.summary.Last = last
			acc.summary.Count += count
		}
		acc.weight += float64(count)
		acc.weighted += average * float64(count)
		acc.summary.Average = acc.weighted / acc.weight
	}
	for _, sample := range samples {
		mergeWindowSampleQuality(&result.Quality, sample.Quality)
		result.Missing = uniqueSorted(append(result.Missing, sample.Missing...))
		rawCount := sample.RawSampleCount
		if rawCount < 1 {
			rawCount = 1
		}
		result.RawSampleCount += rawCount
		handled := make(map[string]struct{}, len(sample.Summaries))
		for name, summary := range sample.Summaries {
			handled[name] = struct{}{}
			addValue(
				name,
				summary.Min,
				summary.Max,
				summary.Average,
				summary.First,
				summary.Last,
				summary.Count,
			)
		}
		for name, value := range sample.Values {
			if _, ok := handled[name]; ok {
				continue
			}
			addValue(name, value, value, value, value, value, 1)
		}
	}
	for name, accumulator := range accumulators {
		summary := accumulator.summary
		result.Summaries[name] = summary
		result.Values[name] = summary.Last
	}
	return result
}

func markWindowTrackLandmarks(
	track *model.EventWindowTrack,
	bounds model.EventWindowBounds,
) {
	if len(track.Samples) == 0 {
		return
	}
	seriesIndices := make(map[string][]int)
	for index, sample := range track.Samples {
		key := windowSeriesKey(sample)
		seriesIndices[key] = append(seriesIndices[key], index)
	}
	seriesKeys := make([]string, 0, len(seriesIndices))
	for key := range seriesIndices {
		seriesKeys = append(seriesKeys, key)
	}
	sort.Strings(seriesKeys)
	for _, seriesKey := range seriesKeys {
		indices := seriesIndices[seriesKey]
		for position := 1; position < len(indices); position++ {
			previousIndex := indices[position-1]
			currentIndex := indices[position]
			previous := track.Samples[previousIndex]
			current := track.Samples[currentIndex]
			if previous.SegmentID != current.SegmentID {
				addWindowLandmark(
					&track.Samples[previousIndex],
					"segment_change",
				)
				addWindowLandmark(
					&track.Samples[currentIndex],
					"segment_change",
				)
			}
			if !sameWindowQuality(previous.Quality, current.Quality) {
				addWindowLandmark(
					&track.Samples[currentIndex],
					"quality_change",
				)
			}
		}
		metricNames := make(map[string]struct{})
		for _, index := range indices {
			for name := range track.Samples[index].Values {
				metricNames[name] = struct{}{}
			}
		}
		names := make([]string, 0, len(metricNames))
		for name := range metricNames {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			peakIndex := -1
			var peakValue float64
			for _, index := range indices {
				value, ok := track.Samples[index].Values[name]
				if !ok {
					continue
				}
				if peakIndex == -1 || value > peakValue {
					peakIndex = index
					peakValue = value
				}
			}
			if peakIndex >= 0 &&
				!track.Samples[peakIndex].CapturedAt.Before(bounds.WindowStart) &&
				!track.Samples[peakIndex].CapturedAt.After(bounds.WindowEnd) {
				addWindowLandmark(&track.Samples[peakIndex], "peak:"+name)
			}

			type changeCandidate struct {
				index int
				delta float64
			}
			candidates := make([]changeCandidate, 0)
			for position := 1; position < len(indices); position++ {
				previousIndex := indices[position-1]
				currentIndex := indices[position]
				if track.Samples[currentIndex].SegmentID !=
					track.Samples[previousIndex].SegmentID ||
					!track.Samples[currentIndex].CapturedAt.After(
						track.Samples[previousIndex].CapturedAt,
					) ||
					track.Samples[currentIndex].CapturedAt.Sub(
						track.Samples[previousIndex].CapturedAt,
					) > eventWindowFullResolutionLimit {
					continue
				}
				previous, previousOK := track.Samples[previousIndex].Values[name]
				current, currentOK := track.Samples[currentIndex].Values[name]
				if !previousOK || !currentOK {
					continue
				}
				candidates = append(candidates, changeCandidate{
					index: currentIndex,
					delta: math.Abs(current - previous),
				})
			}
			sort.SliceStable(candidates, func(i, j int) bool {
				if candidates[i].delta != candidates[j].delta {
					return candidates[i].delta > candidates[j].delta
				}
				return candidates[i].index < candidates[j].index
			})
			for index := 0; index < len(candidates) && index < 2; index++ {
				if candidates[index].delta <= 0 {
					continue
				}
				addWindowLandmark(
					&track.Samples[candidates[index].index],
					"change:"+name,
				)
			}
		}
	}
}

func sameWindowQuality(
	left model.EventWindowQuality,
	right model.EventWindowQuality,
) bool {
	if left.Status != right.Status ||
		len(left.Flags) != len(right.Flags) ||
		len(left.Missing) != len(right.Missing) {
		return false
	}
	for index := range left.Flags {
		if left.Flags[index] != right.Flags[index] {
			return false
		}
	}
	for index := range left.Missing {
		if left.Missing[index] != right.Missing[index] {
			return false
		}
	}
	return true
}

func addWindowLandmark(sample *model.EventWindowSample, reason string) {
	if reason == "" {
		return
	}
	for _, existing := range sample.LandmarkReasons {
		if existing == reason {
			return
		}
	}
	sample.LandmarkReasons = append(sample.LandmarkReasons, reason)
	sort.Strings(sample.LandmarkReasons)
}
