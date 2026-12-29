package lifecycle

import (
	"errors"
	"time"

	"mysql-load-monitor/internal/model"
)

const (
	EventWindowDefaultPageLimit = 2000
	EventWindowMaxPageLimit     = 10000
)

var (
	ErrInvalidEventWindowQuery = errors.New("lifecycle: invalid event window query")
	ErrEventWindowOutOfBounds  = errors.New("lifecycle: event window out of bounds")
)

type EventWindowQueryOptions struct {
	InstanceID   string
	From         *time.Time
	To           *time.Time
	ResolutionNS int64
	Limit        int
	Offset       int
}

func QueryEventWindow(
	window model.EventWindow,
	options EventWindowQueryOptions,
) (model.EventWindow, error) {
	if options.ResolutionNS < 0 || options.Offset < 0 {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	if options.InstanceID != "" &&
		options.InstanceID != window.Event.InstanceID {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	if options.From != nil && options.To != nil &&
		!options.From.Before(*options.To) {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	limit := options.Limit
	if limit <= 0 {
		limit = EventWindowDefaultPageLimit
	}
	if limit > EventWindowMaxPageLimit {
		limit = EventWindowMaxPageLimit
	}
	allowedStart := window.Bounds.WindowStart.UTC()
	allowedEnd := window.Bounds.WindowEnd.UTC()
	from := allowedStart
	if options.From != nil {
		from = options.From.UTC()
	}
	to := allowedEnd
	if options.To != nil {
		to = options.To.UTC()
	}
	if !to.After(allowedStart) || !from.Before(allowedEnd) {
		return model.EventWindow{}, ErrEventWindowOutOfBounds
	}
	if !from.Before(to) {
		return model.EventWindow{}, ErrInvalidEventWindowQuery
	}
	clipped := false
	if from.Before(allowedStart) {
		from = allowedStart
		clipped = true
	}
	if to.After(allowedEnd) {
		to = allowedEnd
		clipped = true
	}
	if !from.Before(to) {
		return model.EventWindow{}, ErrEventWindowOutOfBounds
	}

	storedResolution := window.Query.EffectiveResolutionNS
	if storedResolution <= 0 {
		storedResolution = window.Policy.DefaultResolutionNS
	}
	if storedResolution <= 0 {
		storedResolution = int64(time.Second)
	}
	effectiveResolution := storedResolution
	if options.ResolutionNS > effectiveResolution {
		effectiveResolution = options.ResolutionNS
	}
	result := cloneEventWindow(window)
	result.Query = model.EventWindowQuery{
		InstanceID:            options.InstanceID,
		RequestedFrom:         cloneTimePointer(options.From),
		RequestedTo:           cloneTimePointer(options.To),
		From:                  from,
		To:                    to,
		EffectiveResolutionNS: effectiveResolution,
		Clipped:               clipped,
		Limit:                 limit,
		Offset:                options.Offset,
	}
	if options.InstanceID == "" {
		result.Query.InstanceID = window.Event.InstanceID
	}
	if options.ResolutionNS > 0 {
		value := options.ResolutionNS
		result.Query.RequestedResolutionNS = &value
	}

	result.Sampling = filterWindowSampling(window.Sampling, from, to)
	result.Timeline = filterWindowTimeline(window.Timeline, from, to)
	result.SceneGaps = filterSceneGaps(window.SceneGaps, from, to)
	result.AttributionExecutions = filterWindowExecutions(
		window.AttributionExecutions,
		from,
		to,
	)
	downsampled := false
	for index := range result.Tracks {
		track := result.Tracks[index]
		samples := make([]model.EventWindowSample, 0, len(track.Samples))
		for _, sample := range track.Samples {
			if windowSampleWithin(sample, from, to) {
				samples = append(samples, sample)
			}
		}
		track.Samples = samples
		track.Segments = filterWindowSegments(track.Segments, from, to)
		track.Gaps = filterEventWindowGaps(track.Gaps, from, to)
		if options.ResolutionNS > storedResolution {
			track = downsampleWindowTrackForQuery(
				track,
				result.Bounds,
				from,
				to,
				time.Duration(options.ResolutionNS),
			)
		}
		recomputeWindowTrack(&track, from, to)
		for _, sample := range track.Samples {
			if sample.Downsampled {
				downsampled = true
				break
			}
		}
		applyWindowTrackPagination(&track, limit, options.Offset)
		result.Tracks[index] = track
	}
	result.Gaps = collectWindowGaps(result.Tracks)
	result.Downsampled = downsampled
	finalizeWindowAvailability(&result)
	return result, nil
}

func cloneEventWindow(window model.EventWindow) model.EventWindow {
	result := window
	result.Event.RecoveredAt = cloneTimePointer(window.Event.RecoveredAt)
	result.Event.Lock = cloneSignalLockSnapshot(window.Event.Lock)
	result.Event.Branches = make(
		[]model.EventWindowBranch,
		0,
		len(window.Event.Branches),
	)
	for _, branch := range window.Event.Branches {
		copyBranch := branch
		copyBranch.ConfirmedAt = cloneTimePointer(branch.ConfirmedAt)
		copyBranch.EndedAt = cloneTimePointer(branch.EndedAt)
		copyBranch.RecoveredAt = cloneTimePointer(branch.RecoveredAt)
		copyBranch.Missing = append([]string{}, branch.Missing...)
		copyBranch.Recovery.HealthySince = cloneTimePointer(
			branch.Recovery.HealthySince,
		)
		copyBranch.Recovery.InterruptedAt = cloneTimePointer(
			branch.Recovery.InterruptedAt,
		)
		result.Event.Branches = append(result.Event.Branches, copyBranch)
	}
	result.Query.RequestedFrom = cloneTimePointer(window.Query.RequestedFrom)
	result.Query.RequestedTo = cloneTimePointer(window.Query.RequestedTo)
	result.Query.RequestedResolutionNS = cloneInt64(window.Query.RequestedResolutionNS)
	result.Joint = cloneJointAssessment(window.Joint)
	result.Gaps = append([]model.EventWindowGap{}, window.Gaps...)
	result.Sampling = append(
		[]model.BaselineSamplingSegment{},
		window.Sampling...,
	)
	result.Timeline = append(
		[]model.BaselineTimelineEntry{},
		window.Timeline...,
	)
	result.SceneGaps = append([]model.BaselineSceneGap{}, window.SceneGaps...)
	result.AttributionExecutions = append(
		[]model.ExecutionAttributionReport{},
		window.AttributionExecutions...,
	)
	result.Tracks = make([]model.EventWindowTrack, 0, len(window.Tracks))
	for _, track := range window.Tracks {
		copyTrack := track
		copyTrack.Units = cloneStringMap(track.Units)
		copyTrack.Quality = cloneWindowQuality(track.Quality)
		copyTrack.Gaps = append([]model.EventWindowGap{}, track.Gaps...)
		copyTrack.Segments = cloneWindowSegments(track.Segments)
		copyTrack.Samples = make([]model.EventWindowSample, 0, len(track.Samples))
		for _, sample := range track.Samples {
			copyTrack.Samples = append(
				copyTrack.Samples,
				cloneWindowSample(sample),
			)
		}
		result.Tracks = append(result.Tracks, copyTrack)
	}
	return result
}

func cloneWindowSample(sample model.EventWindowSample) model.EventWindowSample {
	result := sample
	result.StartAt = cloneTimePointer(sample.StartAt)
	result.EndAt = cloneTimePointer(sample.EndAt)
	result.StartMonotonicNS = cloneInt64(sample.StartMonotonicNS)
	result.EndMonotonicNS = cloneInt64(sample.EndMonotonicNS)
	result.Quality = cloneWindowQuality(sample.Quality)
	result.Missing = append([]string{}, sample.Missing...)
	result.Labels = cloneStringMap(sample.Labels)
	result.Values = cloneFloatMap(sample.Values)
	if sample.Summaries != nil {
		result.Summaries = make(map[string]model.EventWindowStatistic, len(sample.Summaries))
		for key, value := range sample.Summaries {
			result.Summaries[key] = value
		}
	}
	result.LandmarkReasons = append(
		[]string{},
		sample.LandmarkReasons...,
	)
	result.Details = append([]byte{}, sample.Details...)
	return result
}

func cloneWindowQuality(value model.EventWindowQuality) model.EventWindowQuality {
	return model.EventWindowQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
	}
}

func cloneWindowSegments(
	segments []model.EventWindowSegment,
) []model.EventWindowSegment {
	result := make([]model.EventWindowSegment, 0, len(segments))
	for _, segment := range segments {
		segment.BreakReasons = append([]string{}, segment.BreakReasons...)
		result = append(result, segment)
	}
	return result
}

func cloneStringMap(value map[string]string) map[string]string {
	if value == nil {
		return nil
	}
	result := make(map[string]string, len(value))
	for key, item := range value {
		result[key] = item
	}
	return result
}

func cloneFloatMap(value map[string]float64) map[string]float64 {
	if value == nil {
		return nil
	}
	result := make(map[string]float64, len(value))
	for key, item := range value {
		result[key] = item
	}
	return result
}

func windowSampleWithin(
	sample model.EventWindowSample,
	from time.Time,
	to time.Time,
) bool {
	startAt := sample.CapturedAt.UTC()
	if sample.StartAt != nil {
		startAt = sample.StartAt.UTC()
	}
	endAt := sample.CapturedAt.UTC()
	if sample.EndAt != nil {
		endAt = sample.EndAt.UTC()
	}
	return !startAt.Before(from) && !endAt.After(to)
}

func filterWindowSegments(
	segments []model.EventWindowSegment,
	from time.Time,
	to time.Time,
) []model.EventWindowSegment {
	result := []model.EventWindowSegment{}
	for _, segment := range segments {
		if segment.EndAt.Before(from) || segment.StartAt.After(to) {
			continue
		}
		copyValue := segment
		copyValue.BreakReasons = append([]string{}, segment.BreakReasons...)
		result = append(result, copyValue)
	}
	return result
}

func filterEventWindowGaps(
	gaps []model.EventWindowGap,
	from time.Time,
	to time.Time,
) []model.EventWindowGap {
	result := []model.EventWindowGap{}
	for _, gap := range gaps {
		if gap.StartAt.Equal(gap.EndAt) {
			if gap.StartAt.Before(from) || gap.StartAt.After(to) {
				continue
			}
		} else if !gap.EndAt.After(from) || !gap.StartAt.Before(to) {
			continue
		}
		copyValue := gap
		if copyValue.StartAt.Before(from) {
			copyValue.StartAt = from
			copyValue.StartMonotonicNS = nil
		}
		if copyValue.EndAt.After(to) {
			copyValue.EndAt = to
			copyValue.EndMonotonicNS = nil
		}
		copyValue.StartMonotonicNS = cloneInt64(copyValue.StartMonotonicNS)
		copyValue.EndMonotonicNS = cloneInt64(copyValue.EndMonotonicNS)
		result = append(result, copyValue)
	}
	return result
}

func filterWindowSampling(
	segments []model.BaselineSamplingSegment,
	from time.Time,
	to time.Time,
) []model.BaselineSamplingSegment {
	result := []model.BaselineSamplingSegment{}
	for _, segment := range segments {
		if segment.StartAt.After(to) {
			continue
		}
		if segment.EndAt != nil && segment.EndAt.Before(from) {
			continue
		}
		copyValue := segment
		copyValue.EndAt = cloneTimePointer(segment.EndAt)
		result = append(result, copyValue)
	}
	return result
}

func filterWindowTimeline(
	entries []model.BaselineTimelineEntry,
	from time.Time,
	to time.Time,
) []model.BaselineTimelineEntry {
	result := []model.BaselineTimelineEntry{}
	for _, entry := range entries {
		at := entry.At.UTC()
		if at.Before(from) || at.After(to) {
			continue
		}
		result = append(result, entry)
	}
	return result
}

func filterSceneGaps(
	gaps []model.BaselineSceneGap,
	from time.Time,
	to time.Time,
) []model.BaselineSceneGap {
	result := []model.BaselineSceneGap{}
	for _, gap := range gaps {
		if gap.StartAt.Equal(gap.EndAt) {
			if gap.StartAt.Before(from) || gap.StartAt.After(to) {
				continue
			}
		} else if !gap.EndAt.After(from) || !gap.StartAt.Before(to) {
			continue
		}
		copyValue := gap
		if copyValue.StartAt.Before(from) {
			copyValue.StartAt = from
		}
		if copyValue.EndAt.After(to) {
			copyValue.EndAt = to
		}
		result = append(result, copyValue)
	}
	return result
}

func filterWindowExecutions(
	executions []model.ExecutionAttributionReport,
	from time.Time,
	to time.Time,
) []model.ExecutionAttributionReport {
	result := []model.ExecutionAttributionReport{}
	for _, execution := range executions {
		if execution.LastObservedAt.Before(from) ||
			execution.FirstObservedAt.After(to) {
			continue
		}
		result = append(result, execution)
	}
	return result
}

func recomputeWindowTrack(
	track *model.EventWindowTrack,
	from time.Time,
	to time.Time,
) {
	track.Quality = model.EventWindowQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
	for _, sample := range track.Samples {
		mergeWindowTrackQuality(&track.Quality, sample.Quality)
	}
	for _, gap := range track.Gaps {
		markWindowTrackPartial(&track.Quality, gap.Reason)
	}
	if len(track.Samples) == 0 && len(track.Gaps) == 0 {
		appendWindowGap(
			&track.Gaps,
			track.Key,
			"event_window",
			from,
			to,
			nil,
			nil,
			"evidence_unavailable",
		)
		markWindowTrackPartial(&track.Quality, "evidence_unavailable")
	}
	if len(track.Samples) == 0 {
		track.State = model.EventWindowStateUnavailable
	} else {
		track.State = model.EventWindowStateAvailable
	}
}

func applyWindowTrackPagination(
	track *model.EventWindowTrack,
	limit int,
	offset int,
) {
	total := len(track.Samples)
	start := offset
	if start > total {
		start = total
	}
	end := start + limit
	if end > total {
		end = total
	}
	if start < 0 {
		start = 0
	}
	if end < start {
		end = start
	}
	track.Samples = track.Samples[start:end]
	hasMore := end < total
	var nextOffset *int
	if hasMore {
		value := end
		nextOffset = &value
	}
	track.Pagination = model.EventWindowPagination{
		Offset:          offset,
		Limit:           limit,
		TotalSamples:    total,
		ReturnedSamples: end - start,
		HasMore:         hasMore,
		NextOffset:      nextOffset,
	}
}

func downsampleWindowTrackForQuery(
	track model.EventWindowTrack,
	bounds model.EventWindowBounds,
	from time.Time,
	to time.Time,
	bucketDuration time.Duration,
) model.EventWindowTrack {
	if len(track.Samples) == 0 || bucketDuration <= 0 || !from.Before(to) {
		return track
	}
	markWindowTrackLandmarks(&track, bounds)
	rawSamples := make([]model.EventWindowSample, 0, len(track.Samples))
	groups := make(map[windowBucketKey][]model.EventWindowSample)
	for _, sample := range track.Samples {
		if len(sample.LandmarkReasons) > 0 {
			rawSamples = append(rawSamples, sample)
			continue
		}
		startAt := sample.CapturedAt.UTC()
		if sample.StartAt != nil {
			startAt = sample.StartAt.UTC()
		}
		offset := startAt.Sub(from)
		if offset < 0 {
			rawSamples = append(rawSamples, sample)
			continue
		}
		key := windowBucketKey{
			segment: sample.SegmentID,
			series:  windowSeriesKey(sample),
			bucket:  offset.Nanoseconds() / int64(bucketDuration),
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
