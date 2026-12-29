package lifecycle

import (
	"sort"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

func buildApplicationTracks(
	bounds model.EventWindowBounds,
	event Event,
	targetDatabase string,
	analysis applicationAnalysis,
	postWindowPending bool,
) []model.EventWindowTrack {
	pool := newWindowTrack(
		model.WindowTrackApplicationPool,
		"应用连接池",
		map[string]string{
			"pool_active":             "connections",
			"pool_idle":               "connections",
			"pool_max":                "connections",
			"pool_pending":            "threads",
			"pool_timeout_total":      "count",
			"pool_timeout_delta":      "count",
			"acquire_count_total":     "count",
			"acquire_average_seconds": "seconds",
			"usage_count_total":       "count",
			"usage_average_seconds":   "seconds",
		},
	)
	request := newWindowTrack(
		model.WindowTrackApplicationRequest,
		"请求线程与 HTTP",
		map[string]string{
			"tomcat_busy_threads":     "threads",
			"tomcat_max_threads":      "threads",
			"tomcat_busy_ratio":       "ratio",
			"http_completed_total":    "count",
			"http_completed_delta":    "count",
			"http_duration_seconds":   "seconds",
			"http_average_latency_ms": "milliseconds",
			"http_error_5xx_total":    "count",
			"http_error_5xx_rate":     "ratio",
		},
	)
	jvm := newWindowTrack(
		model.WindowTrackApplicationJVM,
		"JVM 与应用进程",
		map[string]string{
			"jvm_cpu_usage":              "ratio",
			"jvm_heap_used_bytes":        "bytes",
			"jvm_gc_pause_count_total":   "count",
			"jvm_gc_pause_seconds_total": "seconds",
			"jvm_gc_pause_count_delta":   "count",
			"jvm_gc_pause_seconds_delta": "seconds",
		},
	)
	tracks := []*model.EventWindowTrack{&pool, &request, &jvm}
	points := append([]appSamplePoint{}, analysis.Samples...)
	sort.SliceStable(points, func(i, j int) bool {
		if points[i].MonotonicNS != points[j].MonotonicNS {
			return points[i].MonotonicNS < points[j].MonotonicNS
		}
		return points[i].At.Before(points[j].At)
	})
	segmentation := buildApplicationSegments(points)
	for _, track := range tracks {
		track.Segments = clipWindowSegments(segmentation.Segments, bounds)
	}
	if len(points) == 0 {
		for _, track := range tracks {
			markApplicationTrackUnavailable(
				track,
				bounds,
				model.JointCodeApplicationEvidenceNotProvided,
			)
		}
		return []model.EventWindowTrack{pool, request, jvm}
	}
	previousTimeout := make(map[string]float64)
	var previousGC struct {
		count   float64
		seconds float64
		valid   bool
	}
	lastSegment := ""
	for index := range points {
		point := points[index]
		if point.At.Before(bounds.WindowStart) || point.At.After(bounds.WindowEnd) {
			continue
		}
		segmentID := ""
		if index < len(segmentation.ByIndex) {
			segmentID = segmentation.ByIndex[index]
		}
		if segmentID != lastSegment {
			clear(previousTimeout)
			previousGC.valid = false
			lastSegment = segmentID
		}
		nextAt := bounds.WindowEnd
		if index+1 < len(points) &&
			points[index+1].At.After(point.At) &&
			!points[index+1].At.After(bounds.WindowEnd) {
			nextAt = points[index+1].At
		}
		addPointToPoolTrack(
			&pool,
			event,
			targetDatabase,
			point,
			segmentID,
			nextAt,
			previousTimeout,
		)
		addPointToRequestTrack(
			&request,
			event,
			targetDatabase,
			point,
			segmentID,
			nextAt,
		)
		addPointToJVMTrack(
			&jvm,
			event,
			targetDatabase,
			point,
			segmentID,
			nextAt,
			&previousGC.count,
			&previousGC.seconds,
			&previousGC.valid,
		)
	}
	for _, track := range tracks {
		if len(track.Samples) == 0 {
			reason := firstApplicationTrackGapReason(points, targetDatabase, track.Key)
			markApplicationTrackUnavailable(track, bounds, reason)
			continue
		}
		sortWindowSamples(track.Samples)
		addWindowTrackGaps(track, bounds, postWindowPending)
		for _, sample := range track.Samples {
			mergeWindowSampleQuality(&track.Quality, sample.Quality)
		}
	}
	return []model.EventWindowTrack{pool, request, jvm}
}

func buildApplicationSegments(
	points []appSamplePoint,
) windowSegmentation {
	builder := newWindowSegmentBuilder("application", len(points), false)
	for index := range points {
		point := points[index]
		reasons := []string{}
		if index > 0 {
			reasons = applicationSegmentBreakReasons(points[index-1], point)
		}
		builder.Add(
			index,
			point.At,
			point.MonotonicNS,
			0,
			reasons,
		)
	}
	return builder.Build()
}

func applicationSegmentBreakReasons(
	previous appSamplePoint,
	current appSamplePoint,
) []string {
	reasons := []string{}
	if previous.CaptureGeneration != current.CaptureGeneration {
		reasons = append(reasons, "capture_generation_changed")
	}
	if previous.Epoch != current.Epoch {
		reasons = append(reasons, model.JointCodeApplicationSamplingGap)
	}
	if current.MonotonicNS <= previous.MonotonicNS {
		reasons = append(reasons, "application_monotonic_regression")
	} else if current.MonotonicNS-previous.MonotonicNS >= appContinuityGapNS {
		reasons = append(reasons, model.JointCodeApplicationSamplingGap)
	}
	if previous.BindingSignature != current.BindingSignature {
		reasons = append(reasons, "application_binding_changed")
	}
	if previous.Reading != nil && current.Reading != nil {
		if previous.Reading.Generation != current.Reading.Generation {
			reasons = append(reasons, model.JointCodeApplicationGenerationChanged)
		}
		if previous.Reading.JVM != nil &&
			current.Reading.JVM != nil &&
			previous.Reading.JVM.StartTimeSeconds != nil &&
			current.Reading.JVM.StartTimeSeconds != nil &&
			*previous.Reading.JVM.StartTimeSeconds !=
				*current.Reading.JVM.StartTimeSeconds {
			reasons = append(reasons, model.JointCodeApplicationGenerationChanged)
		}
	}
	if current.Reading != nil &&
		current.Reading.Enabled &&
		(current.Reading.Freshness == protocol.AppFreshnessInterrupted ||
			current.Reading.Freshness == protocol.AppFreshnessStale) {
		reasons = append(reasons, "application_freshness_interrupted")
	}
	return uniqueSorted(reasons)
}

func addPointToPoolTrack(
	track *model.EventWindowTrack,
	event Event,
	targetDatabase string,
	point appSamplePoint,
	segmentID string,
	nextAt time.Time,
	previousTimeout map[string]float64,
) {
	reading := point.Reading
	if !applicationTargetValid(reading, targetDatabase) ||
		reading.Groups == nil {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationPointGapReason(reading, track.Key),
		)
		clear(previousTimeout)
		return
	}
	group := reading.Groups.HikariCP
	if group.Freshness != protocol.AppFreshnessCurrent ||
		(group.Status != protocol.AppGroupAvailable &&
			group.Status != protocol.AppGroupPartial) {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationGroupGapReason(group, "hikari"),
		)
		clear(previousTimeout)
		return
	}
	pools := append([]AppPoolReading{}, reading.Pools...)
	sort.SliceStable(pools, func(i, j int) bool {
		return pools[i].Alias < pools[j].Alias
	})
	added := false
	present := make(map[string]struct{}, len(pools))
	hadUnusablePool := false
	for _, pool := range pools {
		if pool.TargetDatabase != targetDatabase ||
			pool.Mapping != protocol.AppPoolMappingMatched ||
			pool.BindingStatus != protocol.AppPoolMappingMatched ||
			(pool.Status != protocol.AppGroupAvailable &&
				pool.Status != protocol.AppGroupPartial) {
			hadUnusablePool = true
			continue
		}
		present[pool.Alias] = struct{}{}
		values := map[string]float64{}
		addOptional := func(name string, value *float64) {
			if value != nil {
				values[name] = *value
			}
		}
		addOptional("pool_active", pool.Active)
		addOptional("pool_idle", pool.Idle)
		addOptional("pool_max", pool.Max)
		addOptional("pool_pending", pool.Pending)
		addOptional("pool_timeout_total", pool.TimeoutTotal)
		addOptional("acquire_count_total", pool.AcquireCount)
		addOptional("acquire_average_seconds", pool.AcquireAverageSeconds)
		addOptional("usage_count_total", pool.UsageCount)
		addOptional("usage_average_seconds", pool.UsageAverageSeconds)
		if pool.TimeoutTotal != nil {
			if previous, ok := previousTimeout[pool.Alias]; ok &&
				*pool.TimeoutTotal >= previous {
				values["pool_timeout_delta"] =
					*pool.TimeoutTotal - previous
			}
			previousTimeout[pool.Alias] = *pool.TimeoutTotal
		}
		if len(values) == 0 {
			continue
		}
		quality := applicationWindowQuality(reading, group, "hikari")
		sample := model.EventWindowSample{
			ID: stableIdentifier(
				"application-pool",
				event.InstanceID,
				point.EvidenceID,
				pool.Alias,
			),
			CapturedAt:     point.At.UTC(),
			MonotonicNS:    point.MonotonicNS,
			Provenance:     model.WindowProvenanceOriginal,
			Source:         "application",
			Aggregation:    model.WindowAggregationNone,
			RawSampleCount: 1,
			SegmentID:      segmentID,
			Labels: map[string]string{
				"series":             "application_pool:" + pool.Alias,
				"pool_alias":         pool.Alias,
				"binding_status":     pool.BindingStatus,
				"application_status": reading.Status,
			},
			Values:  values,
			Quality: quality,
			Missing: append([]string{}, quality.Missing...),
		}
		track.Samples = append(track.Samples, sample)
		added = true
	}
	for alias := range previousTimeout {
		if _, ok := present[alias]; !ok {
			delete(previousTimeout, alias)
		}
	}
	if !added {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationPoolPointReason(reading, targetDatabase),
		)
	} else if hadUnusablePool {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationPoolPointReason(reading, targetDatabase),
		)
	}
}

func addPointToRequestTrack(
	track *model.EventWindowTrack,
	event Event,
	targetDatabase string,
	point appSamplePoint,
	segmentID string,
	nextAt time.Time,
) {
	reading := point.Reading
	if !applicationTargetValid(reading, targetDatabase) ||
		reading.Groups == nil {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationPointGapReason(reading, track.Key),
		)
		return
	}
	tomcat := reading.Groups.Tomcat
	httpGroup := reading.Groups.HTTP
	tomcatValid := tomcat.Freshness == protocol.AppFreshnessCurrent &&
		(tomcat.Status == protocol.AppGroupAvailable ||
			tomcat.Status == protocol.AppGroupPartial) &&
		reading.Tomcat != nil
	httpValid := httpGroup.Freshness == protocol.AppFreshnessCurrent &&
		(httpGroup.Status == protocol.AppGroupAvailable ||
			httpGroup.Status == protocol.AppGroupPartial) &&
		reading.HTTP != nil
	if !tomcatValid && !httpValid {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			firstNonEmpty(
				applicationGroupGapReason(tomcat, "tomcat"),
				applicationGroupGapReason(httpGroup, "http"),
			),
		)
		return
	}
	values := map[string]float64{}
	missing := []string{}
	if tomcatValid {
		if reading.Tomcat.BusyThreads != nil {
			values["tomcat_busy_threads"] = *reading.Tomcat.BusyThreads
		}
		if reading.Tomcat.MaxThreads != nil {
			values["tomcat_max_threads"] = *reading.Tomcat.MaxThreads
		}
		if reading.Tomcat.Utilization != nil {
			values["tomcat_busy_ratio"] = *reading.Tomcat.Utilization
		} else {
			missing = append(missing, "application_tomcat_metrics_missing")
		}
	} else {
		missing = append(missing, applicationGroupGapReason(tomcat, "tomcat"))
	}
	if httpValid {
		httpValues := map[string]*float64{
			"http_completed_total":  reading.HTTP.CompletedCount,
			"http_completed_delta":  reading.HTTP.WindowCompleted,
			"http_duration_seconds": reading.HTTP.DurationSeconds,
			"http_error_5xx_total":  reading.HTTP.Error5xxCount,
		}
		for name, value := range httpValues {
			if value != nil {
				values[name] = *value
			}
		}
		if reading.HTTP.AverageLatencySeconds != nil {
			values["http_average_latency_ms"] =
				*reading.HTTP.AverageLatencySeconds * 1000
		}
		if reading.HTTP.Error5xxRate != nil {
			values["http_error_5xx_rate"] = *reading.HTTP.Error5xxRate
		}
		missing = append(missing, reading.HTTP.Missing...)
	} else {
		missing = append(missing, applicationGroupGapReason(httpGroup, "http"))
	}
	if len(values) == 0 {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			"application_metrics_incomplete",
		)
		return
	}
	quality := model.EventWindowQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: uniqueSorted(missing),
	}
	if reading.Status == protocol.AppStatusPartial ||
		(tomcatValid && tomcat.Status == protocol.AppGroupPartial) ||
		(httpValid && httpGroup.Status == protocol.AppGroupPartial) ||
		len(quality.Missing) > 0 {
		quality.Status = model.QualityPartial
	}
	sample := model.EventWindowSample{
		ID: stableIdentifier(
			"application-request",
			event.InstanceID,
			point.EvidenceID,
		),
		CapturedAt:     point.At.UTC(),
		MonotonicNS:    point.MonotonicNS,
		Provenance:     model.WindowProvenanceOriginal,
		Source:         "application",
		Aggregation:    model.WindowAggregationNone,
		RawSampleCount: 1,
		SegmentID:      segmentID,
		Labels: map[string]string{
			"series":             "application_request",
			"application_status": reading.Status,
		},
		Values:  values,
		Quality: quality,
		Missing: append([]string{}, quality.Missing...),
	}
	track.Samples = append(track.Samples, sample)
}

func addPointToJVMTrack(
	track *model.EventWindowTrack,
	event Event,
	targetDatabase string,
	point appSamplePoint,
	segmentID string,
	nextAt time.Time,
	previousCount *float64,
	previousSeconds *float64,
	previousValid *bool,
) {
	reading := point.Reading
	if !applicationTargetValid(reading, targetDatabase) ||
		reading.Groups == nil {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationPointGapReason(reading, track.Key),
		)
		if previousValid != nil {
			*previousValid = false
		}
		return
	}
	group := reading.Groups.JVM
	if group.Freshness != protocol.AppFreshnessCurrent ||
		(group.Status != protocol.AppGroupAvailable &&
			group.Status != protocol.AppGroupPartial) ||
		reading.JVM == nil {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			applicationGroupGapReason(group, "jvm"),
		)
		if previousValid != nil {
			*previousValid = false
		}
		return
	}
	values := map[string]float64{}
	optional := func(name string, value *float64) {
		if value != nil {
			values[name] = *value
		}
	}
	optional("jvm_cpu_usage", reading.JVM.CPUUsage)
	optional("jvm_heap_used_bytes", reading.JVM.HeapUsedBytes)
	optional("jvm_gc_pause_count_total", reading.JVM.GCPauseCount)
	optional("jvm_gc_pause_seconds_total", reading.JVM.GCPauseSeconds)
	if previousValid != nil && *previousValid &&
		reading.JVM.GCPauseCount != nil &&
		reading.JVM.GCPauseSeconds != nil &&
		previousCount != nil && previousSeconds != nil &&
		*reading.JVM.GCPauseCount >= *previousCount &&
		*reading.JVM.GCPauseSeconds >= *previousSeconds {
		values["jvm_gc_pause_count_delta"] =
			*reading.JVM.GCPauseCount - *previousCount
		values["jvm_gc_pause_seconds_delta"] =
			*reading.JVM.GCPauseSeconds - *previousSeconds
	}
	if previousValid != nil &&
		reading.JVM.GCPauseCount != nil &&
		reading.JVM.GCPauseSeconds != nil &&
		previousCount != nil && previousSeconds != nil {
		*previousCount = *reading.JVM.GCPauseCount
		*previousSeconds = *reading.JVM.GCPauseSeconds
		*previousValid = true
	}
	if len(values) == 0 {
		appendApplicationObservationGap(
			track,
			point,
			nextAt,
			"application_metrics_incomplete",
		)
		if previousValid != nil {
			*previousValid = false
		}
		return
	}
	quality := applicationWindowQuality(reading, group, "jvm")
	sample := model.EventWindowSample{
		ID: stableIdentifier(
			"application-jvm",
			event.InstanceID,
			point.EvidenceID,
		),
		CapturedAt:     point.At.UTC(),
		MonotonicNS:    point.MonotonicNS,
		Provenance:     model.WindowProvenanceOriginal,
		Source:         "application",
		Aggregation:    model.WindowAggregationNone,
		RawSampleCount: 1,
		SegmentID:      segmentID,
		Labels: map[string]string{
			"series":             "application_jvm",
			"application_status": reading.Status,
		},
		Values:  values,
		Quality: quality,
		Missing: append([]string{}, quality.Missing...),
	}
	track.Samples = append(track.Samples, sample)
}

func applicationTargetValid(
	reading *AppReading,
	targetDatabase string,
) bool {
	return reading != nil &&
		reading.Enabled &&
		reading.Status != protocol.AppStatusDisabled &&
		(reading.Status == protocol.AppStatusAvailable ||
			reading.Status == protocol.AppStatusPartial) &&
		reading.TargetDatabase == targetDatabase
}

func applicationWindowQuality(
	reading *AppReading,
	group AppGroupReading,
	prefix string,
) model.EventWindowQuality {
	quality := model.EventWindowQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
	if reading.Status == protocol.AppStatusPartial ||
		group.Status == protocol.AppGroupPartial {
		quality.Status = model.QualityPartial
	}
	if group.Status != protocol.AppGroupAvailable && group.Status !=
		protocol.AppGroupPartial {
		quality.Missing = appendUniqueStrings(
			quality.Missing,
			applicationGroupGapReason(group, prefix),
		)
		if quality.Status == model.QualityOK {
			quality.Status = model.QualityPartial
		}
	}
	for _, missing := range reading.Missing {
		if applicationMissingRelevant(prefix, missing) {
			quality.Missing = appendUniqueStrings(quality.Missing, missing)
			if quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
		}
	}
	if prefix == "http" && reading.HTTP != nil {
		for _, missing := range reading.HTTP.Missing {
			quality.Missing = appendUniqueStrings(quality.Missing, missing)
			if quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
		}
	}
	quality.Missing = uniqueSorted(quality.Missing)
	return quality
}

func applicationMissingRelevant(prefix string, missing string) bool {
	switch prefix {
	case "hikari":
		return strings.HasPrefix(missing, "application_hikari")
	case "tomcat":
		return strings.HasPrefix(missing, "application_tomcat")
	case "http":
		return strings.HasPrefix(missing, "application_http")
	case "jvm":
		return strings.HasPrefix(missing, "application_jvm")
	default:
		return true
	}
}

func applicationPointGapReason(reading *AppReading, trackKey string) string {
	if reading == nil {
		return model.JointCodeApplicationEvidenceUnavailable
	}
	if !reading.Enabled || reading.Status == protocol.AppStatusDisabled {
		return model.JointCodeApplicationDisabled
	}
	if reading.TargetDatabase != "" &&
		reading.BindingStatus == "mismatch" {
		return "application_binding_mismatch"
	}
	if reading.Status != protocol.AppStatusAvailable &&
		reading.Status != protocol.AppStatusPartial {
		return jointAppStatusReason(reading.Status)
	}
	return ""
}

func applicationPoolPointReason(
	reading *AppReading,
	targetDatabase string,
) string {
	if reading == nil {
		return model.JointCodeApplicationEvidenceUnavailable
	}
	if len(reading.Pools) == 0 {
		return "application_hikari_missing"
	}
	for _, pool := range reading.Pools {
		if pool.TargetDatabase != targetDatabase {
			return "application_binding_mismatch"
		}
		if pool.Mapping == protocol.AppPoolMappingAmbiguous {
			return "application_pool_mapping_ambiguous"
		}
		if pool.Mapping == protocol.AppPoolMappingUnmatched {
			return "application_pool_mapping_unmatched"
		}
	}
	return "application_metrics_incomplete"
}

func applicationGroupGapReason(
	group AppGroupReading,
	prefix string,
) string {
	if group.Freshness != protocol.AppFreshnessCurrent {
		return "application_" + prefix + "_freshness_" + group.Freshness
	}
	switch group.Status {
	case protocol.AppGroupMissing:
		return "application_" + prefix + "_missing"
	case protocol.AppGroupUnavailable:
		return "application_" + prefix + "_unavailable"
	case protocol.AppGroupDisabled:
		return model.JointCodeApplicationDisabled
	case protocol.AppGroupPartial:
		return ""
	default:
		return "application_" + prefix + "_unavailable"
	}
}

func firstApplicationTrackGapReason(
	points []appSamplePoint,
	targetDatabase string,
	trackKey string,
) string {
	for index := len(points) - 1; index >= 0; index-- {
		reading := points[index].Reading
		if reading == nil {
			continue
		}
		if reason := applicationPointGapReason(reading, trackKey); reason != "" &&
			reason != model.JointCodeApplicationEvidenceUnavailable {
			return reason
		}
		if reading.Groups != nil {
			switch trackKey {
			case model.WindowTrackApplicationPool:
				return firstNonEmpty(applicationGroupGapReason(
					reading.Groups.HikariCP,
					"hikari",
				), "application_metrics_incomplete")
			case model.WindowTrackApplicationRequest:
				return firstNonEmpty(
					applicationGroupGapReason(reading.Groups.Tomcat, "tomcat"),
					applicationGroupGapReason(reading.Groups.HTTP, "http"),
					"application_metrics_incomplete",
				)
			case model.WindowTrackApplicationJVM:
				return firstNonEmpty(
					applicationGroupGapReason(reading.Groups.JVM, "jvm"),
					"application_metrics_incomplete",
				)
			}
		}
		return applicationPoolPointReason(reading, targetDatabase)
	}
	return model.JointCodeApplicationEvidenceNotProvided
}

func appendApplicationObservationGap(
	track *model.EventWindowTrack,
	point appSamplePoint,
	nextAt time.Time,
	reason string,
) {
	if reason == "" {
		reason = model.JointCodeApplicationEvidenceUnavailable
	}
	if nextAt.Before(point.At) {
		nextAt = point.At
	}
	startMono := point.MonotonicNS
	appendWindowGap(
		&track.Gaps,
		track.Key,
		"application",
		point.At.UTC(),
		nextAt.UTC(),
		&startMono,
		nil,
		reason,
	)
	markWindowTrackPartial(&track.Quality, reason)
}

func markApplicationTrackUnavailable(
	track *model.EventWindowTrack,
	bounds model.EventWindowBounds,
	reason string,
) {
	if reason == "" {
		reason = model.JointCodeApplicationEvidenceUnavailable
	}
	track.State = model.EventWindowStateUnavailable
	track.Quality.Status = model.QualityPartial
	track.Quality.Flags = uniqueSorted(append(track.Quality.Flags, reason))
	track.Quality.Missing = uniqueSorted(append(track.Quality.Missing, reason))
	appendWindowGap(
		&track.Gaps,
		track.Key,
		"application",
		bounds.WindowStart.UTC(),
		bounds.WindowEnd.UTC(),
		nil,
		nil,
		reason,
	)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
