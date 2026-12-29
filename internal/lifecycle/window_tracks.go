package lifecycle

import (
	"encoding/json"
	"fmt"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/replay"
)

type windowSegmentation struct {
	Segments        []model.EventWindowSegment
	ByIndex         []string
	IndexBySequence map[uint64]int
}

type windowSegmentBuilder struct {
	prefix       string
	segmentation windowSegmentation
}

func newWindowSegmentBuilder(
	prefix string,
	sampleCount int,
	indexBySequence bool,
) windowSegmentBuilder {
	builder := windowSegmentBuilder{
		prefix: prefix,
		segmentation: windowSegmentation{
			Segments: []model.EventWindowSegment{},
			ByIndex:  make([]string, sampleCount),
		},
	}
	if indexBySequence {
		builder.segmentation.IndexBySequence = make(
			map[uint64]int,
			sampleCount,
		)
	}
	return builder
}

func (builder *windowSegmentBuilder) Add(
	index int,
	capturedAt time.Time,
	monotonicNS int64,
	sequence uint64,
	breakReasons []string,
) {
	if index == 0 || len(breakReasons) > 0 {
		segmentID := fmt.Sprintf(
			"%s-segment-%d",
			builder.prefix,
			len(builder.segmentation.Segments)+1,
		)
		builder.segmentation.Segments = append(
			builder.segmentation.Segments,
			model.EventWindowSegment{
				ID:               segmentID,
				StartAt:          capturedAt.UTC(),
				EndAt:            capturedAt.UTC(),
				StartMonotonicNS: monotonicNS,
				EndMonotonicNS:   monotonicNS,
				BreakReasons:     append([]string{}, breakReasons...),
				SampleCount:      1,
			},
		)
	} else {
		last := len(builder.segmentation.Segments) - 1
		segment := &builder.segmentation.Segments[last]
		segment.EndAt = capturedAt.UTC()
		segment.EndMonotonicNS = monotonicNS
		segment.SampleCount++
	}
	last := len(builder.segmentation.Segments) - 1
	segmentID := builder.segmentation.Segments[last].ID
	builder.segmentation.ByIndex[index] = segmentID
	if builder.segmentation.IndexBySequence != nil {
		builder.segmentation.IndexBySequence[sequence] = index
	}
}

func (builder *windowSegmentBuilder) Build() windowSegmentation {
	return builder.segmentation
}

func newWindowTrack(
	key string,
	label string,
	units map[string]string,
) model.EventWindowTrack {
	return model.EventWindowTrack{
		Key:   key,
		Label: label,
		Units: units,
		Quality: model.EventWindowQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
		Gaps:     []model.EventWindowGap{},
		Segments: []model.EventWindowSegment{},
		Samples:  []model.EventWindowSample{},
	}
}

func buildWorkloadTrack(
	bounds model.EventWindowBounds,
	windows []model.BaselineTemplateWindow,
	samples []model.DigestSample,
	origins []streamOrigin,
	epochReasons map[int][]string,
	postWindowPending bool,
) model.EventWindowTrack {
	segmentation := buildDigestSegments(samples, origins, epochReasons)
	track := newWindowTrack(
		model.WindowTrackWorkloadSQL,
		"摘要与 SQL 工作量",
		map[string]string{
			"completions_per_second":         "operations/second",
			"average_duration_ms":            "milliseconds",
			"rows_examined_per_second":       "rows/second",
			"rows_examined_per_completion":   "rows/operation",
			"rows_sent_per_second":           "rows/second",
			"rows_sent_per_completion":       "rows/operation",
			"rows_affected_per_second":       "rows/second",
			"rows_affected_per_completion":   "rows/operation",
			"sort_rows_per_second":           "rows/second",
			"sort_rows_per_completion":       "rows/operation",
			"tmp_disk_tables_per_second":     "tables/second",
			"tmp_disk_tables_per_completion": "tables/operation",
			"no_index_used_per_second":       "operations/second",
			"no_index_used_per_completion":   "operations/operation",
			"errors_per_second":              "errors/second",
			"errors_per_completion":          "errors/operation",
		},
	)
	track.Segments = clipWindowSegments(segmentation.Segments, bounds)
	for _, window := range windows {
		startAt := window.StartAt.UTC()
		endAt := window.EndAt.UTC()
		if startAt.Before(bounds.WindowStart) ||
			endAt.After(bounds.WindowEnd) ||
			!endAt.After(startAt) ||
			window.Quality.Status == model.QualityInvalid ||
			len(window.SourceIntervalSequences) == 0 {
			continue
		}
		segmentID, startMono, endMono, ok := windowDigestSpan(
			window,
			segmentation,
			samples,
		)
		if !ok {
			continue
		}
		common := model.EventWindowQuality{
			Status:  window.Quality.Status,
			Flags:   append([]string{}, window.Quality.Flags...),
			Missing: append([]string{}, window.Quality.Missing...),
		}
		for _, template := range window.Templates {
			if template.Delta == nil || template.Metrics == nil {
				continue
			}
			values := digestMetricValues(*template.Metrics)
			labels := map[string]string{
				"digest":          template.Digest,
				"scope":           string(template.Scope),
				"template_status": string(template.TemplateStatus),
				"change_status":   string(template.Status),
			}
			database := ""
			if template.Database != nil {
				database = *template.Database
				labels["database"] = database
			}
			details, _ := json.Marshal(struct {
				WindowID       string                    `json:"window_id"`
				SamplingTier   string                    `json:"sampling_tier"`
				SamplingReason string                    `json:"sampling_reason"`
				Template       model.DigestTemplateDelta `json:"template"`
			}{
				WindowID:       window.ID,
				SamplingTier:   window.SamplingTier,
				SamplingReason: window.SamplingReason,
				Template:       template,
			})
			sample := model.EventWindowSample{
				ID:               fmt.Sprintf("%s:%s:%s:%s", window.ID, template.Scope, database, template.Digest),
				CapturedAt:       endAt,
				MonotonicNS:      endMono,
				StartAt:          &startAt,
				EndAt:            &endAt,
				StartMonotonicNS: &startMono,
				EndMonotonicNS:   &endMono,
				Provenance:       model.WindowProvenanceWindowStatistic,
				Source:           "replay_baseline",
				Aggregation:      model.WindowAggregationNone,
				RawSampleCount:   1,
				SegmentID:        segmentID,
				Labels:           labels,
				Values:           values,
				Quality:          common,
				Missing:          append([]string{}, window.Quality.Missing...),
				Details:          details,
			}
			track.Samples = append(track.Samples, sample)
			mergeWindowSampleQuality(&track.Quality, sample.Quality)
		}
		if window.CommonBucket != nil &&
			window.CommonBucket.Delta != nil &&
			window.CommonBucket.Metrics != nil {
			details, _ := json.Marshal(struct {
				WindowID       string                  `json:"window_id"`
				SamplingTier   string                  `json:"sampling_tier"`
				SamplingReason string                  `json:"sampling_reason"`
				CommonBucket   model.DigestBucketDelta `json:"common_bucket"`
			}{
				WindowID:       window.ID,
				SamplingTier:   window.SamplingTier,
				SamplingReason: window.SamplingReason,
				CommonBucket:   *window.CommonBucket,
			})
			sample := model.EventWindowSample{
				ID:               fmt.Sprintf("%s:common_bucket", window.ID),
				CapturedAt:       endAt,
				MonotonicNS:      endMono,
				StartAt:          &startAt,
				EndAt:            &endAt,
				StartMonotonicNS: &startMono,
				EndMonotonicNS:   &endMono,
				Provenance:       model.WindowProvenanceWindowStatistic,
				Source:           "replay_baseline",
				Aggregation:      model.WindowAggregationNone,
				RawSampleCount:   1,
				SegmentID:        segmentID,
				Labels: map[string]string{
					"series":        "common_bucket",
					"digest":        "common_bucket",
					"scope":         string(model.DigestScopeUnknown),
					"change_status": string(window.CommonBucket.Status),
				},
				Values:  digestMetricValues(*window.CommonBucket.Metrics),
				Quality: common,
				Missing: append([]string{}, window.Quality.Missing...),
				Details: details,
			}
			track.Samples = append(track.Samples, sample)
			mergeWindowSampleQuality(&track.Quality, sample.Quality)
		}
	}
	sortWindowSamples(track.Samples)
	addWindowTrackGaps(&track, bounds, postWindowPending)
	return track
}

func digestMetricValues(metrics model.DigestMetrics) map[string]float64 {
	values := map[string]float64{
		"completions_per_second":     metrics.CompletionsPerSecond,
		"rows_examined_per_second":   metrics.RowsExaminedPerSecond,
		"rows_sent_per_second":       metrics.RowsSentPerSecond,
		"rows_affected_per_second":   metrics.RowsAffectedPerSecond,
		"sort_rows_per_second":       metrics.SortRowsPerSecond,
		"tmp_disk_tables_per_second": metrics.TmpDiskTablesPerSecond,
		"no_index_used_per_second":   metrics.NoIndexUsedPerSecond,
		"errors_per_second":          metrics.ErrorsPerSecond,
	}
	add := func(name string, value *float64) {
		if value != nil {
			values[name] = *value
		}
	}
	add("average_duration_ms", metrics.AverageDurationMilliseconds)
	add("rows_examined_per_completion", metrics.RowsExaminedPerCompletion)
	add("rows_sent_per_completion", metrics.RowsSentPerCompletion)
	add("rows_affected_per_completion", metrics.RowsAffectedPerCompletion)
	add("sort_rows_per_completion", metrics.SortRowsPerCompletion)
	add("tmp_disk_tables_per_completion", metrics.TmpDiskTablesPerCompletion)
	add("no_index_used_per_completion", metrics.NoIndexUsedPerCompletion)
	add("errors_per_completion", metrics.ErrorsPerCompletion)
	return values
}

func windowDigestSpan(
	window model.BaselineTemplateWindow,
	segmentation windowSegmentation,
	samples []model.DigestSample,
) (string, int64, int64, bool) {
	segmentID := ""
	firstIndex := -1
	lastIndex := -1
	for _, sequence := range window.SourceIntervalSequences {
		index, ok := segmentation.IndexBySequence[sequence]
		if !ok || index < 0 || index >= len(samples) {
			return "", 0, 0, false
		}
		currentSegment := segmentation.ByIndex[index]
		if currentSegment == "" ||
			(segmentID != "" && currentSegment != segmentID) {
			return "", 0, 0, false
		}
		segmentID = currentSegment
		if firstIndex == -1 || index < firstIndex {
			firstIndex = index
		}
		if index > lastIndex {
			lastIndex = index
		}
	}
	if segmentID == "" ||
		firstIndex <= 0 ||
		lastIndex < firstIndex ||
		segmentation.ByIndex[firstIndex-1] != segmentID {
		return "", 0, 0, false
	}
	return segmentID,
		samples[firstIndex-1].MonotonicNS,
		samples[lastIndex].MonotonicNS,
		true
}

func buildDigestSegments(
	samples []model.DigestSample,
	origins []streamOrigin,
	epochReasons map[int][]string,
) windowSegmentation {
	builder := newWindowSegmentBuilder("digest", len(samples), true)
	for index, sample := range samples {
		reasons := []string{}
		if index > 0 && index-1 < len(origins) && index < len(origins) {
			reasons = digestSegmentBreakReasons(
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
	return builder.Build()
}

func digestSegmentBreakReasons(
	previous model.DigestSample,
	current model.DigestSample,
	previousOrigin streamOrigin,
	currentOrigin streamOrigin,
	epochReasons map[int][]string,
) []string {
	reasons := []string{}
	if previousOrigin.GapEpoch != currentOrigin.GapEpoch {
		values := epochReasons[currentOrigin.GapEpoch]
		if len(values) == 0 {
			values = []string{model.DigestFlagSamplingGap}
		}
		reasons = append(reasons, values...)
	}
	reasons = append(reasons, current.Quality.Flags...)
	if current.MonotonicNS <= previous.MonotonicNS {
		reasons = append(reasons, model.DigestFlagMonotonicRegression)
	} else if current.MonotonicNS-previous.MonotonicNS > int64(2*10*time.Second) {
		reasons = append(reasons, model.DigestFlagSamplingGap)
	}
	if !current.Complete {
		reasons = append(reasons, model.DigestFlagIncompleteSnapshot)
	}
	if previous.ServerGeneration == nil || current.ServerGeneration == nil {
		reasons = append(reasons, model.DigestReasonServerGenerationUnavailable)
	} else if !model.SameDigestServerGeneration(
		previous.ServerGeneration,
		current.ServerGeneration,
	) {
		reasons = append(reasons, model.DigestFlagServerGenerationChanged)
	}
	if digestCountersRegressed(previous, current) {
		reasons = append(reasons, model.DigestFlagCounterRegression)
	}
	if optionalUint64Regressed(
		previous.GapClues.QueryCacheHits,
		current.GapClues.QueryCacheHits,
	) || optionalUint64Regressed(
		previous.GapClues.PreparedStatementExecutes,
		current.GapClues.PreparedStatementExecutes,
	) || optionalUint64Regressed(
		previous.GapClues.DigestLost,
		current.GapClues.DigestLost,
	) {
		reasons = append(reasons, model.DigestFlagGapClueCounterRegression)
	}
	return uniqueWindowBreakReasons(reasons)
}

func digestCountersRegressed(
	previous model.DigestSample,
	current model.DigestSample,
) bool {
	currentByKey := make(map[string]model.DigestEntry, len(current.Entries))
	for _, entry := range current.Entries {
		if entry.Digest == nil {
			continue
		}
		key := ""
		if entry.Database != nil {
			key = *entry.Database
		}
		currentByKey[string(entry.Scope)+"\x00"+key+"\x00"+*entry.Digest] = entry
	}
	for _, entry := range previous.Entries {
		if entry.Digest == nil {
			continue
		}
		key := ""
		if entry.Database != nil {
			key = *entry.Database
		}
		next, ok := currentByKey[string(entry.Scope)+"\x00"+key+"\x00"+*entry.Digest]
		if ok && model.DigestCountersRegressed(entry.Counters, next.Counters) {
			return true
		}
	}
	return false
}

func optionalUint64Regressed(previous, current *uint64) bool {
	return previous != nil && current != nil && *current < *previous
}

func buildSignalTracks(
	bounds model.EventWindowBounds,
	snapshots []model.BaselineSignalSnapshot,
	rawSamples []model.SignalSample,
	origins []streamOrigin,
	epochReasons map[int][]string,
	postWindowPending bool,
) (model.EventWindowTrack, model.EventWindowTrack) {
	segmentation := buildSignalSegments(rawSamples, origins, epochReasons)
	wait := newWindowTrack(
		model.WindowTrackWait,
		"等待与锁",
		map[string]string{
			"row_lock_current_waits": "count",
			"row_lock_edges":         "count",
			"row_lock_blockers":      "count",
			"row_lock_cycles":        "count",
			"row_lock_unresolved":    "count",
			"metadata_objects":       "count",
			"metadata_pending":       "count",
			"transaction_lock_wait":  "count",
		},
	)
	signalTrack := newWindowTrack(
		model.WindowTrackSignal,
		"连接与数据库信号",
		map[string]string{
			"threads_connected":                      "connections",
			"threads_running":                        "connections",
			"max_connections":                        "connections",
			"connection_utilization":                 "ratio",
			"connection_refusal_total":               "count",
			"connection_refusal_delta":               "count",
			"uptime_seconds":                         "seconds",
			"innodb_data_read":                       "bytes",
			"innodb_data_read_delta":                 "bytes",
			"innodb_data_reads":                      "operations",
			"innodb_data_reads_delta":                "operations",
			"innodb_data_written":                    "bytes",
			"innodb_data_written_delta":              "bytes",
			"innodb_data_writes":                     "operations",
			"innodb_data_writes_delta":               "operations",
			"innodb_log_waits":                       "count",
			"innodb_log_waits_delta":                 "count",
			"innodb_log_write_requests":              "operations",
			"innodb_log_write_requests_delta":        "operations",
			"innodb_log_writes":                      "operations",
			"innodb_log_writes_delta":                "operations",
			"innodb_buffer_pool_wait_free":           "count",
			"innodb_buffer_pool_wait_free_delta":     "count",
			"innodb_buffer_pool_read_requests":       "operations",
			"innodb_buffer_pool_read_requests_delta": "operations",
			"innodb_buffer_pool_reads":               "operations",
			"innodb_buffer_pool_reads_delta":         "operations",
			"innodb_data_pending_reads":              "count",
			"innodb_data_pending_writes":             "count",
			"innodb_os_log_pending_fsyncs":           "count",
			"innodb_os_log_pending_writes":           "count",
			"io_pressure_observed":                   "boolean",
			"io_activity_observed":                   "boolean",
			"io_synchronized_evidence":               "boolean",
		},
	)
	wait.Segments = clipWindowSegments(segmentation.Segments, bounds)
	signalTrack.Segments = clipWindowSegments(segmentation.Segments, bounds)
	rawBySequence := make(map[uint64]model.SignalSample, len(rawSamples))
	for _, sample := range rawSamples {
		rawBySequence[sample.Sequence] = sample
	}
	for _, item := range snapshots {
		snapshot := item.Signal
		if snapshot.CapturedAt.Before(bounds.WindowStart) ||
			snapshot.CapturedAt.After(bounds.WindowEnd) {
			continue
		}
		index, ok := segmentation.IndexBySequence[snapshot.Sequence]
		if !ok {
			continue
		}
		segmentID := segmentation.ByIndex[index]
		raw := rawBySequence[snapshot.Sequence]
		quality := eventWindowQualityFromSignal(snapshot.Quality)
		ioQuality := eventWindowQualityFromSignal(snapshot.IO.Quality)
		mergeWindowSampleQuality(&quality, ioQuality)

		waitValues := map[string]float64{}
		if snapshot.Global.RowLockCurrentWaits != nil {
			waitValues["row_lock_current_waits"] = float64(*snapshot.Global.RowLockCurrentWaits)
		}
		if signalSourceObserved(snapshot.Sources.LockWaits) {
			waitValues["row_lock_edges"] = float64(len(snapshot.RowLocks.Edges))
			waitValues["row_lock_blockers"] = float64(len(snapshot.RowLocks.Blockers))
			waitValues["row_lock_cycles"] = float64(len(snapshot.RowLocks.Cycles))
			waitValues["row_lock_unresolved"] = float64(len(snapshot.RowLocks.Unresolved))
		}
		if signalSourceObserved(snapshot.Sources.MetadataLocks) {
			waitValues["metadata_objects"] = float64(len(snapshot.Metadata.Objects))
			pending := 0
			for _, object := range snapshot.Metadata.Objects {
				for _, count := range object.Pending {
					pending += int(count.Count)
				}
			}
			waitValues["metadata_pending"] = float64(pending)
		}
		lockWaitTransactions := 0
		visibleTransactions := []model.SignalTransaction{}
		if signalSourceObserved(snapshot.Sources.Transactions) {
			visibleTransactions = append(visibleTransactions, raw.Transactions...)
			for _, transaction := range raw.Transactions {
				if transaction.State == model.TransactionLockWait {
					lockWaitTransactions++
				}
			}
			waitValues["transaction_lock_wait"] = float64(lockWaitTransactions)
		}
		waitDetails, _ := json.Marshal(struct {
			RowLocks     model.SignalRowLockReport  `json:"row_locks"`
			Metadata     model.SignalMetadataReport `json:"metadata"`
			Transactions []model.SignalTransaction  `json:"transactions"`
			Sources      model.SignalSources        `json:"sources"`
			Quality      model.EventWindowQuality   `json:"quality"`
		}{
			RowLocks:     snapshot.RowLocks,
			Metadata:     snapshot.Metadata,
			Transactions: visibleTransactions,
			Sources:      snapshot.Sources,
			Quality:      quality,
		})
		waitSample := model.EventWindowSample{
			ID:             "wait:" + item.ID,
			CapturedAt:     snapshot.CapturedAt.UTC(),
			MonotonicNS:    snapshot.MonotonicNS,
			Provenance:     model.WindowProvenanceOriginal,
			Source:         "replay_baseline",
			Aggregation:    model.WindowAggregationNone,
			RawSampleCount: 1,
			SegmentID:      segmentID,
			Values:         waitValues,
			Quality:        quality,
			Missing:        append([]string{}, snapshot.Quality.Missing...),
			Details:        waitDetails,
		}
		if len(waitValues) > 0 {
			wait.Samples = append(wait.Samples, waitSample)
			mergeWindowSampleQuality(&wait.Quality, waitSample.Quality)
		}

		signalValues := map[string]float64{}
		if snapshot.Global.ThreadsConnected != nil {
			signalValues["threads_connected"] = float64(*snapshot.Global.ThreadsConnected)
		}
		if snapshot.Global.ThreadsRunning != nil {
			signalValues["threads_running"] = float64(*snapshot.Global.ThreadsRunning)
		}
		if snapshot.Global.MaxConnections != nil {
			signalValues["max_connections"] = float64(*snapshot.Global.MaxConnections)
		}
		if snapshot.Connection.ConnectionUtilization != nil {
			signalValues["connection_utilization"] = *snapshot.Connection.ConnectionUtilization
		}
		if snapshot.Connection.ConnectionRefusalTotal != nil {
			signalValues["connection_refusal_total"] = float64(*snapshot.Connection.ConnectionRefusalTotal)
		}
		if snapshot.Connection.ConnectionRefusalDelta != nil {
			signalValues["connection_refusal_delta"] = float64(*snapshot.Connection.ConnectionRefusalDelta)
		}
		if snapshot.Global.UptimeSeconds != nil {
			signalValues["uptime_seconds"] = float64(*snapshot.Global.UptimeSeconds)
		}
		addSignalIOValues := func(name string, value *uint64) {
			if value != nil {
				signalValues[name] = float64(*value)
			}
		}
		addSignalIOValues("innodb_data_read", snapshot.IO.DataRead)
		addSignalIOValues("innodb_data_read_delta", snapshot.IO.DataReadDelta)
		addSignalIOValues("innodb_data_reads", snapshot.IO.DataReads)
		addSignalIOValues("innodb_data_reads_delta", snapshot.IO.DataReadsDelta)
		addSignalIOValues("innodb_data_written", snapshot.IO.DataWritten)
		addSignalIOValues("innodb_data_written_delta", snapshot.IO.DataWrittenDelta)
		addSignalIOValues("innodb_data_writes", snapshot.IO.DataWrites)
		addSignalIOValues("innodb_data_writes_delta", snapshot.IO.DataWritesDelta)
		addSignalIOValues("innodb_log_waits", snapshot.IO.LogWaits)
		addSignalIOValues("innodb_log_waits_delta", snapshot.IO.LogWaitsDelta)
		addSignalIOValues("innodb_log_write_requests", snapshot.IO.LogWriteRequests)
		addSignalIOValues(
			"innodb_log_write_requests_delta",
			snapshot.IO.LogWriteRequestsDelta,
		)
		addSignalIOValues("innodb_log_writes", snapshot.IO.LogWrites)
		addSignalIOValues("innodb_log_writes_delta", snapshot.IO.LogWritesDelta)
		addSignalIOValues(
			"innodb_buffer_pool_wait_free",
			snapshot.IO.BufferPoolWaitFree,
		)
		addSignalIOValues(
			"innodb_buffer_pool_wait_free_delta",
			snapshot.IO.BufferPoolWaitFreeDelta,
		)
		addSignalIOValues(
			"innodb_buffer_pool_read_requests",
			snapshot.IO.BufferPoolReadRequests,
		)
		addSignalIOValues(
			"innodb_buffer_pool_read_requests_delta",
			snapshot.IO.BufferPoolReadRequestsDelta,
		)
		addSignalIOValues(
			"innodb_buffer_pool_reads",
			snapshot.IO.BufferPoolReads,
		)
		addSignalIOValues(
			"innodb_buffer_pool_reads_delta",
			snapshot.IO.BufferPoolReadsDelta,
		)
		addSignalIOValues(
			"innodb_data_pending_reads",
			snapshot.IO.DataPendingReads,
		)
		addSignalIOValues(
			"innodb_data_pending_writes",
			snapshot.IO.DataPendingWrites,
		)
		addSignalIOValues(
			"innodb_os_log_pending_fsyncs",
			snapshot.IO.OSLogPendingFsyncs,
		)
		addSignalIOValues(
			"innodb_os_log_pending_writes",
			snapshot.IO.OSLogPendingWrites,
		)
		if signalSourceObserved(snapshot.IO.Source) {
			signalValues["io_pressure_observed"] = boolWindowValue(
				snapshot.IO.PressureObserved,
			)
			signalValues["io_activity_observed"] = boolWindowValue(
				snapshot.IO.ActivityObserved,
			)
			signalValues["io_synchronized_evidence"] = boolWindowValue(
				snapshot.IO.SynchronizedEvidence,
			)
		}
		signalDetails, _ := json.Marshal(struct {
			Sources    model.SignalSources          `json:"sources"`
			Global     model.SignalGlobalSnapshot   `json:"global"`
			Connection model.SignalConnectionReport `json:"connection"`
			IO         model.SignalIOReport         `json:"io"`
			Evidence   model.SignalEvidenceSet      `json:"evidence"`
			Quality    model.EventWindowQuality     `json:"quality"`
		}{
			Sources:    snapshot.Sources,
			Global:     snapshot.Global,
			Connection: snapshot.Connection,
			IO:         snapshot.IO,
			Evidence:   snapshot.Evidence,
			Quality:    quality,
		})
		missing := uniqueSorted(append(
			append([]string{}, snapshot.Quality.Missing...),
			snapshot.IO.Quality.Missing...,
		))
		signalSample := model.EventWindowSample{
			ID:             "signal:" + item.ID,
			CapturedAt:     snapshot.CapturedAt.UTC(),
			MonotonicNS:    snapshot.MonotonicNS,
			Provenance:     model.WindowProvenanceOriginal,
			Source:         "replay_baseline",
			Aggregation:    model.WindowAggregationNone,
			RawSampleCount: 1,
			SegmentID:      segmentID,
			Labels: map[string]string{
				"connection_refusal_state": string(snapshot.Connection.ConnectionRefusalState),
			},
			Values:  signalValues,
			Quality: quality,
			Missing: missing,
			Details: signalDetails,
		}
		if len(signalValues) > 0 {
			signalTrack.Samples = append(signalTrack.Samples, signalSample)
			mergeWindowSampleQuality(&signalTrack.Quality, signalSample.Quality)
		}
	}
	sortWindowSamples(wait.Samples)
	sortWindowSamples(signalTrack.Samples)
	addWindowTrackGaps(&wait, bounds, postWindowPending)
	addWindowTrackGaps(&signalTrack, bounds, postWindowPending)
	return wait, signalTrack
}

func signalSourceObserved(state model.SignalSourceState) bool {
	return state == model.SignalSourceAvailable || state == model.SignalSourcePartial
}

func buildSignalSegments(
	samples []model.SignalSample,
	origins []streamOrigin,
	epochReasons map[int][]string,
) windowSegmentation {
	builder := newWindowSegmentBuilder("signal", len(samples), true)
	for index, sample := range samples {
		reasons := []string{}
		if index > 0 && index-1 < len(origins) && index < len(origins) {
			reasons = signalSegmentBreakReasons(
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
	return builder.Build()
}

func signalSegmentBreakReasons(
	previous model.SignalSample,
	current model.SignalSample,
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
	} else if current.MonotonicNS-previous.MonotonicNS > int64(2*5*time.Second) {
		reasons = append(reasons, model.FlagSamplingGap)
	}
	if previous.ServerGeneration != "" && current.ServerGeneration != "" &&
		!sameServerGeneration(previous.ServerGeneration, current.ServerGeneration) {
		reasons = append(reasons, model.FlagServerGenerationChanged)
	}
	if previous.Global.UptimeSeconds != nil &&
		current.Global.UptimeSeconds != nil &&
		*current.Global.UptimeSeconds < *previous.Global.UptimeSeconds {
		reasons = append(reasons, model.FlagServerGenerationChanged)
	}
	if previous.Global.ConnectionRefusalTotal != nil &&
		current.Global.ConnectionRefusalTotal != nil &&
		*current.Global.ConnectionRefusalTotal <
			*previous.Global.ConnectionRefusalTotal {
		reasons = append(reasons, model.FlagConnectionRefusalRegression)
	}
	if signalIOCountersRegressed(previous.Global, current.Global) {
		reasons = append(reasons, model.FlagInnodbIOCounterRegression)
	}
	return uniqueWindowBreakReasons(reasons)
}

func boolWindowValue(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func signalIOCountersRegressed(
	previous model.SignalGlobalSnapshot,
	current model.SignalGlobalSnapshot,
) bool {
	for _, pair := range [][2]*uint64{
		{current.InnodbDataRead, previous.InnodbDataRead},
		{current.InnodbDataReads, previous.InnodbDataReads},
		{current.InnodbDataWritten, previous.InnodbDataWritten},
		{current.InnodbDataWrites, previous.InnodbDataWrites},
		{current.InnodbLogWaits, previous.InnodbLogWaits},
		{current.InnodbLogWriteRequests, previous.InnodbLogWriteRequests},
		{current.InnodbLogWrites, previous.InnodbLogWrites},
		{current.InnodbBufferPoolWaitFree, previous.InnodbBufferPoolWaitFree},
		{
			current.InnodbBufferPoolReadRequests,
			previous.InnodbBufferPoolReadRequests,
		},
		{current.InnodbBufferPoolReads, previous.InnodbBufferPoolReads},
	} {
		if pair[0] != nil && pair[1] != nil && *pair[0] < *pair[1] {
			return true
		}
	}
	return false
}

func buildAttributionTracks(
	bounds model.EventWindowBounds,
	instanceID string,
	streamGeneration string,
	rounds []model.AttributionRound,
	origins []streamOrigin,
	epochReasons map[int][]string,
	epochGenerations map[int]string,
	postWindowPending bool,
) (model.EventWindowTrack, model.EventWindowTrack, []model.ExecutionAttributionReport) {
	segmentation := buildAttributionSegments(rounds, origins, epochReasons)
	attribution := newWindowTrack(
		model.WindowTrackResourceAttribute,
		"CPU 执行归因",
		map[string]string{
			"process_total_cpu_time_ns":  "nanoseconds",
			"process_total_cores":        "cores",
			"sustained_cpu_time_ns":      "nanoseconds",
			"sustained_cores":            "cores",
			"background_cpu_time_ns":     "nanoseconds",
			"background_cores":           "cores",
			"collector_cpu_time_ns":      "nanoseconds",
			"collector_cores":            "cores",
			"unattributed_cpu_time_ns":   "nanoseconds",
			"unattributed_cores":         "cores",
			"reconciliation_error_cores": "cores",
			"explained_ratio":            "ratio",
		},
	)
	activity := newWindowTrack(
		model.WindowTrackActivity,
		"活跃执行与等待状态",
		map[string]string{
			"active_executions":  "count",
			"waiting_executions": "count",
		},
	)
	attribution.Segments = clipWindowSegments(segmentation.Segments, bounds)
	activity.Segments = clipWindowSegments(segmentation.Segments, bounds)
	executions := []model.ExecutionAttributionReport{}
	for _, segment := range segmentation.Segments {
		segmentRounds := make([]model.AttributionRound, 0)
		captureGeneration := streamGeneration
		captureGenerationSet := false
		for index, round := range rounds {
			if index < len(segmentation.ByIndex) &&
				segmentation.ByIndex[index] == segment.ID {
				segmentRounds = append(segmentRounds, round)
				if !captureGenerationSet && index < len(origins) {
					if generation := epochGenerations[origins[index].GapEpoch]; generation != "" {
						captureGeneration = generation
						captureGenerationSet = true
					}
				}
			}
		}
		if len(segmentRounds) == 0 {
			continue
		}
		replayed, err := replay.ReplayAttribution(model.AttributionReplayRecord{
			SchemaVersion:       model.AttributionSchemaVersion,
			RuleVersion:         model.AttributionRuleVersion,
			InstanceID:          instanceID,
			CaptureGeneration:   captureGeneration,
			RequestedIntervalNS: int64(time.Second),
			Rounds:              segmentRounds,
		})
		if err != nil {
			continue
		}
		for _, execution := range replayed.Executions {
			if execution.FirstObservedAt.Before(bounds.WindowStart) ||
				execution.LastObservedAt.After(bounds.WindowEnd) ||
				execution.LastObservedAt.Before(execution.FirstObservedAt) {
				continue
			}
			executions = append(executions, execution)
		}
		for _, interval := range replayed.Intervals {
			startAt := interval.StartAt.UTC()
			endAt := interval.EndAt.UTC()
			if startAt.Before(bounds.WindowStart) ||
				endAt.After(bounds.WindowEnd) ||
				!endAt.After(startAt) {
				continue
			}
			startMono, endMono, segmentID, ok := attributionIntervalSpan(
				interval,
				rounds,
				segmentation,
			)
			if !ok {
				continue
			}
			values := attributionIntervalValues(interval)
			details, _ := json.Marshal(interval)
			sample := model.EventWindowSample{
				ID:               fmt.Sprintf("attribution:%s", segmentID),
				CapturedAt:       endAt,
				MonotonicNS:      endMono,
				StartAt:          &startAt,
				EndAt:            &endAt,
				StartMonotonicNS: &startMono,
				EndMonotonicNS:   &endMono,
				Provenance:       model.WindowProvenanceWindowStatistic,
				Source:           "replay_attribution",
				Aggregation:      model.WindowAggregationNone,
				RawSampleCount:   1,
				SegmentID:        segmentID,
				Values:           values,
				Quality: eventWindowQualityFromAttribution(
					interval.Quality,
				),
				Missing: append([]string{}, interval.Quality.Missing...),
				Details: details,
			}
			sample.ID = fmt.Sprintf(
				"attribution:%d:%s",
				interval.Sequence,
				segmentID,
			)
			attribution.Samples = append(attribution.Samples, sample)
			mergeWindowSampleQuality(&attribution.Quality, sample.Quality)
		}
		for _, round := range replayed.Rounds {
			if round.CapturedAt.Before(bounds.WindowStart) ||
				round.CapturedAt.After(bounds.WindowEnd) {
				continue
			}
			values := map[string]float64{}
			if round.Complete {
				values["active_executions"] = float64(len(round.ActiveExecutions))
				waiting := 0
				for _, execution := range round.ActiveExecutions {
					if execution.WaitState == model.WaitStateWaiting {
						waiting++
					}
				}
				values["waiting_executions"] = float64(waiting)
			}
			details, _ := json.Marshal(round)
			sample := model.EventWindowSample{
				ID:             fmt.Sprintf("activity:%d", round.Sequence),
				CapturedAt:     round.CapturedAt.UTC(),
				MonotonicNS:    round.MonotonicNS,
				Provenance:     model.WindowProvenanceOriginal,
				Source:         "replay_attribution",
				Aggregation:    model.WindowAggregationNone,
				RawSampleCount: 1,
				SegmentID:      segment.ID,
				Values:         values,
				Quality: eventWindowQualityFromAttribution(
					round.Quality,
				),
				Missing: append([]string{}, round.Quality.Missing...),
				Details: details,
			}
			activity.Samples = append(activity.Samples, sample)
			mergeWindowSampleQuality(&activity.Quality, sample.Quality)
		}
	}
	sortWindowSamples(attribution.Samples)
	sortWindowSamples(activity.Samples)
	addWindowTrackGaps(&attribution, bounds, postWindowPending)
	addWindowTrackGaps(&activity, bounds, postWindowPending)
	return attribution, activity, executions
}

func attributionIntervalSpan(
	interval model.AttributionIntervalReport,
	rounds []model.AttributionRound,
	segmentation windowSegmentation,
) (int64, int64, string, bool) {
	index, ok := segmentation.IndexBySequence[interval.Sequence]
	if !ok || index <= 0 || index >= len(rounds) {
		return 0, 0, "", false
	}
	segmentID := segmentation.ByIndex[index]
	if segmentID == "" || segmentation.ByIndex[index-1] != segmentID {
		return 0, 0, "", false
	}
	return rounds[index-1].Post.MonotonicNS,
		rounds[index].Pre.MonotonicNS,
		segmentID,
		true
}

func attributionIntervalValues(
	interval model.AttributionIntervalReport,
) map[string]float64 {
	values := map[string]float64{}
	addUint := func(name string, value *uint64) {
		if value != nil {
			values[name] = float64(*value)
		}
	}
	addFloat := func(name string, value *float64) {
		if value != nil {
			values[name] = *value
		}
	}
	addUint("process_total_cpu_time_ns", interval.ProcessTotalCPUTimeNS)
	addFloat("process_total_cores", interval.ProcessTotalCores)
	addUint("sustained_cpu_time_ns", interval.SustainedCPUTimeNS)
	addFloat("sustained_cores", interval.SustainedCores)
	addUint("background_cpu_time_ns", interval.BackgroundCPUTimeNS)
	addFloat("background_cores", interval.BackgroundCores)
	addUint("collector_cpu_time_ns", interval.CollectorCPUTimeNS)
	addFloat("collector_cores", interval.CollectorCores)
	addUint("unattributed_cpu_time_ns", interval.UnattributedCPUTimeNS)
	addFloat("unattributed_cores", interval.UnattributedCores)
	addFloat("reconciliation_error_cores", interval.ReconciliationErrorCores)
	addFloat("explained_ratio", interval.ExplainedRatio)
	return values
}

func buildAttributionSegments(
	rounds []model.AttributionRound,
	origins []streamOrigin,
	epochReasons map[int][]string,
) windowSegmentation {
	builder := newWindowSegmentBuilder("attribution", len(rounds), true)
	for index, round := range rounds {
		reasons := []string{}
		if index > 0 && index-1 < len(origins) && index < len(origins) {
			reasons = attributionSegmentBreakReasons(
				rounds[index-1],
				round,
				origins[index-1],
				origins[index],
				epochReasons,
			)
		}
		builder.Add(
			index,
			round.Activity.CapturedAt,
			round.Activity.MonotonicNS,
			round.Sequence,
			reasons,
		)
	}
	return builder.Build()
}

func attributionSegmentBreakReasons(
	previous model.AttributionRound,
	current model.AttributionRound,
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
	reasons = append(reasons, current.Pre.Quality.Flags...)
	reasons = append(reasons, current.Activity.Quality.Flags...)
	reasons = append(reasons, current.Post.Quality.Flags...)
	if current.Activity.MonotonicNS <= previous.Activity.MonotonicNS ||
		current.Pre.MonotonicNS <= previous.Post.MonotonicNS {
		reasons = append(reasons, model.FlagMonotonicRegression)
	} else if current.Pre.MonotonicNS-previous.Post.MonotonicNS >
		int64(2*time.Second) {
		reasons = append(reasons, model.FlagSamplingGap)
	}
	if previous.Post.PID != current.Pre.PID ||
		!sameUint64Pointer(
			previous.Post.ProcessStartTimeTicks,
			current.Pre.ProcessStartTimeTicks,
		) {
		reasons = append(reasons, model.FlagProcessRestarted)
	}
	if previous.Post.ProcessCPUTicks != nil &&
		current.Pre.ProcessCPUTicks != nil &&
		*current.Pre.ProcessCPUTicks < *previous.Post.ProcessCPUTicks {
		reasons = append(reasons, model.FlagProcessCounterRegression)
	}
	if previous.Post.ClockTicksPerSecond != nil &&
		current.Pre.ClockTicksPerSecond != nil &&
		*previous.Post.ClockTicksPerSecond !=
			*current.Pre.ClockTicksPerSecond {
		reasons = append(reasons, model.FlagClockTickChanged)
	}
	previousThreads := make(map[int]model.ThreadCPUSnapshot, len(previous.Post.Threads))
	for _, thread := range previous.Post.Threads {
		previousThreads[thread.TID] = thread
	}
	for _, thread := range current.Pre.Threads {
		prior, ok := previousThreads[thread.TID]
		if !ok {
			continue
		}
		if prior.StartTimeTicks != nil && thread.StartTimeTicks != nil &&
			*prior.StartTimeTicks != *thread.StartTimeTicks {
			reasons = append(
				reasons,
				model.AttributionFlagThreadIdentityChanged,
			)
		}
		if optionalUint64Regressed(prior.CPUTimeNS, thread.CPUTimeNS) ||
			optionalUint64Regressed(
				prior.RunQueueWaitNS,
				thread.RunQueueWaitNS,
			) {
			reasons = append(
				reasons,
				model.AttributionFlagThreadCounterRegression,
			)
		}
	}
	return uniqueWindowBreakReasons(reasons)
}

func eventWindowQualityFromSignal(value model.SignalQuality) model.EventWindowQuality {
	return model.EventWindowQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
	}
}

func eventWindowQualityFromAttribution(
	value model.AttributionQuality,
) model.EventWindowQuality {
	return model.EventWindowQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
	}
}
