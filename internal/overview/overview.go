package overview

import (
	"sort"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/replay"
)

const (
	StatusNormal       = "normal"
	StatusAbnormal     = "abnormal"
	StatusOffline      = "offline"
	StatusStale        = "stale"
	StatusRecovered    = "recovered"
	StatusNeverSampled = "never_sampled"

	TrendWindowMinutes = 15

	staleAfter           = 30 * time.Second
	recentRecoveryMaxAge = 24 * time.Hour
	trendResolution      = 15 * time.Second
	maxReportedGaps      = 50
)

type Batch struct {
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	Quality           protocol.Quality
	Observations      *protocol.Observations
}

type Input struct {
	Now                 time.Time
	InstanceID          string
	TargetDatabase      string
	LatestCollectedAt   *time.Time
	LatestObservationAt *time.Time
	LatestQuality       *protocol.Quality
	Current             *lifecycle.CurrentState
	ActiveEvent         *lifecycle.EventSummary
	LastRecoveredEvent  *lifecycle.EventSummary
	Batches             []Batch
}

type Result struct {
	Status             string              `json:"status"`
	StatusReason       string              `json:"status_reason"`
	Trend              Trend               `json:"trend"`
	Gaps               []Gap               `json:"gaps"`
	SamplingQuality    SamplingQuality     `json:"sampling_quality"`
	ApplicationSummary *ApplicationSummary `json:"application_summary,omitempty"`
}

type SamplingQuality struct {
	Status    string     `json:"status"`
	Flags     []string   `json:"flags"`
	GapCount  int        `json:"gap_count"`
	LastGapAt *time.Time `json:"last_gap_at,omitempty"`
}

type Gap struct {
	From    *time.Time `json:"from,omitempty"`
	To      time.Time  `json:"to"`
	Reasons []string   `json:"reasons"`
}

type Trend struct {
	WindowMinutes     int                    `json:"window_minutes"`
	ResolutionSeconds int                    `json:"resolution_seconds"`
	From              time.Time              `json:"from"`
	To                time.Time              `json:"to"`
	CPU               []CPUTrendPoint        `json:"cpu"`
	TargetWorkload    []WorkloadTrendPoint   `json:"target_workload"`
	Activity          []ActivityTrendPoint   `json:"activity"`
	ActiveExecutions  []ActiveExecutionPoint `json:"active_executions"`
}

type CPUTrendPoint struct {
	At               time.Time        `json:"at"`
	MySQLCores       *float64         `json:"mysql_cores,omitempty"`
	LogicalCPUs      *int             `json:"logical_cpus,omitempty"`
	EffectiveCores   *float64         `json:"effective_cores,omitempty"`
	MySQLUtilization *float64         `json:"mysql_utilization,omitempty"`
	CapacityTrusted  bool             `json:"capacity_trusted"`
	Quality          model.CPUQuality `json:"quality"`
}

type WorkloadTrendPoint struct {
	At                    time.Time           `json:"at"`
	CompletionsPerSecond  *float64            `json:"completions_per_second,omitempty"`
	RowsExaminedPerSecond *float64            `json:"rows_examined_per_second,omitempty"`
	ErrorsPerSecond       *float64            `json:"errors_per_second,omitempty"`
	TargetDigestCount     int                 `json:"target_digest_count"`
	Quality               model.DigestQuality `json:"quality"`
}

type ActivityTrendPoint struct {
	At                     time.Time                    `json:"at"`
	ThreadsRunning         *uint64                      `json:"threads_running,omitempty"`
	ThreadsConnected       *uint64                      `json:"threads_connected,omitempty"`
	MaxConnections         *uint64                      `json:"max_connections,omitempty"`
	RowLockWaits           *uint64                      `json:"row_lock_waits,omitempty"`
	ConnectionUtilization  *float64                     `json:"connection_utilization,omitempty"`
	ConnectionRefusalTotal *uint64                      `json:"connection_refusal_total,omitempty"`
	ConnectionRefusalState model.ConnectionRefusalState `json:"connection_refusal_state,omitempty"`
	ConnectionRefusalDelta *uint64                      `json:"connection_refusal_delta,omitempty"`
	IO                     *model.SignalIOReport        `json:"io,omitempty"`
	Quality                model.SignalQuality          `json:"quality"`
}

type ActiveExecutionPoint struct {
	At               time.Time                `json:"at"`
	ActiveExecutions *int                     `json:"active_executions,omitempty"`
	Quality          model.AttributionQuality `json:"quality"`
}

type ApplicationSummary struct {
	Enabled       bool                        `json:"enabled"`
	Status        string                      `json:"status"`
	Freshness     string                      `json:"freshness"`
	BindingStatus string                      `json:"binding_status,omitempty"`
	Groups        *lifecycle.AppGroupsReading `json:"groups,omitempty"`
	PoolCount     int                         `json:"pool_count"`
}

type indexedBatch struct {
	index int
	batch Batch
}

func Analyze(input Input) Result {
	now := input.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	from := now.Add(-TrendWindowMinutes * time.Minute)
	batches := append([]Batch{}, input.Batches...)
	sort.SliceStable(batches, func(i, j int) bool {
		left := batches[i]
		right := batches[j]
		if !left.CollectedAt.Equal(right.CollectedAt) {
			return left.CollectedAt.Before(right.CollectedAt)
		}
		if left.MonotonicNS != right.MonotonicNS {
			return left.MonotonicNS < right.MonotonicNS
		}
		if left.CaptureGeneration != right.CaptureGeneration {
			return left.CaptureGeneration < right.CaptureGeneration
		}
		return left.Sequence < right.Sequence
	})

	epochs := batchEpochs(batches)
	gaps := collectGaps(batches, from)
	latestGapAt := (*time.Time)(nil)
	if len(gaps) > 0 {
		value := gaps[len(gaps)-1].To.UTC()
		latestGapAt = &value
	}
	gapCount := len(gaps)
	if len(gaps) > maxReportedGaps {
		gaps = append([]Gap{}, gaps[len(gaps)-maxReportedGaps:]...)
	}
	trend := Trend{
		WindowMinutes:     TrendWindowMinutes,
		ResolutionSeconds: int(trendResolution / time.Second),
		From:              from,
		To:                now,
		CPU:               cpuTrend(input, batches, epochs, from, now),
		TargetWorkload:    workloadTrend(input, batches, epochs, from, now),
		Activity:          activityTrend(batches, epochs, from, now),
		ActiveExecutions:  activeExecutionTrend(batches, from, now),
	}
	return Result{
		Status:             status(input, now),
		StatusReason:       statusReason(input, now),
		Trend:              trend,
		Gaps:               gaps,
		SamplingQuality:    samplingQuality(input.LatestQuality, gapCount, latestGapAt),
		ApplicationSummary: applicationSummary(input.Current),
	}
}

func status(input Input, now time.Time) string {
	if input.LatestCollectedAt == nil {
		return StatusNeverSampled
	}
	if input.LatestQuality != nil {
		if hasFlag(input.LatestQuality.Flags, "database_disconnected") ||
			hasFlag(input.LatestQuality.Flags, "collection_failed") {
			return StatusOffline
		}
	}
	if !now.Before(input.LatestCollectedAt.Add(staleAfter)) {
		return StatusStale
	}
	if input.ActiveEvent != nil {
		return StatusAbnormal
	}
	if input.Current != nil && input.Current.State == "unconfirmed" {
		return StatusAbnormal
	}
	if input.LatestObservationAt == nil {
		return StatusNeverSampled
	}
	if !now.Before(input.LatestObservationAt.Add(staleAfter)) {
		return StatusStale
	}
	if input.LastRecoveredEvent != nil &&
		input.LastRecoveredEvent.RecoveredAt != nil &&
		!input.LastRecoveredEvent.RecoveredAt.Before(now.Add(-recentRecoveryMaxAge)) &&
		!input.LastRecoveredEvent.RecoveredAt.After(now) {
		return StatusRecovered
	}
	return StatusNormal
}

func statusReason(input Input, now time.Time) string {
	state := status(input, now)
	switch state {
	case StatusNeverSampled:
		if input.LatestCollectedAt == nil {
			return "never_sampled"
		}
		return "no_observation"
	case StatusOffline:
		if input.LatestQuality != nil {
			if hasFlag(input.LatestQuality.Flags, "database_disconnected") {
				return "database_disconnected"
			}
			if hasFlag(input.LatestQuality.Flags, "collection_failed") {
				return "collection_failed"
			}
		}
		return "offline"
	case StatusStale:
		if input.LatestCollectedAt != nil &&
			!now.Before(input.LatestCollectedAt.Add(staleAfter)) {
			return "heartbeat_stale"
		}
		return "observation_stale"
	case StatusAbnormal:
		if input.ActiveEvent != nil {
			switch input.ActiveEvent.Symptom {
			case "cpu", "lock", "connection", "io", "workload", "app_pool", "app_threads":
				return "active_event_" + input.ActiveEvent.Symptom
			default:
				return "active_event_unknown"
			}
		}
		return "unconfirmed_observation"
	case StatusRecovered:
		return "recent_recovery"
	default:
		return "no_recent_event"
	}
}

func samplingQuality(
	latest *protocol.Quality,
	gapCount int,
	lastGapAt *time.Time,
) SamplingQuality {
	result := SamplingQuality{
		Status:    "unknown",
		Flags:     []string{},
		GapCount:  gapCount,
		LastGapAt: cloneTime(lastGapAt),
	}
	if latest != nil {
		result.Status = latest.Status
		result.Flags = append([]string{}, latest.Flags...)
	}
	return result
}

func applicationSummary(current *lifecycle.CurrentState) *ApplicationSummary {
	if current == nil || current.Application == nil {
		return nil
	}
	app := current.Application
	summary := &ApplicationSummary{
		Enabled:       app.Enabled,
		Status:        app.Status,
		Freshness:     app.Freshness,
		BindingStatus: app.BindingStatus,
		PoolCount:     len(app.Pools),
	}
	if app.Groups != nil {
		groups := *app.Groups
		summary.Groups = &groups
	}
	return summary
}

func batchEpochs(batches []Batch) []int {
	epochs := make([]int, len(batches))
	epoch := 0
	for index, batch := range batches {
		if index > 0 && batchHasContinuityBreak(batches[index-1], batch) {
			epoch++
		}
		epochs[index] = epoch
	}
	return epochs
}

func batchHasContinuityBreak(previous, current Batch) bool {
	if current.CaptureGeneration != previous.CaptureGeneration {
		return true
	}
	if current.MonotonicNS < previous.MonotonicNS {
		return true
	}
	if current.Sequence <= previous.Sequence ||
		current.Sequence > previous.Sequence+1 {
		return true
	}
	return hasGapFlag(current.Quality.Flags)
}

func hasGapFlag(flags []string) bool {
	for _, flag := range flags {
		switch flag {
		case "sampling_gap",
			"collection_failed",
			"database_disconnected",
			"clock_uncertain",
			"server_generation_changed":
			return true
		}
	}
	return false
}

func collectGaps(batches []Batch, from time.Time) []Gap {
	result := []Gap{}
	for index, batch := range batches {
		reasons := make([]string, 0, 3)
		if index > 0 {
			previous := batches[index-1]
			if batch.CaptureGeneration == previous.CaptureGeneration &&
				batch.Sequence > previous.Sequence+1 {
				reasons = append(reasons, "missing_sequence")
			}
			if batch.CaptureGeneration == previous.CaptureGeneration &&
				batch.MonotonicNS < previous.MonotonicNS {
				reasons = append(reasons, "monotonic_regression")
			}
		}
		for _, flag := range batch.Quality.Flags {
			switch flag {
			case "sampling_gap",
				"collection_failed",
				"database_disconnected",
				"clock_uncertain",
				"server_generation_changed":
				reasons = append(reasons, flag)
			}
		}
		reasons = uniqueStrings(reasons)
		if len(reasons) == 0 || batch.CollectedAt.Before(from) {
			continue
		}
		var previousAt *time.Time
		if index > 0 {
			value := batches[index-1].CollectedAt.UTC()
			previousAt = &value
		}
		result = append(result, Gap{
			From:    previousAt,
			To:      batch.CollectedAt.UTC(),
			Reasons: reasons,
		})
	}
	return result
}

func cpuTrend(
	input Input,
	batches []Batch,
	epochs []int,
	from time.Time,
	to time.Time,
) []CPUTrendPoint {
	segments := streamSegments(batches, epochs, func(batch Batch) bool {
		return batch.Observations != nil && batch.Observations.CPU != nil
	})
	points := []CPUTrendPoint{}
	for _, segment := range segments {
		samples := make([]model.CPUSample, 0, len(segment))
		for index, item := range segment {
			sample := *item.batch.Observations.CPU
			sample.Sequence = uint64(index + 1)
			sample.ActualIntervalNS = nil
			samples = append(samples, sample)
		}
		record := model.CPUReplayRecord{
			SchemaVersion:       model.CPUSchemaVersion,
			RuleVersion:         model.CPURuleVersion,
			InstanceID:          validIdentity(input.InstanceID, "overview-instance"),
			CaptureGeneration:   validIdentity(segment[0].batch.CaptureGeneration, "overview-segment"),
			RequestedIntervalNS: maxIntervalNS(samplesMonotonic(samples)),
			Samples:             samples,
		}
		report, err := replay.ReplayCPU(record)
		if err != nil {
			continue
		}
		for index, interval := range report.Intervals {
			at := interval.EndAt.UTC()
			if at.Before(from) || at.After(to) || index+1 >= len(segment) {
				continue
			}
			quality := cloneCPUQuality(interval.Quality)
			mergeQualityFlags(&quality.Flags, segment[index+1].batch.Quality.Flags)
			mergeQualityFlags(&quality.Flags, segment[index+1].batch.Observations.CPU.Quality.Flags)
			if len(quality.Flags) > 0 && quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
			if interval.MySQL.Cores == nil &&
				interval.Capacity.EffectiveCores == nil &&
				interval.Capacity.MySQLUtilization == nil {
				continue
			}
			points = append(points, CPUTrendPoint{
				At:               at,
				MySQLCores:       cloneFloat(interval.MySQL.Cores),
				LogicalCPUs:      cloneInt(interval.Host.LogicalCPUs),
				EffectiveCores:   cloneFloat(interval.Capacity.EffectiveCores),
				MySQLUtilization: cloneFloat(interval.Capacity.MySQLUtilization),
				CapacityTrusted:  interval.Capacity.Trusted,
				Quality:          quality,
			})
		}
	}
	return compactPoints(
		points,
		func(point CPUTrendPoint) time.Time { return point.At },
		from,
		func(point CPUTrendPoint) float64 {
			if point.MySQLUtilization == nil {
				return -1
			}
			return *point.MySQLUtilization
		},
	)
}

func workloadTrend(
	input Input,
	batches []Batch,
	epochs []int,
	from time.Time,
	to time.Time,
) []WorkloadTrendPoint {
	segments := streamSegments(batches, epochs, func(batch Batch) bool {
		return batch.Observations != nil && batch.Observations.Digest != nil
	})
	points := []WorkloadTrendPoint{}
	for _, segment := range segments {
		if len(segment) < 2 {
			continue
		}
		samples := make([]model.DigestSample, 0, len(segment))
		for index, item := range segment {
			sample := *item.batch.Observations.Digest
			sample.Sequence = uint64(index + 1)
			sample.ActualIntervalNS = nil
			samples = append(samples, sample)
		}
		record := model.DigestReplayRecord{
			SchemaVersion:       model.DigestSchemaVersion,
			RuleVersion:         model.DigestRuleVersion,
			InstanceID:          validIdentity(input.InstanceID, "overview-instance"),
			CaptureGeneration:   validIdentity(segment[0].batch.CaptureGeneration, "overview-segment"),
			TargetDatabase:      validIdentity(input.TargetDatabase, "overview_database"),
			RequestedIntervalNS: maxIntervalNS(samplesMonotonicDigest(samples)),
			Samples:             samples,
		}
		report, err := replay.ReplayDigest(record)
		if err != nil {
			continue
		}
		for index, interval := range report.Intervals {
			at := interval.EndAt.UTC()
			if at.Before(from) || at.After(to) || index+1 >= len(segment) {
				continue
			}
			if interval.ActualIntervalNS == nil ||
				hasAnyFlag(interval.Quality.Flags,
					model.DigestFlagBaselineRebuilt,
					model.DigestFlagCounterRegression,
					model.DigestFlagIncompleteSnapshot,
					model.DigestFlagMonotonicRegression,
					model.DigestFlagSamplingGap,
					model.DigestFlagServerGenerationChanged,
				) {
				continue
			}
			var completions, rowsExamined, errorsPerSecond float64
			targetCount := 0
			for _, template := range interval.Templates {
				if template.Scope != model.DigestScopeTarget || template.Metrics == nil {
					continue
				}
				targetCount++
				completions += template.Metrics.CompletionsPerSecond
				rowsExamined += template.Metrics.RowsExaminedPerSecond
				errorsPerSecond += template.Metrics.ErrorsPerSecond
			}
			quality := interval.Quality
			quality.Flags = append([]string{}, interval.Quality.Flags...)
			quality.Missing = append([]string{}, interval.Quality.Missing...)
			mergeQualityFlags(&quality.Flags, segment[index+1].batch.Quality.Flags)
			mergeQualityFlags(&quality.Flags, segment[index+1].batch.Observations.Digest.Quality.Flags)
			if len(quality.Flags) > 0 && quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
			points = append(points, WorkloadTrendPoint{
				At:                    at,
				CompletionsPerSecond:  floatPointer(completions),
				RowsExaminedPerSecond: floatPointer(rowsExamined),
				ErrorsPerSecond:       floatPointer(errorsPerSecond),
				TargetDigestCount:     targetCount,
				Quality:               quality,
			})
		}
	}
	return compactPoints(
		points,
		func(point WorkloadTrendPoint) time.Time { return point.At },
		from,
		func(point WorkloadTrendPoint) float64 { return 0 },
	)
}

func activityTrend(
	batches []Batch,
	epochs []int,
	from time.Time,
	to time.Time,
) []ActivityTrendPoint {
	segments := streamSegments(batches, epochs, func(batch Batch) bool {
		return batch.Observations != nil && batch.Observations.Signal != nil
	})
	points := []ActivityTrendPoint{}
	for _, segment := range segments {
		samples := make([]model.SignalSample, 0, len(segment))
		for index, item := range segment {
			sample := *item.batch.Observations.Signal
			sample.Sequence = uint64(index + 1)
			sample.ActualIntervalNS = nil
			samples = append(samples, sample)
		}
		record := model.SignalReplayRecord{
			SchemaVersion:       model.SignalSchemaVersion,
			RuleVersion:         model.SignalRuleVersion,
			InstanceID:          "overview-instance",
			CaptureGeneration:   validIdentity(segment[0].batch.CaptureGeneration, "overview-segment"),
			RequestedIntervalNS: maxIntervalNS(samplesMonotonicSignal(samples)),
			Samples:             samples,
		}
		report, err := replay.ReplaySignal(record)
		if err != nil {
			continue
		}
		for index, snapshot := range report.Snapshots {
			at := snapshot.CapturedAt.UTC()
			if at.Before(from) || at.After(to) || index >= len(segment) {
				continue
			}
			quality := snapshot.Quality
			quality.Flags = append([]string{}, snapshot.Quality.Flags...)
			quality.Missing = append([]string{}, snapshot.Quality.Missing...)
			mergeQualityFlags(&quality.Flags, segment[index].batch.Quality.Flags)
			mergeQualityFlags(&quality.Flags, segment[index].batch.Observations.Signal.Quality.Flags)
			if len(quality.Flags) > 0 && quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
			ioReport := snapshot.IO
			ioReport.Quality = model.SignalQuality{
				Status:  ioReport.Quality.Status,
				Flags:   append([]string{}, ioReport.Quality.Flags...),
				Missing: append([]string{}, ioReport.Quality.Missing...),
				GapNS:   ioReport.Quality.GapNS,
			}
			points = append(points, ActivityTrendPoint{
				At:                     at,
				ThreadsRunning:         cloneUint64(snapshot.Global.ThreadsRunning),
				ThreadsConnected:       cloneUint64(snapshot.Global.ThreadsConnected),
				MaxConnections:         cloneUint64(snapshot.Global.MaxConnections),
				RowLockWaits:           cloneUint64(snapshot.RowLocks.CurrentWaits),
				ConnectionUtilization:  cloneFloat(snapshot.Connection.ConnectionUtilization),
				ConnectionRefusalTotal: cloneUint64(snapshot.Connection.ConnectionRefusalTotal),
				ConnectionRefusalState: snapshot.Connection.ConnectionRefusalState,
				ConnectionRefusalDelta: cloneUint64(snapshot.Connection.ConnectionRefusalDelta),
				IO:                     &ioReport,
				Quality:                quality,
			})
		}
	}
	return compactPoints(
		points,
		func(point ActivityTrendPoint) time.Time { return point.At },
		from,
		func(point ActivityTrendPoint) float64 { return 0 },
	)
}

func activeExecutionTrend(
	batches []Batch,
	from time.Time,
	to time.Time,
) []ActiveExecutionPoint {
	points := []ActiveExecutionPoint{}
	for _, batch := range batches {
		if batch.Observations == nil || batch.Observations.Attribution == nil {
			continue
		}
		if hasGapFlag(batch.Quality.Flags) {
			continue
		}
		round := batch.Observations.Attribution
		at := round.Activity.CapturedAt.UTC()
		if at.Before(from) || at.After(to) ||
			!round.Activity.Complete ||
			round.Activity.Access != model.AccessOK {
			continue
		}
		count := 0
		for _, thread := range round.Activity.Threads {
			count += len(thread.Statements)
		}
		quality := cloneAttributionQuality(round.Activity.Quality)
		mergeQualityFlags(&quality.Flags, batch.Quality.Flags)
		points = append(points, ActiveExecutionPoint{
			At:               at,
			ActiveExecutions: intPointer(count),
			Quality:          quality,
		})
	}
	return compactPoints(
		points,
		func(point ActiveExecutionPoint) time.Time { return point.At },
		from,
		func(point ActiveExecutionPoint) float64 { return 0 },
	)
}

func streamSegments(
	batches []Batch,
	epochs []int,
	accept func(Batch) bool,
) [][]indexedBatch {
	segments := [][]indexedBatch{}
	current := []indexedBatch{}
	currentEpoch := -1
	currentGeneration := ""
	var lastMonotonic int64
	for index, batch := range batches {
		if !accept(batch) {
			continue
		}
		start := len(current) == 0 ||
			epochs[index] != currentEpoch ||
			batch.CaptureGeneration != currentGeneration ||
			batch.MonotonicNS <= lastMonotonic
		if start && len(current) > 0 {
			segments = append(segments, current)
			current = nil
		}
		current = append(current, indexedBatch{index: index, batch: batch})
		currentEpoch = epochs[index]
		currentGeneration = batch.CaptureGeneration
		lastMonotonic = batch.MonotonicNS
	}
	if len(current) > 0 {
		segments = append(segments, current)
	}
	return segments
}

func compactPoints[T any](
	points []T,
	at func(T) time.Time,
	from time.Time,
	dominance func(T) float64,
) []T {
	if len(points) == 0 {
		return []T{}
	}
	buckets := make(map[int]T, len(points))
	weights := make(map[int]float64, len(points))
	for _, point := range points {
		offset := at(point).UTC().Sub(from)
		if offset < 0 {
			offset = 0
		}
		bucket := int(offset / trendResolution)
		weight := dominance(point)
		if _, exists := buckets[bucket]; !exists || weight >= weights[bucket] {
			buckets[bucket] = point
			weights[bucket] = weight
		}
	}
	keys := make([]int, 0, len(buckets))
	for key := range buckets {
		keys = append(keys, key)
	}
	sort.Ints(keys)
	result := make([]T, 0, len(keys))
	for _, key := range keys {
		result = append(result, buckets[key])
	}
	return result
}

func maxIntervalNS(monotonic []int64) int64 {
	var maxValue int64 = 1
	for index := 1; index < len(monotonic); index++ {
		delta := monotonic[index] - monotonic[index-1]
		if delta > maxValue {
			maxValue = delta
		}
	}
	return maxValue
}

func samplesMonotonic(samples []model.CPUSample) []int64 {
	values := make([]int64, len(samples))
	for index, sample := range samples {
		values[index] = sample.MonotonicNS
	}
	return values
}

func samplesMonotonicDigest(samples []model.DigestSample) []int64 {
	values := make([]int64, len(samples))
	for index, sample := range samples {
		values[index] = sample.MonotonicNS
	}
	return values
}

func samplesMonotonicSignal(samples []model.SignalSample) []int64 {
	values := make([]int64, len(samples))
	for index, sample := range samples {
		values[index] = sample.MonotonicNS
	}
	return values
}

func mergeQualityFlags(target *[]string, values []string) {
	seen := make(map[string]struct{}, len(*target)+len(values))
	result := make([]string, 0, len(*target)+len(values))
	for _, value := range append(append([]string{}, *target...), values...) {
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	*target = result
}

func hasAnyFlag(flags []string, wanted ...string) bool {
	for _, value := range flags {
		for _, candidate := range wanted {
			if value == candidate {
				return true
			}
		}
	}
	return false
}

func hasFlag(flags []string, wanted string) bool {
	for _, value := range flags {
		if value == wanted {
			return true
		}
	}
	return false
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func validIdentity(value, fallback string) string {
	if value == "" {
		return fallback
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if (current >= 'a' && current <= 'z') ||
			(current >= 'A' && current <= 'Z') ||
			(current >= '0' && current <= '9') ||
			(index > 0 && index < len(value)-1 &&
				(current == '.' || current == '_' || current == ':' || current == '-')) {
			continue
		}
		return fallback
	}
	return value
}

func cloneCPUQuality(value model.CPUQuality) model.CPUQuality {
	output := value
	output.Flags = append([]string{}, value.Flags...)
	output.Missing = append([]string{}, value.Missing...)
	output.GapNS = cloneInt64(value.GapNS)
	return output
}

func cloneAttributionQuality(value model.AttributionQuality) model.AttributionQuality {
	output := value
	output.Flags = append([]string{}, value.Flags...)
	output.Missing = append([]string{}, value.Missing...)
	output.GapNS = cloneInt64(value.GapNS)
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

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := value.UTC()
	return &copyValue
}

func floatPointer(value float64) *float64 {
	return &value
}

func intPointer(value int) *int {
	return &value
}
