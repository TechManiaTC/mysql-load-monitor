package replay

import (
	"fmt"
	"sort"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

const (
	baselineLookbackDuration = 15 * time.Minute
	baselineRecentIsolation  = 30 * time.Second
	baselineMinWindows       = 12
	baselineCPUAbsoluteMin   = 0.5
	baselineCapacityTrigger  = 0.85
	baselineRecoveryDuration = 60 * time.Second
)

func ReplayBaseline(value model.BaselineReplayRecord) (model.BaselineReplayReport, error) {
	if err := recordpkg.ValidateBaseline(value); err != nil {
		return model.BaselineReplayReport{}, err
	}
	report := model.BaselineReplayReport{
		SchemaVersion:        value.SchemaVersion,
		RuleVersion:          value.RuleVersion,
		InstanceID:           value.InstanceID,
		CaptureGeneration:    value.CaptureGeneration,
		ComparableWindowNS:   baselineComparableWindowNS,
		CPUIntervals:         []model.BaselineCPUInterval{},
		AttributionIntervals: []model.AttributionIntervalReport{},
		SignalSnapshots:      []model.BaselineSignalSnapshot{},
		TemplateWindows:      []model.BaselineTemplateWindow{},
		Snapshots:            []model.BaselineSnapshot{},
		Branches:             []model.BaselineBranch{},
		Observations:         []model.BaselineObservation{},
		Events:               []model.BaselineEvent{},
		ShortPeaks:           []model.BaselineShortPeak{},
		Recoveries:           []model.BaselineRecovery{},
		Scenes:               []model.BaselineScene{},
		Timeline:             []model.BaselineTimelineEntry{},
	}
	var cpuReport *model.CPUReplayReport
	if value.CPU != nil {
		replayed, err := ReplayCPU(*value.CPU)
		if err != nil {
			return model.BaselineReplayReport{}, err
		}
		cpuReport = &replayed
	}
	var signalReport *model.SignalReplayReport
	if value.Signal != nil {
		replayed, err := ReplaySignal(*value.Signal)
		if err != nil {
			return model.BaselineReplayReport{}, err
		}
		signalReport = &replayed
	}
	var digestReport *model.DigestReplayReport
	if value.Digest != nil {
		replayed, err := ReplayDigest(*value.Digest)
		if err != nil {
			return model.BaselineReplayReport{}, err
		}
		digestReport = &replayed
	}
	var attributionReport *model.AttributionReplayReport
	if value.Attribution != nil {
		replayed, err := ReplayAttribution(*value.Attribution)
		if err != nil {
			return model.BaselineReplayReport{}, err
		}
		attributionReport = &replayed
	}
	sampling := prepareBaselineSampling(
		value,
		cpuReport,
		signalReport,
		digestReport,
	)
	report.Sampling = sampling.report
	samplingNodes := sampling.nodes
	runtime := newBaselineRuntime(value, &report)
	runtime.attributionReport = attributionReport
	if attributionReport != nil {
		report.AttributionIntervals = append(
			[]model.AttributionIntervalReport{},
			attributionReport.Intervals...,
		)
	}
	nodes := append([]baselineNode{}, samplingNodes...)
	if cpuReport != nil {
		lastOrderMonoNS := int64(0)
		hasOrderMonoNS := false
		continuity := baselineMonoContinuity{}
		for index, interval := range cpuReport.Intervals {
			startMonoNS := value.CPU.Samples[index].MonotonicNS
			endMonoNS := value.CPU.Samples[index+1].MonotonicNS
			orderMonoNS := endMonoNS
			if hasOrderMonoNS && orderMonoNS < lastOrderMonoNS {
				orderMonoNS = lastOrderMonoNS
			}
			lastOrderMonoNS = orderMonoNS
			hasOrderMonoNS = true
			rawValid := cpuIntervalValidForState(*value.CPU, index, interval)
			valid, continuityReason, _ := continuity.observe(
				startMonoNS,
				endMonoNS,
				rawValid,
			)
			gapReason := ""
			if !valid {
				gapReason = cpuGapReason(interval)
				if gapReason == "invalid_interval" &&
					value.CPU.Samples[index+1].Sequence !=
						value.CPU.Samples[index].Sequence+1 {
					gapReason = model.FlagSamplingGap
				}
				if continuityReason != "" {
					gapReason = continuityReason
				}
			}
			report.CPUIntervals = append(report.CPUIntervals, model.BaselineCPUInterval{
				ID:  fmt.Sprintf("cpu-%d", interval.Sequence),
				CPU: interval,
			})
			nodes = append(nodes, baselineNode{
				orderMonoNS: orderMonoNS,
				startMonoNS: startMonoNS,
				endMonoNS:   endMonoNS,
				priority:    3,
				kind:        baselineNodeCPU,
				index:       len(report.CPUIntervals) - 1,
				cpuValid:    valid,
				gapReason:   gapReason,
			})
		}
	}
	if signalReport != nil {
		lastOrderMonoNS := int64(0)
		hasOrderMonoNS := false
		for _, snapshot := range signalReport.Snapshots {
			orderMonoNS := snapshot.MonotonicNS
			if hasOrderMonoNS && orderMonoNS < lastOrderMonoNS {
				orderMonoNS = lastOrderMonoNS
			}
			lastOrderMonoNS = orderMonoNS
			hasOrderMonoNS = true
			report.SignalSnapshots = append(report.SignalSnapshots, model.BaselineSignalSnapshot{
				ID:     fmt.Sprintf("signal-%d", snapshot.Sequence),
				Signal: snapshot,
			})
			nodes = append(nodes, baselineNode{
				orderMonoNS: orderMonoNS,
				startMonoNS: snapshot.MonotonicNS,
				endMonoNS:   snapshot.MonotonicNS,
				priority:    1,
				kind:        baselineNodeSignal,
				index:       len(report.SignalSnapshots) - 1,
			})
		}
	}
	if digestReport != nil {
		var windowSpans []baselineSpan
		report.TemplateWindows, windowSpans = buildBaselineTemplateWindows(
			*digestReport,
			value.Digest.Samples,
			sampling,
		)
		lastOrderMonoNS := int64(0)
		hasOrderMonoNS := false
		for index := range report.TemplateWindows {
			span := windowSpans[index]
			orderMonoNS := span.endNS
			if hasOrderMonoNS && orderMonoNS < lastOrderMonoNS {
				orderMonoNS = lastOrderMonoNS
			}
			lastOrderMonoNS = orderMonoNS
			hasOrderMonoNS = true
			nodes = append(nodes, baselineNode{
				orderMonoNS: orderMonoNS,
				startMonoNS: span.startNS,
				endMonoNS:   span.endNS,
				priority:    2,
				kind:        baselineNodeDigest,
				index:       index,
			})
		}
	}
	sort.SliceStable(nodes, func(i, j int) bool {
		if nodes[i].orderMonoNS != nodes[j].orderMonoNS {
			return nodes[i].orderMonoNS < nodes[j].orderMonoNS
		}
		if nodes[i].priority != nodes[j].priority {
			return nodes[i].priority < nodes[j].priority
		}
		return nodes[i].index < nodes[j].index
	})
	for _, node := range nodes {
		runtime.processNode(node)
	}
	finalizeBaselineScenes(&report, nodes, runtime.sceneTimings)
	return report, nil
}

func cpuHealthyForRecovery(
	interval model.CPUIntervalReport,
	snapshot *model.BaselineSnapshot,
	relative statsResult,
	queuePressure bool,
) bool {
	if interval.MySQL.Cores == nil {
		return false
	}
	if interval.Capacity.Trusted && interval.Capacity.MySQLUtilization != nil {
		if *interval.Capacity.MySQLUtilization < 0.70 && !relative.Triggered {
			return true
		}
		if snapshot.CPUReady && !relative.Triggered {
			maximum := snapshot.CPUValues[0]
			for _, value := range snapshot.CPUValues[1:] {
				if value > maximum {
					maximum = value
				}
			}
			if *interval.MySQL.Cores <= maximum+1e-12 {
				return true
			}
		}
		return false
	}
	return snapshot.CPUReady && !relative.Triggered && !queuePressure
}

func cpuGapReason(interval model.CPUIntervalReport) string {
	for _, flag := range interval.Quality.Flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagBootGenerationChanged,
			model.FlagProcessCounterRegression:
			return flag
		}
	}
	return "invalid_interval"
}

func cpuIntervalValidForState(
	record model.CPUReplayRecord,
	index int,
	interval model.CPUIntervalReport,
) bool {
	if interval.Quality.Status == model.QualityInvalid || interval.MySQL.Cores == nil {
		return false
	}
	if index+1 >= len(record.Samples) ||
		record.Samples[index+1].Sequence != record.Samples[index].Sequence+1 {
		return false
	}
	if interval.ActualIntervalNS == nil || record.RequestedIntervalNS <= 0 {
		return false
	}
	if *interval.ActualIntervalNS < record.RequestedIntervalNS/2 ||
		*interval.ActualIntervalNS > record.RequestedIntervalNS*3/2 {
		return false
	}
	for _, flag := range interval.Quality.Flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagBootGenerationChanged,
			model.FlagProcessCounterRegression:
			return false
		}
	}
	return true
}

func cpuDirectPressure(interval model.CPUIntervalReport) bool {
	return interval.Capacity.Trusted &&
		interval.Capacity.MySQLUtilization != nil &&
		*interval.Capacity.MySQLUtilization >= baselineCapacityTrigger
}

type baselineCPUHistoryItem struct {
	interval  model.BaselineCPUInterval
	endMonoNS int64
}

type baselineMonoContinuity struct {
	anchorNS  int64
	hasAnchor bool
}

func (c *baselineMonoContinuity) observe(
	startNS int64,
	endNS int64,
	valid bool,
) (bool, string, *int64) {
	if startNS < 0 || endNS <= startNS {
		c.advance(endNS)
		return false, model.FlagMonotonicRegression, nil
	}
	if !valid {
		c.advance(endNS)
		return false, "", nil
	}
	if !c.hasAnchor {
		c.anchorNS = endNS
		c.hasAnchor = true
		return true, "", nil
	}
	if startNS != c.anchorNS {
		if startNS < c.anchorNS {
			c.advance(endNS)
			return false, model.FlagMonotonicRegression, nil
		}
		gapNS := startNS - c.anchorNS
		c.advance(endNS)
		return false, model.FlagSamplingGap, &gapNS
	}
	c.anchorNS = endNS
	return true, "", nil
}

func (c *baselineMonoContinuity) advance(endNS int64) {
	if !c.hasAnchor || endNS > c.anchorNS {
		c.anchorNS = endNS
		c.hasAnchor = true
	}
}

func eligibleCPUHistory(
	history []baselineCPUHistoryItem,
	freezeMonoNS int64,
) []model.BaselineCPUInterval {
	eligible := make([]model.BaselineCPUInterval, 0, len(history))
	lookbackStartNS := freezeMonoNS - int64(baselineLookbackDuration)
	eligibleEndNS := freezeMonoNS - int64(baselineRecentIsolation)
	for _, item := range history {
		if item.endMonoNS < lookbackStartNS || item.endMonoNS > eligibleEndNS {
			continue
		}
		interval := item.interval
		if interval.CPU.MySQL.Cores == nil {
			continue
		}
		eligible = append(eligible, interval)
	}
	return eligible
}

func finalizeBaselineScenes(
	report *model.BaselineReplayReport,
	nodes []baselineNode,
	sceneTimings []baselineSceneTiming,
) {
	type frame struct {
		id          string
		start       baselineInstant
		end         baselineInstant
		orderMonoNS int64
	}
	frames := make(
		[]frame,
		0,
		len(report.CPUIntervals)+len(report.SignalSnapshots)+len(report.TemplateWindows),
	)
	for _, node := range nodes {
		switch node.kind {
		case baselineNodeCPU:
			interval := report.CPUIntervals[node.index]
			frames = append(frames, frame{
				id: interval.ID,
				start: baselineInstant{
					monotonicNS: node.startMonoNS,
					wall:        interval.CPU.StartAt,
				},
				end: baselineInstant{
					monotonicNS: node.endMonoNS,
					wall:        interval.CPU.EndAt,
				},
				orderMonoNS: node.orderMonoNS,
			})
		case baselineNodeSignal:
			snapshot := report.SignalSnapshots[node.index]
			instant := baselineInstant{
				monotonicNS: snapshot.Signal.MonotonicNS,
				wall:        snapshot.Signal.CapturedAt,
			}
			frames = append(frames, frame{
				id:          snapshot.ID,
				start:       instant,
				end:         instant,
				orderMonoNS: node.orderMonoNS,
			})
		case baselineNodeDigest:
			window := report.TemplateWindows[node.index]
			frames = append(frames, frame{
				id: window.ID,
				start: baselineInstant{
					monotonicNS: node.startMonoNS,
					wall:        window.StartAt,
				},
				end: baselineInstant{
					monotonicNS: node.endMonoNS,
					wall:        window.EndAt,
				},
				orderMonoNS: node.orderMonoNS,
			})
		}
	}
	sort.Slice(frames, func(i, j int) bool {
		if frames[i].orderMonoNS != frames[j].orderMonoNS {
			return frames[i].orderMonoNS < frames[j].orderMonoNS
		}
		return frames[i].id < frames[j].id
	})
	if len(frames) > 0 {
		last := frames[len(frames)-1]
		latest := baselineInstant{
			monotonicNS: last.orderMonoNS,
			wall:        last.end.wall,
		}
		for index := range report.Scenes {
			scene := &report.Scenes[index]
			timing := &sceneTimings[index]
			if scene.Status == model.BaselineObservationShortPeak ||
				scene.Status == model.BaselineEventRecovered {
				continue
			}
			if latest.monotonicNS > timing.trigger.monotonicNS {
				scene.PostWindowStart = latest.wall
				scene.PostWindowEnd = latest.wall.Add(5 * time.Minute)
				timing.postEnd = latest.add(5 * time.Minute)
			}
		}
	}
	for index := range report.Scenes {
		scene := &report.Scenes[index]
		timing := sceneTimings[index]
		preStart := timing.trigger.add(-5 * time.Minute)
		preEnd := timing.trigger
		postEnd := timing.postEnd
		scene.FrozenEvidenceIDs = []string{}
		scene.RetainedEvidenceIDs = []string{}
		scene.AvailableEvidenceStart = nil
		scene.AvailableEvidenceEnd = nil
		scene.Gaps = []model.BaselineSceneGap{}
		var availableStart, availableEnd *baselineInstant
		for _, item := range frames {
			if item.start.monotonicNS >= preStart.monotonicNS &&
				item.end.monotonicNS <= preEnd.monotonicNS {
				scene.FrozenEvidenceIDs = append(scene.FrozenEvidenceIDs, item.id)
			}
			if item.start.monotonicNS < preStart.monotonicNS ||
				item.end.monotonicNS > postEnd.monotonicNS {
				continue
			}
			scene.RetainedEvidenceIDs = append(scene.RetainedEvidenceIDs, item.id)
			if availableStart == nil ||
				item.start.monotonicNS < availableStart.monotonicNS {
				start := item.start
				availableStart = &start
			}
			if availableEnd == nil ||
				item.end.monotonicNS > availableEnd.monotonicNS {
				end := item.end
				availableEnd = &end
			}
		}
		if availableStart != nil {
			start := availableStart.wall
			scene.AvailableEvidenceStart = &start
		}
		if availableEnd != nil {
			end := availableEnd.wall
			scene.AvailableEvidenceEnd = &end
		}
		retained := make(map[string]struct{}, len(scene.RetainedEvidenceIDs))
		for _, id := range scene.RetainedEvidenceIDs {
			retained[id] = struct{}{}
		}
		for _, interval := range report.CPUIntervals {
			if _, ok := retained[interval.ID]; !ok {
				continue
			}
			if reason := baselineContinuityGapReason(interval.CPU.Quality.Flags); reason != "" {
				appendSceneGap(scene, model.BaselineBranchCPU,
					interval.CPU.StartAt, interval.CPU.EndAt, reason)
			}
		}
		for _, snapshot := range report.SignalSnapshots {
			if _, ok := retained[snapshot.ID]; !ok {
				continue
			}
			if reason := baselineContinuityGapReason(snapshot.Signal.Quality.Flags); reason != "" {
				at := snapshot.Signal.CapturedAt
				appendSceneGap(scene, "signal", at, at, reason)
			}
		}
		for _, window := range report.TemplateWindows {
			if _, ok := retained[window.ID]; !ok {
				continue
			}
			if window.Quality.Status != model.QualityOK {
				reason := baselineContinuityGapReason(window.Quality.Flags)
				if reason == "" {
					reason = "digest_window_incomplete"
				}
				appendSceneGap(scene, "digest", window.StartAt, window.EndAt, reason)
			} else if !window.Comparable {
				appendSceneGap(scene, "digest", window.StartAt, window.EndAt,
					"noncomparable_window")
			}
		}
		if scene.AvailableEvidenceStart == nil {
			appendSceneGap(scene, "all", scene.PreWindowStart, scene.PostWindowEnd,
				"evidence_unavailable")
		} else {
			if availableStart != nil &&
				availableStart.monotonicNS > preStart.monotonicNS {
				appendSceneGap(scene, "all", scene.PreWindowStart,
					*scene.AvailableEvidenceStart, "window_start_truncated")
			}
			if availableEnd != nil &&
				availableEnd.monotonicNS < postEnd.monotonicNS {
				appendSceneGap(scene, "all", *scene.AvailableEvidenceEnd,
					scene.PostWindowEnd, "window_end_truncated")
			}
		}
		sort.Slice(scene.Gaps, func(i, j int) bool {
			left, right := scene.Gaps[i], scene.Gaps[j]
			if left.StartAt != right.StartAt {
				return left.StartAt.Before(right.StartAt)
			}
			if left.EndAt != right.EndAt {
				return left.EndAt.Before(right.EndAt)
			}
			if left.Source != right.Source {
				return left.Source < right.Source
			}
			return left.Reason < right.Reason
		})
	}
}

func baselineContinuityGapReason(flags []string) string {
	for _, flag := range flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagProcessRestarted,
			model.FlagBootGenerationChanged,
			model.FlagProcessCounterRegression,
			model.FlagServerGenerationChanged,
			model.FlagConnectionRefusalRegression,
			model.FlagInnodbIOCounterRegression:
			return flag
		}
	}
	return ""
}

func appendSceneGap(
	scene *model.BaselineScene,
	source string,
	startAt time.Time,
	endAt time.Time,
	reason string,
) {
	for _, existing := range scene.Gaps {
		if existing.Source == source &&
			existing.StartAt.Equal(startAt) &&
			existing.EndAt.Equal(endAt) &&
			existing.Reason == reason {
			return
		}
	}
	scene.Gaps = append(scene.Gaps, model.BaselineSceneGap{
		Source:  source,
		StartAt: startAt,
		EndAt:   endAt,
		Reason:  reason,
	})
}

func cpuHistoryValues(history []model.BaselineCPUInterval) []float64 {
	values := make([]float64, 0, len(history))
	for _, item := range history {
		if item.CPU.MySQL.Cores != nil {
			values = append(values, *item.CPU.MySQL.Cores)
		}
	}
	return values
}

type statsResult struct {
	Baseline  float64
	MAD       float64
	Threshold float64
	Triggered bool
}

func significantGrowth(value float64, samples []float64, absoluteMinimum float64) statsResult {
	result := diagnosis.EvaluateSignificantGrowth(value, samples, absoluteMinimum)
	return statsResult{
		Baseline:  result.Baseline,
		MAD:       result.MAD,
		Threshold: result.Threshold,
		Triggered: result.Triggered,
	}
}

func baselineMedian(values []float64) float64 {
	ordered := append([]float64{}, values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 0 {
		return (ordered[middle-1] + ordered[middle]) / 2
	}
	return ordered[middle]
}

func cpuEvidenceWithCode(
	interval model.CPUIntervalReport,
	direct bool,
	relative statsResult,
	code string,
) model.BaselineEvidenceItem {
	item := model.BaselineEvidenceItem{
		At:       interval.EndAt,
		Code:     code,
		Observed: cloneFloat64Value(interval.MySQL.Cores),
		Direct:   direct,
		Missing:  append([]string{}, interval.Quality.Missing...),
	}
	if direct {
		item.Role = "fact"
	} else {
		item.Role = "inference"
		if item.Code == "" {
			item.Code = "cpu_relative_growth"
		}
		item.Baseline = &relative.Baseline
		item.Threshold = &relative.Threshold
		item.MAD = &relative.MAD
		minimum := baselineCPUAbsoluteMin
		item.AbsoluteMinimum = &minimum
	}
	return item
}

func cloneFloat64Value(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func appendTimeline(
	report *model.BaselineReplayReport,
	at time.Time,
	kind string,
	observationID string,
	eventID string,
	branchID string,
	sceneID string,
	state string,
) {
	report.Timeline = append(report.Timeline, model.BaselineTimelineEntry{
		Sequence:      uint64(len(report.Timeline) + 1),
		At:            at,
		Kind:          kind,
		ObservationID: observationID,
		EventID:       eventID,
		BranchID:      branchID,
		SceneID:       sceneID,
		State:         state,
	})
}
