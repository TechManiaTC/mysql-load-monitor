package replay

import (
	"time"

	"mysql-load-monitor/internal/model"
)

const baselineComparableWindowNS = int64(10 * time.Second)

type baselineSamplingSchedule struct {
	report          model.BaselineSamplingReport
	nodes           []baselineNode
	effectiveMonoNS []int64
}

func prepareBaselineSampling(
	value model.BaselineReplayRecord,
	cpuReport *model.CPUReplayReport,
	signalReport *model.SignalReplayReport,
	digestReport *model.DigestReplayReport,
) baselineSamplingSchedule {
	resourceIntervalNS := int64(time.Second)
	digestIntervalNS := int64(10 * time.Second)
	signalIntervalNS := int64(5 * time.Second)
	if value.CPU != nil && value.CPU.RequestedIntervalNS > 0 {
		resourceIntervalNS = value.CPU.RequestedIntervalNS
	}
	if value.Digest != nil && value.Digest.RequestedIntervalNS > 0 {
		digestIntervalNS = value.Digest.RequestedIntervalNS
	}
	if value.Signal != nil && value.Signal.RequestedIntervalNS > 0 {
		signalIntervalNS = value.Signal.RequestedIntervalNS
	}

	earliest, hasEarliest := baselineEarliestInstant(
		value,
		cpuReport,
		signalReport,
		digestReport,
	)
	if !hasEarliest {
		earliest = baselineInstant{
			monotonicNS: 0,
			wall:        time.Unix(0, 0).UTC(),
		}
	}
	changes := append([]model.BaselineSamplingChange{}, value.SamplingChanges...)
	for index := range changes {
		changes[index].EffectiveAt = changes[index].EffectiveAt.UTC()
	}
	effectiveMonoNS, usesMonotonic := baselineSamplingEffectiveMonoNS(value, changes)
	changeOrderNS := make([]int64, len(changes))
	for index, change := range changes {
		if usesMonotonic {
			changeOrderNS[index] = effectiveMonoNS[index]
			continue
		}
		changeOrderNS[index] = earliest.monotonicNS +
			change.EffectiveAt.Sub(earliest.wall).Nanoseconds()
	}

	report := model.BaselineSamplingReport{
		Changes: changes,
		Segments: []model.BaselineSamplingSegment{
			{
				StartAt:            earliest.wall,
				Tier:               model.BaselineSamplingNormal,
				Reason:             "normal",
				ResourceIntervalNS: resourceIntervalNS,
				DigestIntervalNS:   digestIntervalNS,
				SignalIntervalNS:   signalIntervalNS,
			},
		},
	}
	nodes := make([]baselineNode, 0, len(changes))
	for index, change := range changes {
		afterEarliest := change.EffectiveAt.After(earliest.wall)
		equalEarliest := change.EffectiveAt.Equal(earliest.wall)
		if usesMonotonic {
			afterEarliest = effectiveMonoNS[index] > earliest.monotonicNS
			equalEarliest = effectiveMonoNS[index] == earliest.monotonicNS
		}
		if !afterEarliest {
			report.Segments[0].Tier = change.Tier
			report.Segments[0].Reason = change.Reason
			report.Segments[0].ResourceIntervalNS = change.ResourceIntervalNS
			report.Segments[0].DigestIntervalNS = change.DigestIntervalNS
			report.Segments[0].SignalIntervalNS = change.SignalIntervalNS
			if equalEarliest {
				nodes = append(nodes, baselineNode{
					orderMonoNS: changeOrderNS[index],
					startMonoNS: changeOrderNS[index],
					endMonoNS:   changeOrderNS[index],
					priority:    0,
					kind:        baselineNodeSampling,
					index:       index,
				})
			}
			continue
		}
		endAt := change.EffectiveAt
		report.Segments[len(report.Segments)-1].EndAt = &endAt
		report.Segments = append(report.Segments, model.BaselineSamplingSegment{
			StartAt:            change.EffectiveAt,
			Tier:               change.Tier,
			Reason:             change.Reason,
			ResourceIntervalNS: change.ResourceIntervalNS,
			DigestIntervalNS:   change.DigestIntervalNS,
			SignalIntervalNS:   change.SignalIntervalNS,
		})
		nodes = append(nodes, baselineNode{
			orderMonoNS: changeOrderNS[index],
			startMonoNS: changeOrderNS[index],
			endMonoNS:   changeOrderNS[index],
			priority:    0,
			kind:        baselineNodeSampling,
			index:       index,
		})
	}
	if !usesMonotonic {
		effectiveMonoNS = nil
	}
	return baselineSamplingSchedule{
		report:          report,
		nodes:           nodes,
		effectiveMonoNS: effectiveMonoNS,
	}
}

func baselineEarliestInstant(
	value model.BaselineReplayRecord,
	cpuReport *model.CPUReplayReport,
	signalReport *model.SignalReplayReport,
	digestReport *model.DigestReplayReport,
) (baselineInstant, bool) {
	var earliest baselineInstant
	hasEarliest := false
	consider := func(monotonicNS int64, wall time.Time) {
		if wall.IsZero() {
			return
		}
		if !hasEarliest || monotonicNS < earliest.monotonicNS {
			earliest = baselineInstant{
				monotonicNS: monotonicNS,
				wall:        wall.UTC(),
			}
			hasEarliest = true
		}
	}
	if cpuReport != nil && len(cpuReport.Intervals) > 0 {
		consider(value.CPU.Samples[0].MonotonicNS, cpuReport.Intervals[0].StartAt)
	} else if value.CPU != nil && len(value.CPU.Samples) > 0 {
		consider(
			value.CPU.Samples[0].MonotonicNS,
			value.CPU.Samples[0].CapturedAt,
		)
	}
	if signalReport != nil && len(signalReport.Snapshots) > 0 {
		consider(
			signalReport.Snapshots[0].MonotonicNS,
			signalReport.Snapshots[0].CapturedAt,
		)
	}
	if digestReport != nil && len(digestReport.Intervals) > 0 {
		consider(value.Digest.Samples[0].MonotonicNS, digestReport.Intervals[0].StartAt)
	} else if value.Digest != nil && len(value.Digest.Samples) > 0 {
		consider(
			value.Digest.Samples[0].MonotonicNS,
			value.Digest.Samples[0].CapturedAt,
		)
	}
	if value.Attribution != nil && len(value.Attribution.Rounds) > 0 {
		consider(
			value.Attribution.Rounds[0].Pre.MonotonicNS,
			value.Attribution.Rounds[0].Pre.CapturedAt,
		)
	}
	return earliest, hasEarliest
}

func baselineSamplingEffectiveMonoNS(
	value model.BaselineReplayRecord,
	changes []model.BaselineSamplingChange,
) ([]int64, bool) {
	if len(changes) == 0 {
		return nil, false
	}
	if changes[0].EffectiveMonotonicNS != nil {
		effective := make([]int64, len(changes))
		for index, change := range changes {
			effective[index] = *change.EffectiveMonotonicNS
		}
		return effective, true
	}
	instants := baselineSourceInstants(value)
	effective := make([]int64, len(changes))
	for index, change := range changes {
		found := false
		for _, instant := range instants {
			if instant.wall.Equal(change.EffectiveAt) {
				effective[index] = instant.monotonicNS
				found = true
				break
			}
		}
		if !found {
			return nil, false
		}
	}
	return effective, true
}

func baselineSourceInstants(value model.BaselineReplayRecord) []baselineInstant {
	instants := make([]baselineInstant, 0)
	appendSample := func(wall time.Time, monotonicNS int64) {
		instants = append(instants, baselineInstant{
			monotonicNS: monotonicNS,
			wall:        wall.UTC(),
		})
	}
	if value.CPU != nil {
		for _, sample := range value.CPU.Samples {
			appendSample(sample.CapturedAt, sample.MonotonicNS)
		}
	}
	if value.Signal != nil {
		for _, sample := range value.Signal.Samples {
			appendSample(sample.CapturedAt, sample.MonotonicNS)
		}
	}
	if value.Digest != nil {
		for _, sample := range value.Digest.Samples {
			appendSample(sample.CapturedAt, sample.MonotonicNS)
		}
	}
	if value.Attribution != nil {
		for _, round := range value.Attribution.Rounds {
			appendSample(round.Pre.CapturedAt, round.Pre.MonotonicNS)
			appendSample(round.Activity.CapturedAt, round.Activity.MonotonicNS)
			appendSample(round.Post.CapturedAt, round.Post.MonotonicNS)
		}
	}
	return instants
}

func (s baselineSamplingSchedule) at(
	monotonicNS int64,
	wall time.Time,
) (string, string) {
	tier := model.BaselineSamplingNormal
	reason := "normal"
	for index, change := range s.report.Changes {
		if s.effectiveMonoNS != nil {
			if s.effectiveMonoNS[index] > monotonicNS {
				break
			}
		} else if change.EffectiveAt.After(wall) {
			break
		}
		tier = change.Tier
		reason = change.Reason
	}
	return tier, reason
}
