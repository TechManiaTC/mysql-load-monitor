package replay

import (
	"sort"

	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

func ReplayCPU(value model.CPUReplayRecord) (model.CPUReplayReport, error) {
	if err := recordpkg.ValidateCPU(value); err != nil {
		return model.CPUReplayReport{}, err
	}
	report := model.CPUReplayReport{
		SchemaVersion:       value.SchemaVersion,
		RuleVersion:         value.RuleVersion,
		InstanceID:          value.InstanceID,
		CaptureGeneration:   value.CaptureGeneration,
		RequestedIntervalNS: value.RequestedIntervalNS,
		Intervals:           make([]model.CPUIntervalReport, 0, max(0, len(value.Samples)-1)),
	}
	for index := 1; index < len(value.Samples); index++ {
		previous := value.Samples[index-1]
		current := value.Samples[index]
		interval := model.CPUIntervalReport{}
		interval.Sequence = current.Sequence
		interval.StartAt = previous.CapturedAt.UTC()
		interval.EndAt = current.CapturedAt.UTC()
		interval.Quality = model.CPUQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		}
		validInterval := previous.MonotonicNS >= 0 &&
			current.MonotonicNS >= 0 &&
			current.MonotonicNS > previous.MonotonicNS
		var intervalNS int64
		if validInterval {
			intervalNS = current.MonotonicNS - previous.MonotonicNS
			interval.ActualIntervalNS = &intervalNS
			if value.RequestedIntervalNS > 0 &&
				intervalNS > value.RequestedIntervalNS &&
				intervalNS-value.RequestedIntervalNS > value.RequestedIntervalNS {
				gapNS := intervalNS - value.RequestedIntervalNS
				interval.Quality.GapNS = &gapNS
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.FlagSamplingGap,
				)
				markPartial(&interval.Quality)
			}
		} else {
			interval.Quality.Status = model.QualityInvalid
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagMonotonicRegression,
			)
		}

		interval.Host.LogicalCPUs = cloneInt(current.Host.LogicalCPUs)
		sameBoot, bootChanged, bootMissing := bootContinuity(previous, current)
		if bootChanged {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagBootGenerationChanged,
			)
			markPartial(&interval.Quality)
		}
		if bootMissing {
			interval.Quality.Missing = append(
				interval.Quality.Missing,
				model.ReasonBootIDUnavailable,
			)
			markPartial(&interval.Quality)
		}
		sameClockTicks, clockTicksChanged, clockTicksMissing := clockTicksContinuity(previous, current)
		if clockTicksChanged {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagClockTickChanged,
			)
			markPartial(&interval.Quality)
		}
		if clockTicksMissing {
			interval.Quality.Missing = append(
				interval.Quality.Missing,
				model.ReasonClockTicksUnavailable,
			)
			markPartial(&interval.Quality)
		}
		var busyCores *float64
		if sameBoot && sameClockTicks && validInterval {
			var regressed bool
			busyCores, regressed = rateCores(
				previous.Host.BusyTicks,
				current.Host.BusyTicks,
				current.Host.ClockTicksPerSecond,
				intervalNS,
			)
			if regressed {
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.FlagHostCounterRegression,
				)
				markPartial(&interval.Quality)
			}
		}
		interval.Host.BusyCores = busyCores
		var mysqlCores *float64
		sameProcess, processRestarted := processContinuity(previous, current)
		if processRestarted {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagProcessRestarted,
			)
			markPartial(&interval.Quality)
		}
		if sameBoot && sameClockTicks && sameProcess && validInterval {
			var regressed bool
			mysqlCores, regressed = rateCores(
				previous.Target.CPUTicks,
				current.Target.CPUTicks,
				current.Host.ClockTicksPerSecond,
				intervalNS,
			)
			if regressed {
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.FlagProcessCounterRegression,
				)
				markPartial(&interval.Quality)
			}
		}
		interval.MySQL = model.MySQLCPUResult{
			PID:            current.Target.PID,
			StartTimeTicks: cloneUint64(current.Target.StartTimeTicks),
			Cores:          mysqlCores,
		}
		if busyCores != nil && mysqlCores != nil && *mysqlCores <= *busyCores {
			other := *busyCores - *mysqlCores
			interval.Host.OtherProcessCores = &other
		} else if busyCores != nil && mysqlCores != nil && *mysqlCores > *busyCores {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagAccountingMismatch,
			)
			markPartial(&interval.Quality)
		}

		var capacityChanged bool
		interval.Capacity, capacityChanged = evaluateCapacity(
			previous.Capacity,
			current.Capacity,
			mysqlCores,
		)
		if capacityChanged {
			interval.Quality.Flags = append(
				interval.Quality.Flags,
				model.FlagCapacityChanged,
			)
			markPartial(&interval.Quality)
		}
		if sameBoot && sameProcess && validInterval {
			var regressed bool
			interval.Throttling, regressed = throttleDelta(previous.Capacity, current.Capacity)
			if regressed {
				interval.Quality.Flags = append(
					interval.Quality.Flags,
					model.FlagThrottlingCounterRegression,
				)
				markPartial(&interval.Quality)
			}
		}
		missing := append([]string{}, interval.Quality.Missing...)
		missing = append(missing, previous.Quality.Missing...)
		missing = append(missing, current.Quality.Missing...)
		missing = append(missing, previous.Capacity.Missing...)
		missing = append(missing, current.Capacity.Missing...)
		interval.Quality.Missing = normalizeReasons(missing)
		interval.Quality.Flags = normalizeStrings(interval.Quality.Flags)
		if interval.Quality.Status != model.QualityInvalid {
			switch {
			case busyCores == nil && mysqlCores == nil && interval.Capacity.EffectiveCores == nil:
				interval.Quality.Status = model.QualityUnavailable
			case len(interval.Quality.Missing) > 0 || len(interval.Quality.Flags) > 0:
				interval.Quality.Status = model.QualityPartial
			}
		}
		report.Intervals = append(report.Intervals, interval)
	}
	return report, nil
}

func markPartial(quality *model.CPUQuality) {
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func bootContinuity(previous, current model.CPUSample) (bool, bool, bool) {
	if previous.Host.BootID == nil || current.Host.BootID == nil {
		return false, false, true
	}
	if *previous.Host.BootID != *current.Host.BootID {
		return false, true, false
	}
	return true, false, false
}

func clockTicksContinuity(previous, current model.CPUSample) (bool, bool, bool) {
	if previous.Host.ClockTicksPerSecond == nil ||
		current.Host.ClockTicksPerSecond == nil ||
		*previous.Host.ClockTicksPerSecond == 0 ||
		*current.Host.ClockTicksPerSecond == 0 {
		return false, false, true
	}
	if *previous.Host.ClockTicksPerSecond != *current.Host.ClockTicksPerSecond {
		return false, true, false
	}
	return true, false, false
}

func processContinuity(previous, current model.CPUSample) (bool, bool) {
	if previous.Target.PID != current.Target.PID {
		return false, true
	}
	if previous.Target.StartTimeTicks == nil || current.Target.StartTimeTicks == nil {
		return false, false
	}
	if *previous.Target.StartTimeTicks != *current.Target.StartTimeTicks {
		return false, true
	}
	return true, false
}

func rateCores(
	before *uint64,
	after *uint64,
	clockTicks *uint64,
	intervalNS int64,
) (*float64, bool) {
	if before != nil && after != nil && *after < *before {
		return nil, true
	}
	if before == nil || after == nil || clockTicks == nil || *clockTicks == 0 || intervalNS <= 0 {
		return nil, false
	}
	seconds := float64(intervalNS) / 1e9
	value := float64(*after-*before) / float64(*clockTicks) / seconds
	return &value, false
}

type capacityAssessment struct {
	effective  *float64
	confidence model.CapacityConfidence
	trusted    bool
}

func evaluateCapacity(
	previous model.CapacitySnapshot,
	current model.CapacitySnapshot,
	mysqlCores *float64,
) (model.CapacityResult, bool) {
	previousAssessment := assessCapacity(previous)
	currentAssessment := assessCapacity(current)

	effective := minimumCapacity(previousAssessment.effective, currentAssessment.effective)
	confidence := lowerCapacityConfidence(
		previousAssessment.confidence,
		currentAssessment.confidence,
	)
	trusted := previousAssessment.trusted &&
		currentAssessment.trusted &&
		capacityEqual(previousAssessment.effective, currentAssessment.effective)
	changed := previousAssessment.effective != nil &&
		currentAssessment.effective != nil &&
		!capacityEqual(previousAssessment.effective, currentAssessment.effective)

	result := model.CapacityResult{
		EffectiveCores: effective,
		Confidence:     confidence,
		Trusted:        trusted,
		AffinityCPUs:   cloneUint64(current.AffinityCPUs),
		CPUSetCPUs:     cloneUint64(current.CPUSetCPUs),
		QuotaCores:     cloneFloat64(current.QuotaCores),
		Missing: normalizeReasons(append(
			append([]string{}, previous.Missing...),
			current.Missing...,
		)),
	}
	if result.Trusted && mysqlCores != nil && effective != nil && *effective > 0 {
		value := *mysqlCores / *effective
		result.MySQLUtilization = &value
	}
	return result, changed
}

func assessCapacity(snapshot model.CapacitySnapshot) capacityAssessment {
	var effective *float64
	apply := func(value *float64) {
		if value != nil && (effective == nil || *value < *effective) {
			copyValue := *value
			effective = &copyValue
		}
	}
	if snapshot.AffinityCPUs != nil {
		value := float64(*snapshot.AffinityCPUs)
		apply(&value)
	}
	if snapshot.CPUSetCPUs != nil {
		value := float64(*snapshot.CPUSetCPUs)
		apply(&value)
	}
	apply(snapshot.QuotaCores)

	confidence := capacityConfidence(snapshot, effective)
	return capacityAssessment{
		effective:  effective,
		confidence: confidence,
		trusted: (confidence == model.CapacityHigh ||
			confidence == model.CapacityMedium) && effective != nil,
	}
}

func minimumCapacity(first, second *float64) *float64 {
	if first == nil {
		return cloneFloat64(second)
	}
	if second == nil {
		return cloneFloat64(first)
	}
	if *second < *first {
		return cloneFloat64(second)
	}
	return cloneFloat64(first)
}

func capacityEqual(first, second *float64) bool {
	if first == nil || second == nil {
		return false
	}
	delta := *first - *second
	if delta < 0 {
		delta = -delta
	}
	return delta <= 1e-12
}

func lowerCapacityConfidence(
	first model.CapacityConfidence,
	second model.CapacityConfidence,
) model.CapacityConfidence {
	rank := func(value model.CapacityConfidence) int {
		switch value {
		case model.CapacityHigh:
			return 3
		case model.CapacityMedium:
			return 2
		case model.CapacityLow:
			return 1
		default:
			return 0
		}
	}
	if rank(first) <= rank(second) {
		return first
	}
	return second
}

func capacityConfidence(snapshot model.CapacitySnapshot, effective *float64) model.CapacityConfidence {
	if effective == nil {
		return model.CapacityUnknown
	}
	if !snapshot.QuotaComplete {
		return model.CapacityLow
	}
	if snapshot.AffinityCPUs != nil && snapshot.CPUSetCPUs != nil {
		return model.CapacityHigh
	}
	if snapshot.AffinityCPUs != nil {
		return model.CapacityMedium
	}
	return model.CapacityLow
}

func throttleDelta(previous, current model.CapacitySnapshot) (model.ThrottlingResult, bool) {
	result := model.ThrottlingResult{}
	regressed := false
	if previous.ThrottledPeriods != nil && current.ThrottledPeriods != nil {
		if *current.ThrottledPeriods < *previous.ThrottledPeriods {
			regressed = true
		} else {
			value := *current.ThrottledPeriods - *previous.ThrottledPeriods
			result.ThrottledPeriodsDelta = &value
		}
	}
	if previous.ThrottledTimeNS != nil && current.ThrottledTimeNS != nil {
		if *current.ThrottledTimeNS < *previous.ThrottledTimeNS {
			regressed = true
		} else {
			value := *current.ThrottledTimeNS - *previous.ThrottledTimeNS
			result.ThrottledTimeNSDelta = &value
		}
	}
	if regressed {
		return model.ThrottlingResult{}, true
	}
	return result, false
}

func normalizeReasons(values []string) []string {
	var hasExactBootReason, hasExactClockTickReason bool
	for _, value := range values {
		switch value {
		case model.ReasonBootIDPermissionDenied, model.ReasonBootIDInvalid:
			hasExactBootReason = true
		case model.ReasonClockTicksPermissionDenied, model.ReasonClockTicksInvalid:
			hasExactClockTickReason = true
		}
	}
	if !hasExactBootReason && !hasExactClockTickReason {
		return normalizeStrings(values)
	}
	filtered := make([]string, 0, len(values))
	for _, value := range values {
		if value == model.ReasonBootIDUnavailable && hasExactBootReason {
			continue
		}
		if value == model.ReasonClockTicksUnavailable && hasExactClockTickReason {
			continue
		}
		filtered = append(filtered, value)
	}
	return normalizeStrings(filtered)
}

func normalizeStrings(values []string) []string {
	output := append([]string{}, values...)
	sort.Strings(output)
	unique := make([]string, 0, len(output))
	for _, value := range output {
		if value == "" {
			continue
		}
		if len(unique) > 0 && unique[len(unique)-1] == value {
			continue
		}
		unique = append(unique, value)
	}
	return unique
}

func cloneInt(value *int) *int {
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

func cloneFloat64(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}
