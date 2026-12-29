package replay

import (
	"fmt"
	"sort"

	"mysql-load-monitor/internal/model"
)

func freezeBaselineSnapshot(
	id string,
	freezeAt baselineInstant,
	cpuEligible []model.BaselineCPUInterval,
	templateEligible []model.BaselineTemplateWindow,
) model.BaselineSnapshot {
	cpuValues := cpuHistoryValues(cpuEligible)
	cpuWindowIDs := make([]string, 0, len(cpuEligible))
	for _, item := range cpuEligible {
		cpuWindowIDs = append(cpuWindowIDs, item.ID)
	}
	templateIDs := make([]string, 0, len(templateEligible))
	for _, window := range templateEligible {
		templateIDs = append(templateIDs, window.ID)
	}
	frozenMonotonicNS := freezeAt.monotonicNS
	eligibleEndMonotonicNS := freezeAt.monotonicNS - int64(baselineRecentIsolation)
	return model.BaselineSnapshot{
		ID:                     id,
		FrozenAt:               freezeAt.wall,
		EligibleEnd:            freezeAt.wall.Add(-baselineRecentIsolation),
		FrozenMonotonicNS:      &frozenMonotonicNS,
		EligibleEndMonotonicNS: &eligibleEndMonotonicNS,
		CPUReady:               len(cpuValues) >= baselineMinWindows,
		CPUValidWindows:        len(cpuValues),
		CPUValues:              cpuValues,
		CPUWindowIDs:           cpuWindowIDs,
		TemplateReady:          len(templateEligible) >= baselineMinWindows,
		TemplateValidWindows:   len(templateEligible),
		TemplateWindowIDs:      templateIDs,
		Templates:              buildBaselineTemplateProfiles(templateEligible),
	}
}

type baselineTemplateHistoryItem struct {
	window    model.BaselineTemplateWindow
	endMonoNS int64
}

func eligibleTemplateHistory(
	history []baselineTemplateHistoryItem,
	freezeMonoNS int64,
) []model.BaselineTemplateWindow {
	eligible := make([]model.BaselineTemplateWindow, 0, len(history))
	lookbackStartNS := freezeMonoNS - int64(baselineLookbackDuration)
	eligibleEndNS := freezeMonoNS - int64(baselineRecentIsolation)
	for _, item := range history {
		if item.endMonoNS < lookbackStartNS || item.endMonoNS > eligibleEndNS {
			continue
		}
		window := item.window
		if !window.Comparable || !window.Healthy ||
			window.ScaleTargetNS != baselineComparableWindowNS {
			continue
		}
		eligible = append(eligible, window)
	}
	return eligible
}

func buildBaselineTemplateProfiles(
	windows []model.BaselineTemplateWindow,
) []model.BaselineTemplateProfile {
	if len(windows) == 0 {
		return []model.BaselineTemplateProfile{}
	}
	type profileBuilder struct {
		profile       model.BaselineTemplateProfile
		timerComplete bool
		timerSum      uint64
	}
	builders := make(map[digestKey]*profileBuilder)
	for windowIndex, window := range windows {
		for _, delta := range window.Templates {
			if delta.Delta == nil || delta.Metrics == nil {
				continue
			}
			key := digestKey{
				scope:  delta.Scope,
				digest: delta.Digest,
			}
			if delta.Database != nil {
				key.database = *delta.Database
			}
			builder := builders[key]
			if builder == nil {
				builder = &profileBuilder{
					profile: model.BaselineTemplateProfile{
						Scope:                  delta.Scope,
						Database:               cloneString(delta.Database),
						Digest:                 delta.Digest,
						Template:               cloneString(delta.Template),
						TemplateStatus:         delta.TemplateStatus,
						CompletionsPerSecond:   make([]float64, len(windows)),
						RowsExaminedPerSecond:  make([]float64, len(windows)),
						RowsSentPerSecond:      make([]float64, len(windows)),
						RowsAffectedPerSecond:  make([]float64, len(windows)),
						SortRowsPerSecond:      make([]float64, len(windows)),
						TmpDiskTablesPerSecond: make([]float64, len(windows)),
						NoIndexUsedPerSecond:   make([]float64, len(windows)),
						ErrorsPerSecond:        make([]float64, len(windows)),
					},
					timerComplete: true,
				}
				builders[key] = builder
			}
			builder.profile.PresentWindows++
			builder.profile.CompletionsPerSecond[windowIndex] = delta.Metrics.CompletionsPerSecond
			builder.profile.RowsExaminedPerSecond[windowIndex] = delta.Metrics.RowsExaminedPerSecond
			builder.profile.RowsSentPerSecond[windowIndex] = delta.Metrics.RowsSentPerSecond
			builder.profile.RowsAffectedPerSecond[windowIndex] = delta.Metrics.RowsAffectedPerSecond
			builder.profile.SortRowsPerSecond[windowIndex] = delta.Metrics.SortRowsPerSecond
			builder.profile.TmpDiskTablesPerSecond[windowIndex] = delta.Metrics.TmpDiskTablesPerSecond
			builder.profile.NoIndexUsedPerSecond[windowIndex] = delta.Metrics.NoIndexUsedPerSecond
			builder.profile.ErrorsPerSecond[windowIndex] = delta.Metrics.ErrorsPerSecond
			builder.profile.Totals.CountStar += delta.Delta.CountStar
			builder.profile.Totals.SumRowsExamined += delta.Delta.SumRowsExamined
			builder.profile.Totals.SumRowsSent += delta.Delta.SumRowsSent
			builder.profile.Totals.SumRowsAffected += delta.Delta.SumRowsAffected
			builder.profile.Totals.SumSortRows += delta.Delta.SumSortRows
			builder.profile.Totals.SumCreatedTmpDiskTables +=
				delta.Delta.SumCreatedTmpDiskTables
			builder.profile.Totals.SumNoIndexUsed += delta.Delta.SumNoIndexUsed
			builder.profile.Totals.SumErrors += delta.Delta.SumErrors
			if delta.Delta.SumTimerWaitPS == nil {
				builder.timerComplete = false
			} else if builder.timerComplete {
				builder.timerSum += *delta.Delta.SumTimerWaitPS
			}
		}
	}
	keys := make([]digestKey, 0, len(builders))
	for key := range builders {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		return digestKeyLess(keys[i], keys[j])
	})
	profiles := make([]model.BaselineTemplateProfile, 0, len(keys))
	for _, key := range keys {
		builder := builders[key]
		builder.profile.Totals.TotalDurationNS = baselineTotalDurationNS(windows)
		if builder.timerComplete && builder.profile.PresentWindows > 0 {
			sum := builder.timerSum
			builder.profile.Totals.SumTimerWaitPS = &sum
		}
		profiles = append(profiles, builder.profile)
	}
	return profiles
}

func baselineTotalDurationNS(windows []model.BaselineTemplateWindow) int64 {
	var total int64
	for _, window := range windows {
		total += window.ActualDurationNS
	}
	return total
}

func stringPointerEqual(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func formatBaselineSnapshotID(count int) string {
	return fmt.Sprintf("baseline-%d", count)
}
