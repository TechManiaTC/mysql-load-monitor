package lifecycle

import (
	"math"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

type jointPointState int

const (
	jointPointUnknown jointPointState = iota
	jointPointNormal
	jointPointAbnormal
)

type jointObservation struct {
	At                time.Time
	MonotonicNS       int64
	CaptureGeneration string
	GapEpoch          int
	SideGeneration    string
	BindingSignature  string
	State             jointPointState
	Reason            string
	ChainVerified     bool
	Pending           *float64
	CurrentWaits      *uint64
	Bindings          []string
	Sources           model.SignalSources
	Flags             []string
	JVMStartSeconds   *float64
}

type jointTransition struct {
	First          *jointObservation
	Previous       *jointObservation
	Known          bool
	Reason         string
	Clear          *jointObservation
	ClearKnown     bool
	ClearReason    string
	AbnormalBroken bool
	Last           *jointObservation
}

func applyJointAssessments(
	result *Result,
	input Input,
	batches []Batch,
	streams normalizedStreams,
	baseline *model.BaselineReplayReport,
	analysis applicationAnalysis,
	latestTime time.Time,
) {
	for index := range result.Events {
		result.Events[index].History.Joint = buildJointAssessment(
			result.Events[index],
			input,
			batches,
			streams,
			baseline,
			analysis,
			latestTime,
		)
	}
}

func buildJointAssessment(
	event Event,
	input Input,
	batches []Batch,
	streams normalizedStreams,
	baseline *model.BaselineReplayReport,
	analysis applicationAnalysis,
	latestTime time.Time,
) *model.JointAssessment {
	assessment := &model.JointAssessment{
		SchemaVersion:   model.JointSchemaVersion,
		RuleVersion:     model.JointRuleVersion,
		Order:           model.JointOrderUnknown,
		Confidence:      model.JointConfidenceUnknown,
		Conclusion:      model.JointConclusionTemporalOrderUnknown,
		Intervals:       []model.JointInterval{},
		Markers:         []model.JointMarker{},
		Facts:           []model.JointEvidenceItem{},
		Inferences:      []model.JointEvidenceItem{},
		Counterevidence: []model.JointEvidenceItem{},
		Missing:         []string{},
	}
	lockTimeline := buildJointLockTimeline(baseline, streams)
	assessment.Database = jointDatabaseSide(event, batches, lockTimeline)
	assessment.Application = jointApplicationSide(event, analysis)

	eventEnd := latestTime.UTC()
	if event.RecoveredAt != nil {
		eventEnd = event.RecoveredAt.UTC()
	}
	lockBranch, hasLockBranch := jointBranchForKind(event.Branches, model.BaselineBranchLock)
	poolBranches := jointBranchesForKind(event.Branches, model.BaselineBranchAppPool)
	if hasLockBranch {
		lockStart := lockBranch.StartedAt.UTC()
		lockTransition := findJointTransition(
			lockTimeline,
			lockStart,
			&eventEnd,
			jointLockContinuityReason,
		)
		if lockTransition.First != nil {
			assessment.Intervals = append(
				assessment.Intervals,
				jointOccurrenceInterval(
					event.InstanceID,
					event.ID,
					model.JointSideDatabase,
					model.JointSignalLockChain,
					"",
					lockTransition,
				),
				jointAbnormalInterval(
					event.InstanceID,
					event.ID,
					model.JointSideDatabase,
					model.JointSignalLockChain,
					"",
					lockTransition,
					eventEnd,
				),
			)
			assessment.Facts = append(
				assessment.Facts,
				jointEvidenceFromObservation(
					model.JointCodeDatabaseLockChainObserved,
					model.JointSideDatabase,
					model.JointSignalLockChain,
					"",
					lockTransition.First,
					"row_lock_waits",
					floatPointer(float64(jointCurrentWaits(lockTransition.First))),
					true,
				),
			)
			assessment.Markers = append(
				assessment.Markers,
				jointMarker(
					event.InstanceID,
					event.ID,
					model.JointMarkerDatabaseAbnormal,
					model.JointCodeDatabaseLockChainObserved,
					model.JointSideDatabase,
					lockTransition.First,
					"",
				),
			)
			if !lockTransition.First.ChainVerified {
				assessment.Counterevidence = append(
					assessment.Counterevidence,
					jointEvidenceFromObservation(
						model.JointCodeDatabaseLockChainUnresolved,
						model.JointSideDatabase,
						model.JointSignalLockChain,
						"",
						lockTransition.First,
						"",
						nil,
						false,
					),
				)
				assessment.Missing = appendUniqueStrings(
					assessment.Missing,
					model.JointCodeDatabaseLockChainUnresolved,
				)
			}
			if lockTransition.ClearKnown && lockTransition.Clear != nil {
				assessment.Facts = append(
					assessment.Facts,
					jointEvidenceFromObservation(
						model.JointCodeDatabaseLockWaitCleared,
						model.JointSideDatabase,
						model.JointSignalLockChain,
						"",
						lockTransition.Clear,
						"",
						nil,
						true,
					),
				)
				assessment.Markers = append(
					assessment.Markers,
					jointMarker(
						event.InstanceID,
						event.ID,
						model.JointMarkerRecovery,
						model.JointCodeDatabaseLockWaitCleared,
						model.JointSideDatabase,
						lockTransition.Clear,
						"",
					),
				)
			} else {
				assessment.Missing = appendUniqueStrings(
					assessment.Missing,
					model.JointCodeLockUnlockUnobserved,
				)
				if lockTransition.ClearReason != "" {
					assessment.Missing = appendUniqueStrings(
						assessment.Missing,
						lockTransition.ClearReason,
					)
				}
			}
		}

		if len(poolBranches) > 0 {
			buildJointLockPoolComparison(
				assessment,
				event,
				input,
				analysis,
				lockTransition,
			)
		}
	}

	if len(assessment.Facts) == 0 && len(poolBranches) > 0 {
		buildJointApplicationOnlyConclusion(
			assessment,
			event,
			input,
			analysis,
			poolBranches,
		)
	} else if len(assessment.Facts) == 0 {
		threadBranches := jointBranchesForKind(
			event.Branches,
			model.BaselineBranchAppThreads,
		)
		if len(threadBranches) > 0 {
			buildJointApplicationOnlyThreadConclusion(
				assessment,
				threadBranches,
			)
		}
	}
	if threadBranch, ok := jointBranchForKind(
		event.Branches,
		model.BaselineBranchAppThreads,
	); ok {
		buildJointThreadInterval(
			assessment,
			event,
			threadBranch,
			analysis,
			eventEnd,
		)
	}
	assessment.Intervals = append(
		assessment.Intervals,
		jointApplicationObservationIntervals(
			event,
			analysis,
			eventEnd,
		)...,
	)
	if len(poolBranches) == 0 {
		if _, hasThreadBranch := jointBranchForKind(
			event.Branches,
			model.BaselineBranchAppThreads,
		); !hasThreadBranch {
			jointAppendApplicationAvailabilityMissing(assessment)
			if assessment.Application.State != model.JointSideStateAvailable &&
				assessment.Application.State != model.JointSideStatePartial {
				assessment.Conclusion = model.JointConclusionApplicationEvidenceUnavailable
			}
		}
	}
	if len(assessment.Facts) == 0 && len(assessment.Counterevidence) == 0 {
		buildJointAvailabilityConclusion(assessment)
	}
	assessment.Missing = uniqueSorted(assessment.Missing)
	return assessment
}

func buildJointLockPoolComparison(
	assessment *model.JointAssessment,
	event Event,
	input Input,
	analysis applicationAnalysis,
	lockTransition jointTransition,
) {
	poolBranches := jointBranchesForKind(event.Branches, model.BaselineBranchAppPool)
	sort.SliceStable(poolBranches, func(i, j int) bool {
		if !poolBranches[i].StartedAt.Equal(poolBranches[j].StartedAt) {
			return poolBranches[i].StartedAt.Before(poolBranches[j].StartedAt)
		}
		return poolBranches[i].Key < poolBranches[j].Key
	})
	eventEnd := time.Time{}
	if event.RecoveredAt != nil {
		eventEnd = event.RecoveredAt.UTC()
	}
	var selected *jointTransition
	var selectedAlias string
	for _, branch := range poolBranches {
		alias := branch.Key
		if alias == "" {
			continue
		}
		timeline := buildJointPoolTimeline(analysis, input.TargetDatabase, alias)
		transition := findJointTransition(
			timeline,
			branch.StartedAt.UTC(),
			jointOptionalEnd(eventEnd),
			jointApplicationContinuityReason,
		)
		if transition.First == nil {
			continue
		}
		assessment.Intervals = append(
			assessment.Intervals,
			jointOccurrenceInterval(
				event.InstanceID,
				event.ID,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				alias,
				transition,
			),
			jointAbnormalInterval(
				event.InstanceID,
				event.ID,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				alias,
				transition,
				jointEndOrDefault(eventEnd, transition.First.At),
			),
		)
		assessment.Facts = append(
			assessment.Facts,
			jointEvidenceFromObservation(
				model.JointCodeApplicationPoolPendingObserved,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				alias,
				transition.First,
				"pending",
				cloneFloat(transition.First.Pending),
				true,
			),
		)
		assessment.Markers = append(
			assessment.Markers,
			jointMarker(
				event.InstanceID,
				event.ID,
				model.JointMarkerApplicationAbnormal,
				model.JointCodeApplicationPoolPendingObserved,
				model.JointSideApplication,
				transition.First,
				"",
			),
		)
		if selected == nil ||
			transition.First.MonotonicNS < selected.First.MonotonicNS {
			copyTransition := transition
			selected = &copyTransition
			selectedAlias = alias
		}
		if transition.ClearKnown && transition.Clear != nil {
			assessment.Facts = append(
				assessment.Facts,
				jointEvidenceFromObservation(
					model.JointCodeApplicationPoolPendingCleared,
					model.JointSideApplication,
					model.JointSignalPoolPending,
					alias,
					transition.Clear,
					"pending",
					cloneFloat(transition.Clear.Pending),
					true,
				),
			)
		} else {
			assessment.Missing = appendUniqueStrings(
				assessment.Missing,
				model.JointCodeApplicationQueueRecoveryUnobserved,
			)
			if transition.ClearReason != "" {
				assessment.Missing = appendUniqueStrings(
					assessment.Missing,
					transition.ClearReason,
				)
			}
		}
	}
	if selected == nil {
		if len(poolBranches) > 0 {
			assessment.Missing = appendUniqueStrings(
				assessment.Missing,
				model.JointCodeTemporalOrderUnavailable,
			)
			assessment.Markers = append(
				assessment.Markers,
				jointMarker(
					event.InstanceID,
					event.ID,
					model.JointMarkerOrderUnknown,
					model.JointConclusionTemporalOrderUnknown,
					"",
					lockTransition.First,
					model.JointConfidenceUnknown,
				),
			)
			for _, branch := range poolBranches {
				timeline := buildJointPoolTimeline(
					analysis,
					input.TargetDatabase,
					branch.Key,
				)
				for _, observation := range timeline {
					if observation.State == jointPointUnknown &&
						observation.Reason != "" {
						assessment.Missing = appendUniqueStrings(
							assessment.Missing,
							observation.Reason,
						)
					}
				}
			}
		}
		return
	}
	if lockTransition.First == nil {
		return
	}
	assessment.Facts = append(
		assessment.Facts,
		model.JointEvidenceItem{
			Code:      model.JointCodeApplicationPoolBindingMatched,
			Side:      model.JointSideApplication,
			Signal:    model.JointSignalPoolPending,
			PoolAlias: selectedAlias,
			Direct:    true,
		},
	)
	if !lockTransition.Known || !selected.Known {
		if !lockTransition.Known && lockTransition.Reason != "" {
			assessment.Missing = appendUniqueStrings(
				assessment.Missing,
				lockTransition.Reason,
			)
		}
		if !selected.Known && selected.Reason != "" {
			assessment.Missing = appendUniqueStrings(
				assessment.Missing,
				selected.Reason,
			)
		}
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeTemporalOrderUnavailable,
		)
		assessment.Markers = append(
			assessment.Markers,
			jointMarker(
				event.InstanceID,
				event.ID,
				model.JointMarkerOrderUnknown,
				model.JointConclusionTemporalOrderUnknown,
				"",
				selected.First,
				model.JointConfidenceUnknown,
			),
		)
		return
	}
	if alignmentReason := jointCrossSideAlignmentReason(
		lockTransition,
		*selected,
	); alignmentReason != "" {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			alignmentReason,
			model.JointCodeTemporalOrderUnavailable,
		)
		assessment.Markers = append(
			assessment.Markers,
			jointMarker(
				event.InstanceID,
				event.ID,
				model.JointMarkerOrderUnknown,
				alignmentReason,
				"",
				selected.First,
				model.JointConfidenceUnknown,
			),
		)
		return
	}
	if !lockTransition.First.ChainVerified {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockChainUnresolved,
			model.JointCodeTemporalOrderUnavailable,
		)
		assessment.Markers = append(
			assessment.Markers,
			jointMarker(
				event.InstanceID,
				event.ID,
				model.JointMarkerOrderUnknown,
				model.JointCodeDatabaseLockChainUnresolved,
				"",
				lockTransition.First,
				model.JointConfidenceUnknown,
			),
		)
		return
	}
	lockEnd := lockTransition.First.MonotonicNS
	lockStart := lockTransition.First.MonotonicNS
	if lockTransition.Previous != nil {
		lockStart = lockTransition.Previous.MonotonicNS
	}
	poolStart := selected.First.MonotonicNS
	if selected.Previous != nil {
		poolStart = selected.Previous.MonotonicNS
	}
	poolEnd := selected.First.MonotonicNS
	switch {
	case lockEnd < poolStart:
		assessment.Order = model.JointOrderDatabaseFirst
		assessment.Confidence = model.JointConfidenceLow
		assessment.Conclusion = model.JointConclusionDatabaseLockPrecedesApplicationQueue
		assessment.Inferences = append(assessment.Inferences, model.JointEvidenceItem{
			Code:      model.JointConclusionDatabaseLockPrecedesApplicationQueue,
			Side:      model.JointSideDatabase,
			Signal:    model.JointSignalLockChain,
			PoolAlias: selectedAlias,
			Direct:    false,
		})
		causalVerified := lockTransition.First.ChainVerified &&
			lockTransition.ClearKnown &&
			selected.ClearKnown &&
			lockTransition.Clear != nil &&
			selected.Clear != nil &&
			lockTransition.Clear.MonotonicNS < selected.Clear.MonotonicNS
		if causalVerified {
			assessment.Confidence = model.JointConfidenceMedium
			assessment.Conclusion = model.JointConclusionLockMaySlowConnectionTurnover
			assessment.Inferences = append(
				assessment.Inferences,
				model.JointEvidenceItem{
					Code:      model.JointConclusionLockMaySlowConnectionTurnover,
					Side:      model.JointSideDatabase,
					Signal:    model.JointSignalLockChain,
					PoolAlias: selectedAlias,
					At:        &selected.Clear.At,
					Direct:    false,
				},
			)
			assessment.Facts = append(
				assessment.Facts,
				jointEvidenceFromObservation(
					model.JointCodeApplicationPoolPendingClearedAfterUnlock,
					model.JointSideApplication,
					model.JointSignalPoolPending,
					selectedAlias,
					selected.Clear,
					"pending",
					cloneFloat(selected.Clear.Pending),
					true,
				),
			)
			assessment.Markers = append(
				assessment.Markers,
				jointMarker(
					event.InstanceID,
					event.ID,
					model.JointMarkerPossibleCausal,
					model.JointConclusionLockMaySlowConnectionTurnover,
					model.JointSideDatabase,
					selected.First,
					model.JointConfidenceMedium,
				),
			)
			assessment.Missing = appendUniqueStrings(
				assessment.Missing,
				model.JointCodeCausalMechanismNotDirectlyObserved,
			)
		} else if lockTransition.ClearKnown &&
			selected.ClearKnown &&
			lockTransition.Clear != nil &&
			selected.Clear != nil &&
			selected.Clear.MonotonicNS < lockTransition.Clear.MonotonicNS {
			assessment.Counterevidence = append(
				assessment.Counterevidence,
				jointEvidenceFromObservation(
					model.JointCodeApplicationPoolClearedBeforeUnlock,
					model.JointSideApplication,
					model.JointSignalPoolPending,
					selectedAlias,
					selected.Clear,
					"pending",
					cloneFloat(selected.Clear.Pending),
					true,
				),
			)
		} else if lockTransition.ClearKnown &&
			lockTransition.Clear != nil &&
			!selected.ClearKnown &&
			selected.Last != nil &&
			selected.Last.Pending != nil &&
			*selected.Last.Pending > 0 &&
			selected.Last.MonotonicNS >= lockTransition.Clear.MonotonicNS {
			assessment.Counterevidence = append(
				assessment.Counterevidence,
				jointEvidenceFromObservation(
					model.JointCodeApplicationPoolPersistedAfterUnlock,
					model.JointSideApplication,
					model.JointSignalPoolPending,
					selectedAlias,
					selected.Last,
					"pending",
					cloneFloat(selected.Last.Pending),
					true,
				),
			)
		}
	case poolEnd < lockStart:
		assessment.Order = model.JointOrderApplicationFirst
		assessment.Confidence = model.JointConfidenceLow
		assessment.Conclusion = model.JointConclusionApplicationQueuePrecedesDatabaseLock
		assessment.Counterevidence = append(
			assessment.Counterevidence,
			jointEvidenceFromObservation(
				model.JointConclusionApplicationQueuePrecedesDatabaseLock,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				selectedAlias,
				selected.First,
				"pending",
				cloneFloat(selected.First.Pending),
				true,
			),
		)
	default:
		assessment.Counterevidence = append(
			assessment.Counterevidence,
			jointEvidenceFromObservation(
				model.JointCodeTemporalOrderOverlap,
				"",
				"",
				selectedAlias,
				selected.First,
				"",
				nil,
				false,
			),
		)
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeTemporalOrderUnavailable,
		)
		assessment.Markers = append(
			assessment.Markers,
			jointMarker(
				event.InstanceID,
				event.ID,
				model.JointMarkerOrderUnknown,
				model.JointCodeTemporalOrderOverlap,
				"",
				selected.First,
				model.JointConfidenceUnknown,
			),
		)
	}
}

func jointCrossSideAlignmentReason(
	lock jointTransition,
	application jointTransition,
) string {
	if lock.Previous == nil || lock.First == nil ||
		application.Previous == nil || application.First == nil {
		return model.JointCodePriorValueUnavailable
	}
	observations := []jointObservation{
		*lock.Previous,
		*lock.First,
		*application.Previous,
		*application.First,
	}
	captureGeneration := observations[0].CaptureGeneration
	gapEpoch := observations[0].GapEpoch
	for _, observation := range observations {
		if observation.At.IsZero() || observation.MonotonicNS < 0 {
			return model.JointCodeClockUnalignable
		}
		if observation.CaptureGeneration == "" ||
			observation.CaptureGeneration != captureGeneration {
			return model.JointCodeCaptureGenerationChanged
		}
		if observation.GapEpoch != gapEpoch {
			return model.JointCodeDatabaseSamplingGap
		}
	}
	return ""
}

func buildJointApplicationOnlyConclusion(
	assessment *model.JointAssessment,
	event Event,
	input Input,
	analysis applicationAnalysis,
	poolBranches []Branch,
) {
	if len(poolBranches) == 0 {
		return
	}
	alias := poolBranches[0].Key
	timeline := buildJointPoolTimeline(analysis, input.TargetDatabase, alias)
	transition := findJointTransition(
		timeline,
		poolBranches[0].StartedAt.UTC(),
		nil,
		jointApplicationContinuityReason,
	)
	if transition.First != nil {
		assessment.Intervals = append(
			assessment.Intervals,
			jointOccurrenceInterval(
				event.InstanceID,
				event.ID,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				alias,
				transition,
			),
		)
		assessment.Facts = append(
			assessment.Facts,
			jointEvidenceFromObservation(
				model.JointCodeApplicationPoolPendingObserved,
				model.JointSideApplication,
				model.JointSignalPoolPending,
				alias,
				transition.First,
				"pending",
				cloneFloat(transition.First.Pending),
				true,
			),
		)
	}
	assessment.Conclusion = model.JointConclusionApplicationPoolWaitCauseUnknown
	assessment.Cause = "unknown"
	assessment.Confidence = model.JointConfidenceUnknown
	assessment.Order = model.JointOrderUnknown
	assessment.Inferences = append(assessment.Inferences, model.JointEvidenceItem{
		Code:      model.JointConclusionApplicationPoolWaitCauseUnknown,
		Side:      model.JointSideApplication,
		Signal:    model.JointSignalPoolPending,
		PoolAlias: alias,
		Direct:    false,
	})
	assessment.Missing = appendUniqueStrings(
		assessment.Missing,
		model.JointCodeDatabaseCauseNotEstablished,
	)
	if assessment.Database.State == model.JointSideStateNotProvided {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceNotProvided,
		)
	} else if assessment.Database.State == model.JointSideStateDisabled ||
		assessment.Database.State == model.JointSideStateUnavailable {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceUnavailable,
		)
	}
}

func buildJointApplicationOnlyThreadConclusion(
	assessment *model.JointAssessment,
	branches []Branch,
) {
	sort.SliceStable(branches, func(i, j int) bool {
		return branches[i].StartedAt.Before(branches[j].StartedAt)
	})
	assessment.Conclusion = model.JointConclusionApplicationThreadsPressureCauseUnknown
	assessment.Cause = "unknown"
	assessment.Confidence = model.JointConfidenceUnknown
	assessment.Order = model.JointOrderUnknown
	assessment.Inferences = append(assessment.Inferences, model.JointEvidenceItem{
		Code:   model.JointConclusionApplicationThreadsPressureCauseUnknown,
		Side:   model.JointSideApplication,
		Signal: model.JointSignalRequestThreads,
		Direct: false,
	})
	assessment.Missing = appendUniqueStrings(
		assessment.Missing,
		model.JointCodeDatabaseCauseNotEstablished,
	)
	jointAppendDatabaseAvailabilityMissing(assessment)
}

func buildJointThreadInterval(
	assessment *model.JointAssessment,
	event Event,
	branch Branch,
	analysis applicationAnalysis,
	eventEnd time.Time,
) {
	endAt := eventEnd
	known := false
	reason := model.JointCodeApplicationThreadRecoveryUnobserved
	if branch.RecoveredAt != nil {
		endAt = branch.RecoveredAt.UTC()
		known = true
		reason = ""
	} else if endAt.Before(branch.StartedAt) {
		endAt = branch.StartedAt.UTC()
	}
	at := branch.StartedAt.UTC()
	assessment.Facts = append(assessment.Facts, model.JointEvidenceItem{
		Code:   model.JointCodeApplicationThreadsObserved,
		Side:   model.JointSideApplication,
		Signal: model.JointSignalRequestThreads,
		At:     &at,
		Direct: true,
	})
	assessment.Markers = append(
		assessment.Markers,
		model.JointMarker{
			ID: stableIdentifier(
				"joint-marker",
				event.InstanceID,
				event.ID,
				model.JointMarkerApplicationAbnormal,
				model.JointCodeApplicationThreadsObserved,
				at.Format(time.RFC3339Nano),
			),
			At:   at,
			Kind: model.JointMarkerApplicationAbnormal,
			Code: model.JointCodeApplicationThreadsObserved,
			Side: model.JointSideApplication,
		},
	)
	assessment.Intervals = append(
		assessment.Intervals,
		jointInterval(
			event.InstanceID,
			event.ID,
			model.JointSideApplication,
			model.JointSignalRequestThreads,
			model.JointIntervalAbnormal,
			"request_threads",
			known,
			branch.StartedAt.UTC(),
			endAt,
			jointMonotonicAt(analysis, branch.StartedAt),
			jointMonotonicAt(analysis, endAt),
			reason,
		),
	)
}

func jointApplicationObservationIntervals(
	event Event,
	analysis applicationAnalysis,
	eventEnd time.Time,
) []model.JointInterval {
	if len(analysis.Samples) == 0 {
		return []model.JointInterval{}
	}
	points := append([]appSamplePoint{}, analysis.Samples...)
	sort.SliceStable(points, func(i, j int) bool {
		if points[i].MonotonicNS != points[j].MonotonicNS {
			return points[i].MonotonicNS < points[j].MonotonicNS
		}
		return points[i].At.Before(points[j].At)
	})
	signals := []string{
		model.JointSignalPoolPending,
		model.JointSignalRequestThreads,
		model.JointSignalHTTP,
		model.JointSignalJVM,
	}
	type span struct {
		first appSamplePoint
		last  appSamplePoint
	}
	open := make(map[string]*span, len(signals))
	intervals := make([]model.JointInterval, 0)
	closeSpan := func(signal string) {
		current := open[signal]
		if current == nil {
			return
		}
		intervals = append(
			intervals,
			jointInterval(
				event.InstanceID,
				event.ID,
				model.JointSideApplication,
				signal,
				model.JointIntervalObservation,
				"",
				true,
				current.first.At,
				current.last.At,
				current.first.MonotonicNS,
				current.last.MonotonicNS,
				"",
			),
		)
		delete(open, signal)
	}
	for index := range points {
		point := points[index]
		if point.At.Before(event.StartedAt.UTC()) ||
			point.At.After(eventEnd.UTC()) {
			continue
		}
		observation := jointObservationFromAppPoint(point)
		for _, signal := range signals {
			if !jointAppSignalObserved(point.Reading, signal) {
				closeSpan(signal)
				continue
			}
			current := open[signal]
			if current != nil &&
				jointApplicationContinuityReason(
					jointObservationFromAppPoint(current.last),
					observation,
				) != "" {
				closeSpan(signal)
				current = nil
			}
			if current == nil {
				copyPoint := point
				open[signal] = &span{first: copyPoint, last: copyPoint}
			} else {
				current.last = point
			}
		}
	}
	for _, signal := range signals {
		closeSpan(signal)
	}
	return intervals
}

func jointObservationFromAppPoint(point appSamplePoint) jointObservation {
	observation := jointObservation{
		At:                point.At.UTC(),
		MonotonicNS:       point.MonotonicNS,
		CaptureGeneration: point.CaptureGeneration,
		GapEpoch:          point.Epoch,
		BindingSignature:  point.BindingSignature,
	}
	if point.Reading != nil {
		observation.SideGeneration = point.Reading.Generation
		observation.Bindings = []string{
			point.Reading.Application,
			point.Reading.TargetDatabase,
			point.Reading.BindingStatus,
		}
		if point.Reading.JVM != nil &&
			point.Reading.JVM.StartTimeSeconds != nil {
			observation.JVMStartSeconds = cloneFloat(
				point.Reading.JVM.StartTimeSeconds,
			)
		}
	}
	return observation
}

func jointAppSignalObserved(reading *AppReading, signal string) bool {
	if reading == nil ||
		!reading.Enabled ||
		reading.Status == protocol.AppStatusDisabled ||
		reading.Groups == nil ||
		(reading.Status != protocol.AppStatusAvailable &&
			reading.Status != protocol.AppStatusPartial) {
		return false
	}
	switch signal {
	case model.JointSignalPoolPending:
		group := reading.Groups.HikariCP
		if group.Freshness != protocol.AppFreshnessCurrent ||
			(group.Status != protocol.AppGroupAvailable &&
				group.Status != protocol.AppGroupPartial) {
			return false
		}
		for _, pool := range reading.Pools {
			if pool.Mapping == protocol.AppPoolMappingMatched &&
				pool.BindingStatus == protocol.AppPoolMappingMatched &&
				pool.Pending != nil {
				return true
			}
		}
		return false
	case model.JointSignalRequestThreads:
		group := reading.Groups.Tomcat
		return group.Freshness == protocol.AppFreshnessCurrent &&
			(group.Status == protocol.AppGroupAvailable ||
				group.Status == protocol.AppGroupPartial) &&
			reading.Tomcat != nil
	case model.JointSignalHTTP:
		group := reading.Groups.HTTP
		return group.Freshness == protocol.AppFreshnessCurrent &&
			(group.Status == protocol.AppGroupAvailable ||
				group.Status == protocol.AppGroupPartial) &&
			reading.HTTP != nil
	case model.JointSignalJVM:
		group := reading.Groups.JVM
		return group.Freshness == protocol.AppFreshnessCurrent &&
			(group.Status == protocol.AppGroupAvailable ||
				group.Status == protocol.AppGroupPartial) &&
			reading.JVM != nil
	default:
		return false
	}
}

func jointMonotonicAt(analysis applicationAnalysis, at time.Time) int64 {
	at = at.UTC()
	var selected int64
	found := false
	for _, point := range analysis.Samples {
		if point.At.After(at) {
			continue
		}
		if !found || point.MonotonicNS > selected {
			selected = point.MonotonicNS
			found = true
		}
	}
	return selected
}

func jointAppendDatabaseAvailabilityMissing(
	assessment *model.JointAssessment,
) {
	if assessment.Database.State == model.JointSideStateNotProvided {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceNotProvided,
		)
	} else if assessment.Database.State == model.JointSideStateDisabled ||
		assessment.Database.State == model.JointSideStateUnavailable {
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceUnavailable,
		)
	}
}

func buildJointAvailabilityConclusion(assessment *model.JointAssessment) {
	jointAppendApplicationAvailabilityMissing(assessment)
	switch assessment.Database.State {
	case model.JointSideStateNotProvided:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceNotProvided,
		)
	case model.JointSideStateDisabled:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseLockEvidenceUnavailable,
		)
	case model.JointSideStateUnavailable:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeDatabaseEvidenceUnavailable,
		)
	}
}

func jointAppendApplicationAvailabilityMissing(
	assessment *model.JointAssessment,
) {
	switch assessment.Application.State {
	case model.JointSideStateDisabled:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeApplicationDisabled,
		)
	case model.JointSideStateNotProvided:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeApplicationEvidenceNotProvided,
		)
	case model.JointSideStateUnavailable:
		assessment.Missing = appendUniqueStrings(
			assessment.Missing,
			model.JointCodeApplicationEvidenceUnavailable,
		)
	}
}

func jointDatabaseSide(
	event Event,
	batches []Batch,
	timeline []jointObservation,
) model.JointSide {
	side := model.JointSide{
		State:    model.JointSideStateNotProvided,
		Branches: jointBranchKinds(event.Branches, true),
	}
	scoped := make([]jointObservation, 0, len(timeline))
	for _, observation := range timeline {
		if observation.At.Before(event.StartedAt.UTC()) {
			continue
		}
		if event.RecoveredAt != nil &&
			observation.At.After(event.RecoveredAt.UTC()) {
			continue
		}
		scoped = append(scoped, observation)
	}
	if len(scoped) > 0 {
		side.Observed = true
		available, disabled, partial := 0, 0, 0
		for _, observation := range scoped {
			if observation.State == jointPointNormal ||
				observation.State == jointPointAbnormal {
				available++
			}
			if observation.Reason == string(model.SignalSourceDisabled) ||
				observation.Sources.GlobalStatus == model.SignalSourceDisabled ||
				observation.Sources.LockWaits == model.SignalSourceDisabled {
				disabled++
			}
			if observation.State == jointPointUnknown {
				partial++
			}
		}
		switch {
		case available > 0 && partial > 0:
			side.State = model.JointSideStatePartial
		case available > 0:
			side.State = model.JointSideStateAvailable
		case disabled > 0:
			side.State = model.JointSideStateDisabled
			side.Reason = string(model.SignalSourceDisabled)
		default:
			side.State = model.JointSideStateUnavailable
			side.Reason = model.JointCodeDatabaseLockEvidenceUnavailable
		}
		if len(scoped[0].Flags) > 0 {
			side.State = model.JointSideStatePartial
		}
		return side
	}
	if batchesHaveDatabaseObservations(batches) {
		side.Observed = true
		side.State = model.JointSideStateUnavailable
		side.Reason = model.JointCodeDatabaseLockEvidenceUnavailable
	}
	return side
}

func jointApplicationSide(
	event Event,
	analysis applicationAnalysis,
) model.JointSide {
	side := model.JointSide{
		State:    model.JointSideStateNotProvided,
		Branches: jointBranchKinds(event.Branches, false),
	}
	if len(analysis.Samples) == 0 {
		return side
	}
	side.Observed = true
	last := jointApplicationReadingInEvent(event, analysis)
	if last == nil {
		side.State = model.JointSideStateUnavailable
		side.Reason = model.JointCodeApplicationEvidenceUnavailable
		return side
	}
	if !last.Enabled || last.Status == protocol.AppStatusDisabled {
		side.State = model.JointSideStateDisabled
		side.Reason = model.JointCodeApplicationDisabled
		return side
	}
	switch last.Status {
	case protocol.AppStatusAvailable:
		side.State = model.JointSideStateAvailable
	case protocol.AppStatusPartial:
		side.State = model.JointSideStatePartial
	default:
		side.State = model.JointSideStateUnavailable
		side.Reason = jointAppStatusReason(last.Status)
	}
	return side
}

func jointApplicationReadingInEvent(
	event Event,
	analysis applicationAnalysis,
) *AppReading {
	var last *AppReading
	for _, point := range analysis.Samples {
		if point.At.Before(event.StartedAt.UTC()) {
			continue
		}
		if event.RecoveredAt != nil &&
			point.At.After(event.RecoveredAt.UTC()) {
			continue
		}
		last = point.Reading
	}
	return last
}

func buildJointLockTimeline(
	baseline *model.BaselineReplayReport,
	streams normalizedStreams,
) []jointObservation {
	if len(streams.Signal) == 0 {
		return nil
	}
	snapshots := make(map[uint64]model.SignalSnapshotReport)
	if baseline != nil {
		for _, item := range baseline.SignalSnapshots {
			snapshots[item.Signal.Sequence] = item.Signal
		}
	}
	result := make([]jointObservation, 0, len(streams.Signal))
	for index, sample := range streams.Signal {
		origin := streamOrigin{}
		if index < len(streams.SignalOrigins) {
			origin = streams.SignalOrigins[index]
		}
		observation := jointObservation{
			At:                sample.CapturedAt.UTC(),
			MonotonicNS:       sample.MonotonicNS,
			CaptureGeneration: origin.CaptureGeneration,
			GapEpoch:          origin.GapEpoch,
			SideGeneration:    sample.ServerGeneration,
			Sources:           sample.Sources,
			Flags:             append([]string{}, sample.Quality.Flags...),
		}
		snapshot, ok := snapshots[sample.Sequence]
		if !ok {
			observation.State = jointPointUnknown
			observation.Reason = model.JointCodeDatabaseLockEvidenceUnavailable
			result = append(result, observation)
			continue
		}
		observation.Sources = snapshot.Sources
		observation.Flags = append(observation.Flags, snapshot.Quality.Flags...)
		globalReady := signalSourceObserved(snapshot.Sources.GlobalStatus) &&
			snapshot.Global.RowLockCurrentWaits != nil
		lockWaitsReady := signalSourceObserved(snapshot.Sources.LockWaits)
		abnormal := jointSignalSnapshotLockAbnormal(snapshot)
		switch {
		case abnormal:
			observation.State = jointPointAbnormal
			observation.ChainVerified =
				len(snapshot.RowLocks.Chains) > 0 ||
					len(snapshot.RowLocks.Blockers) > 0
			observation.CurrentWaits = snapshot.Global.RowLockCurrentWaits
			if !observation.ChainVerified {
				observation.Reason = model.JointCodeDatabaseLockChainUnresolved
			}
		case globalReady && lockWaitsReady &&
			*snapshot.Global.RowLockCurrentWaits == 0:
			observation.State = jointPointNormal
			observation.CurrentWaits = snapshot.Global.RowLockCurrentWaits
		default:
			observation.State = jointPointUnknown
			observation.Reason = firstSignalReason(snapshot)
		}
		result = append(result, observation)
	}
	return result
}

func buildJointPoolTimeline(
	analysis applicationAnalysis,
	targetDatabase string,
	alias string,
) []jointObservation {
	points := append([]appSamplePoint{}, analysis.Samples...)
	sort.SliceStable(points, func(i, j int) bool {
		if points[i].MonotonicNS != points[j].MonotonicNS {
			return points[i].MonotonicNS < points[j].MonotonicNS
		}
		return points[i].At.Before(points[j].At)
	})
	result := make([]jointObservation, 0, len(points))
	for _, point := range points {
		observation := jointObservation{
			At:                point.At.UTC(),
			MonotonicNS:       point.MonotonicNS,
			CaptureGeneration: point.CaptureGeneration,
			GapEpoch:          point.Epoch,
			BindingSignature:  point.BindingSignature,
		}
		if point.Reading != nil {
			observation.SideGeneration = point.Reading.Generation
			observation.Bindings = append(
				[]string{},
				point.Reading.Application,
				point.Reading.TargetDatabase,
				point.Reading.BindingStatus,
			)
			if point.Reading.JVM != nil &&
				point.Reading.JVM.StartTimeSeconds != nil {
				observation.JVMStartSeconds = cloneFloat(
					point.Reading.JVM.StartTimeSeconds,
				)
			}
		}
		state, reason, pending := classifyJointPoolPoint(
			point.Reading,
			targetDatabase,
			alias,
		)
		observation.State = state
		observation.Reason = reason
		observation.Pending = pending
		result = append(result, observation)
	}
	return result
}

func classifyJointPoolPoint(
	reading *AppReading,
	targetDatabase string,
	alias string,
) (jointPointState, string, *float64) {
	if reading == nil {
		return jointPointUnknown, model.JointCodeApplicationEvidenceUnavailable, nil
	}
	if !reading.Enabled || reading.Status == protocol.AppStatusDisabled {
		return jointPointUnknown, model.JointCodeApplicationDisabled, nil
	}
	if reading.TargetDatabase != targetDatabase {
		return jointPointUnknown, "application_binding_mismatch", nil
	}
	if reading.Status != protocol.AppStatusAvailable &&
		reading.Status != protocol.AppStatusPartial {
		return jointPointUnknown, jointAppStatusReason(reading.Status), nil
	}
	if reading.Groups == nil {
		return jointPointUnknown, "application_hikari_unavailable", nil
	}
	group := reading.Groups.HikariCP
	if group.Freshness != protocol.AppFreshnessCurrent {
		return jointPointUnknown, "application_hikari_freshness_" + group.Freshness, nil
	}
	if group.Status != protocol.AppGroupAvailable &&
		group.Status != protocol.AppGroupPartial {
		return jointPointUnknown, jointAppGroupReason(group.Status, "application_hikari"), nil
	}
	var pool *AppPoolReading
	for index := range reading.Pools {
		if reading.Pools[index].Alias == alias {
			pool = &reading.Pools[index]
			break
		}
	}
	if pool == nil {
		return jointPointUnknown, "application_pool_missing", nil
	}
	if pool.TargetDatabase != targetDatabase ||
		pool.Mapping != protocol.AppPoolMappingMatched {
		return jointPointUnknown, model.JointCodeApplicationPoolBindingUnconfirmed, nil
	}
	if pool.BindingStatus != protocol.AppPoolMappingMatched {
		return jointPointUnknown, model.JointCodeApplicationPoolBindingUnconfirmed, nil
	}
	if pool.Status != protocol.AppGroupAvailable &&
		pool.Status != protocol.AppGroupPartial {
		return jointPointUnknown, "application_metrics_incomplete", nil
	}
	if pool.Pending == nil {
		return jointPointUnknown, "application_metrics_incomplete", nil
	}
	if *pool.Pending > 0 {
		return jointPointAbnormal, "", cloneFloat(pool.Pending)
	}
	return jointPointNormal, "", cloneFloat(pool.Pending)
}

func findJointTransition(
	timeline []jointObservation,
	start time.Time,
	end *time.Time,
	continuity func(previous, current jointObservation) string,
) jointTransition {
	result := jointTransition{}
	var previous *jointObservation
	for index := range timeline {
		observation := timeline[index]
		if end != nil && observation.At.After(*end) {
			break
		}
		if result.First == nil &&
			!observation.At.Before(start.UTC()) &&
			observation.State == jointPointAbnormal {
			copyObservation := observation
			result.First = &copyObservation
			if previous != nil {
				copyPrevious := *previous
				result.Previous = &copyPrevious
			}
			switch {
			case previous == nil || previous.State != jointPointNormal:
				if previous != nil &&
					previous.State == jointPointUnknown &&
					previous.Reason != "" {
					result.Reason = previous.Reason
				} else {
					result.Reason = model.JointCodePriorValueUnavailable
				}
			default:
				if reason := continuity(*previous, observation); reason != "" {
					result.Reason = reason
				} else {
					result.Known = true
				}
			}
		} else if result.First != nil &&
			observation.State == jointPointAbnormal &&
			previous != nil &&
			previous.State == jointPointAbnormal {
			if continuity(*previous, observation) != "" {
				result.AbnormalBroken = true
			}
		} else if result.First != nil &&
			observation.State == jointPointNormal &&
			result.Clear == nil &&
			!result.AbnormalBroken &&
			previous != nil &&
			previous.State == jointPointAbnormal {
			copyClear := observation
			result.Clear = &copyClear
			if reason := continuity(*previous, observation); reason != "" {
				result.ClearReason = reason
			} else {
				result.ClearKnown = true
			}
		}
		copyObservation := observation
		previous = &copyObservation
		result.Last = previous
	}
	return result
}

func jointLockContinuityReason(
	previous jointObservation,
	current jointObservation,
) string {
	if previous.CaptureGeneration == "" ||
		current.CaptureGeneration == "" ||
		previous.CaptureGeneration != current.CaptureGeneration {
		return model.JointCodeCaptureGenerationChanged
	}
	if previous.GapEpoch != current.GapEpoch {
		return model.JointCodeDatabaseSamplingGap
	}
	if previous.SideGeneration == "" ||
		current.SideGeneration == "" ||
		!sameServerGeneration(previous.SideGeneration, current.SideGeneration) {
		return model.JointCodeDatabaseGenerationChanged
	}
	if previous.At.IsZero() || current.At.IsZero() ||
		previous.MonotonicNS < 0 || current.MonotonicNS <= previous.MonotonicNS {
		return model.JointCodeClockUnalignable
	}
	if current.MonotonicNS-previous.MonotonicNS > int64(10*time.Second) {
		return model.JointCodeDatabaseSamplingGap
	}
	if hasJointBreakFlag(current.Flags) {
		return model.JointCodeDatabaseSamplingGap
	}
	return ""
}

func jointApplicationContinuityReason(
	previous jointObservation,
	current jointObservation,
) string {
	if previous.CaptureGeneration == "" ||
		current.CaptureGeneration == "" ||
		previous.CaptureGeneration != current.CaptureGeneration {
		return model.JointCodeCaptureGenerationChanged
	}
	if previous.GapEpoch != current.GapEpoch {
		return model.JointCodeApplicationSamplingGap
	}
	if previous.At.IsZero() || current.At.IsZero() ||
		previous.MonotonicNS < 0 || current.MonotonicNS <= previous.MonotonicNS {
		return model.JointCodeClockUnalignable
	}
	if current.MonotonicNS-previous.MonotonicNS >= appContinuityGapNS {
		return model.JointCodeApplicationSamplingGap
	}
	if previous.BindingSignature != current.BindingSignature ||
		!jointBindingEqual(previous.Bindings, current.Bindings) {
		return "application_binding_changed"
	}
	if previous.SideGeneration != current.SideGeneration {
		return model.JointCodeApplicationGenerationChanged
	}
	if previous.JVMStartSeconds != nil &&
		current.JVMStartSeconds != nil &&
		math.Abs(*current.JVMStartSeconds-*previous.JVMStartSeconds) > 1e-6 {
		return model.JointCodeApplicationGenerationChanged
	}
	return ""
}

func jointBindingEqual(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func jointOccurrenceInterval(
	instanceID string,
	eventID string,
	side string,
	signal string,
	poolAlias string,
	transition jointTransition,
) model.JointInterval {
	startAt := transition.First.At
	startMono := transition.First.MonotonicNS
	if transition.Previous != nil {
		startAt = transition.Previous.At
		startMono = transition.Previous.MonotonicNS
	}
	return jointInterval(
		instanceID,
		eventID,
		side,
		signal,
		model.JointIntervalOccurrence,
		poolAlias,
		transition.Known,
		startAt,
		transition.First.At,
		startMono,
		transition.First.MonotonicNS,
		transition.Reason,
	)
}

func jointAbnormalInterval(
	instanceID string,
	eventID string,
	side string,
	signal string,
	poolAlias string,
	transition jointTransition,
	eventEnd time.Time,
) model.JointInterval {
	endAt := eventEnd
	endMono := transition.First.MonotonicNS
	known := false
	reason := model.JointCodeLockUnlockUnobserved
	if transition.ClearKnown && transition.Clear != nil {
		endAt = transition.Clear.At
		endMono = transition.Clear.MonotonicNS
		known = true
		reason = ""
	} else if side == model.JointSideApplication {
		reason = model.JointCodeApplicationQueueRecoveryUnobserved
	}
	if known && endAt.Before(transition.First.At) {
		endAt = transition.First.At
		endMono = transition.First.MonotonicNS
	}
	if endAt.IsZero() {
		endAt = transition.First.At
	}
	return jointInterval(
		instanceID,
		eventID,
		side,
		signal,
		model.JointIntervalAbnormal,
		poolAlias,
		known,
		transition.First.At,
		endAt,
		transition.First.MonotonicNS,
		endMono,
		reason,
	)
}

func jointInterval(
	instanceID string,
	eventID string,
	side string,
	signal string,
	kind string,
	poolAlias string,
	known bool,
	startAt time.Time,
	endAt time.Time,
	startMono int64,
	endMono int64,
	reason string,
) model.JointInterval {
	id := stableIdentifier(
		"joint",
		instanceID,
		eventID,
		side,
		signal,
		kind,
		poolAlias,
		startAt.UTC().Format(time.RFC3339Nano),
		endAt.UTC().Format(time.RFC3339Nano),
	)
	return model.JointInterval{
		ID:               id,
		Side:             side,
		Signal:           signal,
		Kind:             kind,
		PoolAlias:        poolAlias,
		Known:            known,
		StartAt:          startAt.UTC(),
		EndAt:            endAt.UTC(),
		StartMonotonicNS: startMono,
		EndMonotonicNS:   endMono,
		Reason:           reason,
	}
}

func jointEvidenceFromObservation(
	code string,
	side string,
	signal string,
	poolAlias string,
	observation *jointObservation,
	metric string,
	observed *float64,
	direct bool,
) model.JointEvidenceItem {
	item := model.JointEvidenceItem{
		Code:      code,
		Side:      side,
		Signal:    signal,
		PoolAlias: poolAlias,
		Metric:    metric,
		Observed:  observed,
		Direct:    direct,
	}
	if observation != nil {
		at := observation.At.UTC()
		item.At = &at
	}
	return item
}

func jointMarker(
	instanceID string,
	eventID string,
	kind string,
	code string,
	side string,
	observation *jointObservation,
	confidence string,
) model.JointMarker {
	marker := model.JointMarker{
		Kind:       kind,
		Code:       code,
		Side:       side,
		Confidence: confidence,
	}
	if observation != nil {
		marker.At = observation.At.UTC()
		marker.MonotonicNS = observation.MonotonicNS
	}
	marker.ID = stableIdentifier(
		"joint-marker",
		instanceID,
		eventID,
		kind,
		code,
		side,
		marker.At.Format(time.RFC3339Nano),
	)
	return marker
}

func jointSignalSnapshotLockAbnormal(
	snapshot model.SignalSnapshotReport,
) bool {
	rows := snapshot.RowLocks
	if (rows.CurrentWaits != nil && *rows.CurrentWaits > 0) ||
		len(rows.Edges) > 0 ||
		len(rows.Blockers) > 0 ||
		len(rows.Chains) > 0 ||
		len(rows.Cycles) > 0 ||
		len(rows.Unresolved) > 0 {
		return true
	}
	for _, object := range snapshot.Metadata.Objects {
		for _, count := range object.Pending {
			if count.Count > 0 {
				return true
			}
		}
	}
	return false
}

func firstSignalReason(snapshot model.SignalSnapshotReport) string {
	if len(snapshot.Quality.Missing) > 0 {
		return snapshot.Quality.Missing[0]
	}
	if len(snapshot.Evidence.Missing) > 0 {
		return snapshot.Evidence.Missing[0]
	}
	if snapshot.Sources.GlobalStatus == model.SignalSourceDisabled ||
		snapshot.Sources.LockWaits == model.SignalSourceDisabled {
		return string(model.SignalSourceDisabled)
	}
	return model.JointCodeDatabaseLockEvidenceUnavailable
}

func jointCurrentWaits(observation *jointObservation) uint64 {
	if observation == nil || observation.CurrentWaits == nil {
		return 0
	}
	return *observation.CurrentWaits
}

func jointAppStatusReason(status string) string {
	switch status {
	case protocol.AppStatusDisabled:
		return model.JointCodeApplicationDisabled
	case protocol.AppStatusTimeout:
		return "application_timeout"
	case protocol.AppStatusPermissionDenied:
		return "application_permission_denied"
	case protocol.AppStatusResponseTooLarge:
		return "application_response_too_large"
	case protocol.AppStatusRedirectBlocked:
		return "application_redirect_blocked"
	case protocol.AppStatusHealthOnly:
		return "application_health_only"
	default:
		return model.JointCodeApplicationEvidenceUnavailable
	}
}

func jointAppGroupReason(status string, prefix string) string {
	switch status {
	case protocol.AppGroupMissing:
		return prefix + "_missing"
	case protocol.AppGroupUnavailable:
		return prefix + "_unavailable"
	case protocol.AppGroupDisabled:
		return model.JointCodeApplicationDisabled
	default:
		return prefix + "_unavailable"
	}
}

func hasJointBreakFlag(flags []string) bool {
	for _, flag := range flags {
		switch flag {
		case model.FlagSamplingGap,
			model.FlagMonotonicRegression,
			model.FlagServerGenerationChanged,
			model.FlagConnectionRefusalRegression,
			model.FlagInnodbIOCounterRegression,
			"collection_failed",
			"database_disconnected",
			"clock_uncertain":
			return true
		}
	}
	return false
}

func jointBranchForKind(
	branches []Branch,
	kind string,
) (Branch, bool) {
	for _, branch := range branches {
		if branch.Kind == kind {
			return branch, true
		}
	}
	return Branch{}, false
}

func jointBranchesForKind(
	branches []Branch,
	kind string,
) []Branch {
	result := make([]Branch, 0)
	for _, branch := range branches {
		if branch.Kind == kind {
			result = append(result, branch)
		}
	}
	return result
}

func jointBranchKinds(branches []Branch, database bool) []string {
	result := make([]string, 0)
	for _, branch := range branches {
		isDatabase := branch.Kind == model.BaselineBranchCPU ||
			branch.Kind == model.BaselineBranchLock ||
			branch.Kind == model.BaselineBranchConnection ||
			branch.Kind == model.BaselineBranchIO ||
			branch.Kind == model.BaselineBranchWorkload
		if isDatabase != database {
			continue
		}
		result = appendUniqueStrings(result, branch.Kind)
	}
	sort.Strings(result)
	return result
}

func batchesHaveDatabaseObservations(batches []Batch) bool {
	for _, batch := range batches {
		if batch.Observations == nil {
			continue
		}
		observations := batch.Observations
		if observations.CPU != nil ||
			observations.Digest != nil ||
			observations.Source != nil ||
			observations.Signal != nil ||
			observations.Attribution != nil {
			return true
		}
	}
	return false
}

func jointOptionalEnd(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	copyValue := value
	return &copyValue
}

func jointEndOrDefault(value time.Time, fallback time.Time) time.Time {
	if value.IsZero() {
		return fallback
	}
	return value
}

func cloneJointAssessment(value *model.JointAssessment) *model.JointAssessment {
	if value == nil {
		return nil
	}
	output := *value
	output.Database.Branches = append([]string{}, value.Database.Branches...)
	output.Application.Branches = append([]string{}, value.Application.Branches...)
	output.Intervals = append([]model.JointInterval{}, value.Intervals...)
	output.Markers = append([]model.JointMarker{}, value.Markers...)
	output.Facts = cloneJointEvidence(value.Facts)
	output.Inferences = cloneJointEvidence(value.Inferences)
	output.Counterevidence = cloneJointEvidence(value.Counterevidence)
	output.Missing = append([]string{}, value.Missing...)
	return &output
}

func cloneJointEvidence(
	values []model.JointEvidenceItem,
) []model.JointEvidenceItem {
	result := make([]model.JointEvidenceItem, 0, len(values))
	for _, value := range values {
		copyValue := value
		copyValue.At = cloneTimePointer(value.At)
		copyValue.Observed = cloneFloat(value.Observed)
		result = append(result, copyValue)
	}
	return result
}
