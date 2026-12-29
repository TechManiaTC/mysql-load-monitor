package replay

import (
	"fmt"
	"math"
	"sort"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
)

const (
	baselineNodeSampling = "sampling"
	baselineNodeSignal   = "signal"
	baselineNodeDigest   = "digest"
	baselineNodeCPU      = "cpu"

	baselineBranchEvidenceLimit = 256
)

type baselineNode struct {
	orderMonoNS int64
	startMonoNS int64
	endMonoNS   int64
	priority    int
	kind        string
	index       int
	cpuValid    bool
	gapReason   string
}

type baselineInstant struct {
	monotonicNS int64
	wall        time.Time
}

func (i baselineInstant) add(duration time.Duration) baselineInstant {
	return baselineInstant{
		monotonicNS: i.monotonicNS + int64(duration),
		wall:        i.wall.Add(duration),
	}
}

type baselineSceneTiming struct {
	trigger baselineInstant
	postEnd baselineInstant
}

type baselineRuntime struct {
	value             model.BaselineReplayRecord
	report            *model.BaselineReplayReport
	cpuHistory        []baselineCPUHistoryItem
	templateHistory   []baselineTemplateHistoryItem
	attributionReport *model.AttributionReplayReport
	lastSignalIndex   int
	episodeFreeAfter  baselineInstant
	hasEpisodeFree    bool
	sceneTimings      []baselineSceneTiming
	episode           *baselineEpisode
}

type baselineEpisode struct {
	snapshotIndex    int
	observationIndex int
	eventIndex       int
	sceneIndex       int
	branches         map[string]*baselineBranchRuntime
}

type baselineBranchRuntime struct {
	reportIndex        int
	consecutive        int
	lastAbnormalAt     baselineInstant
	healthySinceMonoNS int64
	cpuRecent          []bool
	cpuPressure        bool
}

func newBaselineRuntime(
	value model.BaselineReplayRecord,
	report *model.BaselineReplayReport,
) *baselineRuntime {
	return &baselineRuntime{
		value:           value,
		report:          report,
		cpuHistory:      []baselineCPUHistoryItem{},
		templateHistory: []baselineTemplateHistoryItem{},
		lastSignalIndex: -1,
		sceneTimings:    []baselineSceneTiming{},
	}
}

func (r *baselineRuntime) processNode(node baselineNode) {
	switch node.kind {
	case baselineNodeSampling:
		r.processSampling(node.index)
	case baselineNodeDigest:
		r.processDigest(node)
	case baselineNodeCPU:
		r.processCPU(node)
	case baselineNodeSignal:
		r.processSignal(node)
	}
}

func (r *baselineRuntime) ensureEpisode(at baselineInstant) *baselineEpisode {
	if r.episode != nil {
		return r.episode
	}
	eligible := eligibleCPUHistory(r.cpuHistory, at.monotonicNS)
	eligibleTemplates := eligibleTemplateHistory(r.templateHistory, at.monotonicNS)
	snapshot := freezeBaselineSnapshot(
		formatBaselineSnapshotID(len(r.report.Snapshots)+1),
		at,
		eligible,
		eligibleTemplates,
	)
	r.report.Snapshots = append(r.report.Snapshots, snapshot)
	snapshotIndex := len(r.report.Snapshots) - 1
	observationID := fmt.Sprintf("obs-%d", len(r.report.Observations)+1)
	sceneID := fmt.Sprintf("scene-%d", len(r.report.Observations)+1)
	triggeredMonotonicNS := at.monotonicNS
	r.report.Scenes = append(r.report.Scenes, model.BaselineScene{
		ID:                   sceneID,
		ObservationID:        observationID,
		TriggeredAt:          at.wall,
		TriggeredMonotonicNS: &triggeredMonotonicNS,
		PreWindowStart:       at.wall.Add(-5 * time.Minute),
		PreWindowEnd:         at.wall,
		PostWindowStart:      at.wall,
		PostWindowEnd:        at.wall.Add(5 * time.Minute),
		Status:               model.BaselineObservationPending,
	})
	r.sceneTimings = append(r.sceneTimings, baselineSceneTiming{
		trigger: at,
		postEnd: at.add(5 * time.Minute),
	})
	r.report.Observations = append(r.report.Observations, model.BaselineObservation{
		ID:        observationID,
		StartedAt: at.wall,
		State:     model.BaselineObservationPending,
		SceneID:   sceneID,
		BranchIDs: []string{},
	})
	appendTimeline(
		r.report,
		at.wall,
		model.BaselineTimelineObservationStarted,
		observationID,
		"",
		"",
		sceneID,
		model.BaselineObservationPending,
	)
	r.episode = &baselineEpisode{
		snapshotIndex:    snapshotIndex,
		observationIndex: len(r.report.Observations) - 1,
		eventIndex:       -1,
		sceneIndex:       len(r.report.Scenes) - 1,
		branches:         make(map[string]*baselineBranchRuntime),
	}
	return r.episode
}

func (r *baselineRuntime) processSampling(index int) {
	if index < 0 || index >= len(r.report.Sampling.Changes) {
		return
	}
	change := r.report.Sampling.Changes[index]
	r.report.Timeline = append(r.report.Timeline, model.BaselineTimelineEntry{
		Sequence: uint64(len(r.report.Timeline) + 1),
		At:       change.EffectiveAt,
		Kind:     model.BaselineTimelineSamplingTierChanged,
		State:    change.Tier,
		Source:   "sampling",
		Reason:   change.Reason,
	})
}

func (r *baselineRuntime) createBranch(
	kind string,
	key string,
	at baselineInstant,
	evidence []model.BaselineEvidenceItem,
	missing []string,
) *baselineBranchRuntime {
	episode := r.ensureEpisode(at)
	branchID := fmt.Sprintf("branch-%d", len(r.report.Branches)+1)
	observation := &r.report.Observations[episode.observationIndex]
	r.report.Branches = append(r.report.Branches, model.BaselineBranch{
		ID:            branchID,
		Kind:          kind,
		Key:           key,
		ObservationID: observation.ID,
		StartedAt:     at.wall,
		Status:        model.BaselineBranchPending,
		Evidence:      append([]model.BaselineEvidenceItem{}, evidence...),
		Missing:       normalizeStrings(missing),
		Recovery: model.BaselineRecoveryProgress{
			State:      "not_started",
			RequiredNS: int64(baselineRecoveryDuration),
		},
	})
	index := len(r.report.Branches) - 1
	observation.BranchIDs = append(observation.BranchIDs, branchID)
	appendTimeline(
		r.report,
		at.wall,
		model.BaselineTimelineBranchStarted,
		observation.ID,
		"",
		branchID,
		observation.SceneID,
		model.BaselineBranchPending,
	)
	branchRuntime := &baselineBranchRuntime{
		reportIndex:    index,
		consecutive:    1,
		lastAbnormalAt: at,
	}
	episode.branches[key] = branchRuntime
	return branchRuntime
}

func (r *baselineRuntime) confirmBranch(
	episode *baselineEpisode,
	branchRuntime *baselineBranchRuntime,
	at baselineInstant,
) {
	branch := &r.report.Branches[branchRuntime.reportIndex]
	if branch.Status != model.BaselineBranchPending {
		return
	}
	confirmedAt := at.wall
	branch.ConfirmedAt = &confirmedAt
	branch.Status = model.BaselineBranchConfirmed
	branch.Recovery.State = "not_started"
	branch.Recovery.RequiredNS = int64(baselineRecoveryDuration)
	observation := &r.report.Observations[episode.observationIndex]
	appendTimeline(
		r.report,
		at.wall,
		model.BaselineTimelineBranchConfirmed,
		observation.ID,
		eventID(r.report, episode.eventIndex),
		branch.ID,
		observation.SceneID,
		model.BaselineBranchConfirmed,
	)
	if episode.eventIndex == -1 {
		eventIDValue := fmt.Sprintf("event-%d", len(r.report.Events)+1)
		r.report.Events = append(r.report.Events, model.BaselineEvent{
			ID:             eventIDValue,
			StartedAt:      observation.StartedAt,
			ConfirmedAt:    at.wall,
			State:          model.BaselineEventActive,
			ObservationIDs: []string{observation.ID},
			BranchIDs:      []string{branch.ID},
			SceneID:        observation.SceneID,
		})
		episode.eventIndex = len(r.report.Events) - 1
		observation.ConfirmedAt = &confirmedAt
		observation.State = model.BaselineObservationConfirmed
		observation.EventID = &eventIDValue
		branch.EventID = &eventIDValue
		r.report.Scenes[episode.sceneIndex].EventID = &eventIDValue
		r.report.Scenes[episode.sceneIndex].Status = model.BaselineEventActive
		appendTimeline(
			r.report,
			at.wall,
			model.BaselineTimelineEventConfirmed,
			observation.ID,
			eventIDValue,
			branch.ID,
			observation.SceneID,
			model.BaselineEventActive,
		)
		return
	}
	event := &r.report.Events[episode.eventIndex]
	if !containsString(event.BranchIDs, branch.ID) {
		event.BranchIDs = append(event.BranchIDs, branch.ID)
	}
	if !containsString(event.ObservationIDs, observation.ID) {
		event.ObservationIDs = append(event.ObservationIDs, observation.ID)
	}
	eventIDValue := event.ID
	branch.EventID = &eventIDValue
}

func (r *baselineRuntime) closeShortPeak(
	episode *baselineEpisode,
	key string,
	branchRuntime *baselineBranchRuntime,
	endedAt baselineInstant,
	decisionAt baselineInstant,
) {
	branch := &r.report.Branches[branchRuntime.reportIndex]
	if branch.Status != model.BaselineBranchPending {
		delete(episode.branches, key)
		return
	}
	branch.Status = model.BaselineBranchShortPeak
	endedCopy := endedAt.wall
	branch.EndedAt = &endedCopy
	observation := &r.report.Observations[episode.observationIndex]
	r.report.ShortPeaks = append(r.report.ShortPeaks, model.BaselineShortPeak{
		ObservationID: observation.ID,
		BranchID:      branch.ID,
		SceneID:       observation.SceneID,
		StartedAt:     branch.StartedAt,
		EndedAt:       endedAt.wall,
		Confirmed:     false,
		Retained:      true,
	})
	appendTimeline(
		r.report,
		decisionAt.wall,
		model.BaselineTimelineShortPeak,
		observation.ID,
		eventID(r.report, episode.eventIndex),
		branch.ID,
		observation.SceneID,
		model.BaselineObservationShortPeak,
	)
	delete(episode.branches, key)
	if episode.eventIndex == -1 {
		if len(episode.branches) != 0 {
			return
		}
		observation.State = model.BaselineObservationShortPeak
		observation.EndedAt = &endedCopy
		scene := &r.report.Scenes[episode.sceneIndex]
		scene.PostWindowStart = endedAt.wall
		scene.PostWindowEnd = endedAt.wall.Add(5 * time.Minute)
		scene.Status = model.BaselineObservationShortPeak
		r.sceneTimings[episode.sceneIndex].postEnd = endedAt.add(5 * time.Minute)
		r.episodeFreeAfter = decisionAt
		r.hasEpisodeFree = true
		r.episode = nil
		return
	}
	if len(episode.branches) == 0 {
		r.completeEvent(episode, decisionAt)
	}
}

func (r *baselineRuntime) interruptRecovery(
	episode *baselineEpisode,
	branchRuntime *baselineBranchRuntime,
	at baselineInstant,
	reason string,
) {
	branch := &r.report.Branches[branchRuntime.reportIndex]
	if branch.Recovery.State != "accumulating" {
		return
	}
	branch.Recovery.State = "interrupted"
	branch.Recovery.HealthySince = nil
	interruptedAt := at.wall
	branch.Recovery.InterruptedAt = &interruptedAt
	branch.Recovery.InterruptReason = reason
	observation := &r.report.Observations[episode.observationIndex]
	appendTimeline(
		r.report,
		at.wall,
		model.BaselineTimelineRecoveryInterrupted,
		observation.ID,
		eventID(r.report, episode.eventIndex),
		branch.ID,
		observation.SceneID,
		"interrupted",
	)
}

func (r *baselineRuntime) advanceRecovery(
	episode *baselineEpisode,
	key string,
	branchRuntime *baselineBranchRuntime,
	coverageStart baselineInstant,
	coverageEnd baselineInstant,
) {
	branch := &r.report.Branches[branchRuntime.reportIndex]
	observation := &r.report.Observations[episode.observationIndex]
	if branch.Recovery.State != "accumulating" {
		healthySince := coverageStart.wall
		branch.Recovery.State = "accumulating"
		branch.Recovery.HealthySince = &healthySince
		branch.Recovery.HealthyDurationNS = 0
		branchRuntime.healthySinceMonoNS = coverageStart.monotonicNS
		appendTimeline(
			r.report,
			coverageStart.wall,
			model.BaselineTimelineRecoveryStarted,
			observation.ID,
			eventID(r.report, episode.eventIndex),
			branch.ID,
			observation.SceneID,
			"accumulating",
		)
	}
	if coverageEnd.monotonicNS > branchRuntime.healthySinceMonoNS {
		branch.Recovery.HealthyDurationNS =
			coverageEnd.monotonicNS - branchRuntime.healthySinceMonoNS
	}
	if branch.Recovery.HealthyDurationNS < int64(baselineRecoveryDuration) {
		return
	}
	recoveredAt := coverageEnd.wall
	branch.Status = model.BaselineBranchRecovered
	branch.RecoveredAt = &recoveredAt
	branch.EndedAt = &recoveredAt
	branch.Recovery.State = "complete"
	branch.Recovery.HealthySince = nil
	branch.Recovery.HealthyDurationNS = int64(baselineRecoveryDuration)
	recoveredSeconds := baselineRecoveryDuration.Seconds()
	appendBranchEvidence(branch, model.BaselineEvidenceItem{
		At:       recoveredAt,
		Role:     "counterevidence",
		Code:     "sustained_valid_health_60s",
		Observed: &recoveredSeconds,
		Direct:   true,
	})
	r.report.Recoveries = append(r.report.Recoveries, model.BaselineRecovery{
		At:                      recoveredAt,
		Scope:                   "branch",
		EventID:                 eventID(r.report, episode.eventIndex),
		ObservationID:           observation.ID,
		BranchID:                branch.ID,
		ContinuousValidHealthNS: int64(baselineRecoveryDuration),
		RequiredNS:              int64(baselineRecoveryDuration),
	})
	appendTimeline(
		r.report,
		recoveredAt,
		model.BaselineTimelineBranchRecovered,
		observation.ID,
		eventID(r.report, episode.eventIndex),
		branch.ID,
		observation.SceneID,
		model.BaselineBranchRecovered,
	)
	delete(episode.branches, key)
	if episode.eventIndex == -1 || len(episode.branches) != 0 {
		return
	}
	r.completeEvent(episode, coverageEnd)
}

func (r *baselineRuntime) completeEvent(
	episode *baselineEpisode,
	recoveredAt baselineInstant,
) {
	event := &r.report.Events[episode.eventIndex]
	observation := &r.report.Observations[episode.observationIndex]
	recoveredAtWall := recoveredAt.wall
	event.State = model.BaselineEventRecovered
	event.RecoveredAt = &recoveredAtWall
	observation.State = model.BaselineObservationRecovered
	observation.EndedAt = &recoveredAtWall
	scene := &r.report.Scenes[episode.sceneIndex]
	scene.PostWindowStart = recoveredAtWall
	scene.PostWindowEnd = recoveredAtWall.Add(5 * time.Minute)
	scene.Status = model.BaselineEventRecovered
	r.sceneTimings[episode.sceneIndex].postEnd = recoveredAt.add(5 * time.Minute)
	r.report.Recoveries = append(r.report.Recoveries, model.BaselineRecovery{
		At:                      recoveredAtWall,
		Scope:                   "event",
		EventID:                 event.ID,
		ObservationID:           observation.ID,
		ContinuousValidHealthNS: int64(baselineRecoveryDuration),
		RequiredNS:              int64(baselineRecoveryDuration),
	})
	appendTimeline(
		r.report,
		recoveredAtWall,
		model.BaselineTimelineEventRecovered,
		observation.ID,
		event.ID,
		"",
		observation.SceneID,
		model.BaselineEventRecovered,
	)
	r.episodeFreeAfter = recoveredAt
	r.hasEpisodeFree = true
	r.episode = nil
}

type workloadCandidate struct {
	key      string
	metric   string
	evidence model.BaselineEvidenceItem
}

func (r *baselineRuntime) processDigest(node baselineNode) {
	window := &r.report.TemplateWindows[node.index]
	windowStart := baselineInstant{monotonicNS: node.startMonoNS, wall: window.StartAt}
	windowEnd := baselineInstant{monotonicNS: node.endMonoNS, wall: window.EndAt}
	if !window.Comparable || window.Quality.Status != model.QualityOK {
		window.Healthy = false
		r.handleInvalidWorkloadWindow(window, windowEnd)
		return
	}
	var ready bool
	var validWindows int
	var profiles []model.BaselineTemplateProfile
	if r.episode != nil {
		snapshot := r.report.Snapshots[r.episode.snapshotIndex]
		ready = snapshot.TemplateReady
		validWindows = snapshot.TemplateValidWindows
		profiles = snapshot.Templates
	} else {
		eligible := eligibleTemplateHistory(r.templateHistory, node.endMonoNS)
		ready = len(eligible) >= baselineMinWindows
		validWindows = len(eligible)
		profiles = buildBaselineTemplateProfiles(eligible)
	}
	candidates := buildWorkloadCandidates(window, ready, validWindows, profiles)
	window.BaselineReady = ready
	window.RelativeEvaluated = ready
	window.Triggered = len(candidates) > 0
	candidateByKey := make(map[string]workloadCandidate, len(candidates))
	for _, candidate := range candidates {
		candidateByKey[candidate.key] = candidate
	}
	hadEpisode := r.episode != nil
	if len(candidates) > 0 && r.episode == nil {
		r.ensureEpisode(windowEnd)
	}
	if r.episode != nil {
		snapshotID := r.report.Snapshots[r.episode.snapshotIndex].ID
		window.BaselineID = &snapshotID
	}
	if r.episode != nil {
		activeKeys := r.activeBranchKeys(model.BaselineBranchWorkload)
		for _, key := range activeKeys {
			if r.episode == nil {
				break
			}
			branchRuntime := r.episode.branches[key]
			if branchRuntime == nil {
				continue
			}
			branch := &r.report.Branches[branchRuntime.reportIndex]
			candidate, abnormal := candidateByKey[key]
			if abnormal {
				branchRuntime.lastAbnormalAt = windowEnd
				appendBranchEvidence(branch, candidate.evidence)
				if branch.Status == model.BaselineBranchPending {
					branchRuntime.consecutive++
					if branchRuntime.consecutive >= 2 {
						r.confirmBranch(r.episode, branchRuntime, windowEnd)
					}
				} else if branch.Status == model.BaselineBranchConfirmed {
					r.interruptRecovery(r.episode, branchRuntime, windowEnd, "anomaly_recurred")
				}
				continue
			}
			if branch.Status == model.BaselineBranchPending {
				r.closeShortPeak(
					r.episode,
					key,
					branchRuntime,
					branchRuntime.lastAbnormalAt,
					windowEnd,
				)
				continue
			}
			if branch.Status == model.BaselineBranchConfirmed {
				r.advanceRecovery(
					r.episode,
					key,
					branchRuntime,
					windowStart,
					windowEnd,
				)
			}
		}
	}
	for _, candidate := range candidates {
		if r.episode != nil {
			if _, exists := r.episode.branches[candidate.key]; exists {
				continue
			}
		}
		branchRuntime := r.createBranch(
			model.BaselineBranchWorkload,
			candidate.key,
			windowEnd,
			[]model.BaselineEvidenceItem{candidate.evidence},
			window.Quality.Missing,
		)
		branchRuntime.cpuPressure = false
	}
	if hadEpisode || r.episode != nil || len(candidates) > 0 ||
		(r.hasEpisodeFree && windowStart.monotonicNS < r.episodeFreeAfter.monotonicNS) {
		window.Healthy = false
		return
	}
	window.Healthy = true
	r.templateHistory = append(r.templateHistory, baselineTemplateHistoryItem{
		window:    *window,
		endMonoNS: node.endMonoNS,
	})
}

func (r *baselineRuntime) handleInvalidWorkloadWindow(
	window *model.BaselineTemplateWindow,
	at baselineInstant,
) {
	if r.episode == nil {
		return
	}
	activeKeys := r.activeBranchKeys(model.BaselineBranchWorkload)
	for _, key := range activeKeys {
		if r.episode == nil {
			return
		}
		branchRuntime := r.episode.branches[key]
		if branchRuntime == nil {
			continue
		}
		branch := &r.report.Branches[branchRuntime.reportIndex]
		if branch.Status == model.BaselineBranchPending {
			r.closeShortPeak(
				r.episode,
				key,
				branchRuntime,
				branchRuntime.lastAbnormalAt,
				at,
			)
			continue
		}
		if branch.Status == model.BaselineBranchConfirmed {
			reason := baselineContinuityGapReason(window.Quality.Flags)
			if reason == "" {
				reason = "digest_window_invalid"
			}
			r.interruptRecovery(r.episode, branchRuntime, at, reason)
		}
	}
}

func (r *baselineRuntime) activeBranchKeys(kind string) []string {
	if r.episode == nil {
		return nil
	}
	keys := make([]string, 0, len(r.episode.branches))
	for key, branchRuntime := range r.episode.branches {
		if r.report.Branches[branchRuntime.reportIndex].Kind == kind {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func buildWorkloadCandidates(
	window *model.BaselineTemplateWindow,
	baselineReady bool,
	validWindows int,
	profiles []model.BaselineTemplateProfile,
) []workloadCandidate {
	candidates := make([]workloadCandidate, 0)
	dimensions := diagnosis.WorkloadDimensions()
	for _, delta := range window.Templates {
		if delta.Delta == nil || delta.Metrics == nil {
			continue
		}
		identity := model.BaselineTemplateIdentity{
			Scope:          delta.Scope,
			Database:       cloneString(delta.Database),
			Digest:         delta.Digest,
			Template:       cloneString(delta.Template),
			TemplateStatus: delta.TemplateStatus,
		}
		for _, dimension := range dimensions {
			candidate, ok := evaluateWorkloadMetric(
				window,
				delta,
				identity,
				dimension,
				baselineReady,
				validWindows,
				profiles,
			)
			if ok {
				candidates = append(candidates, candidate)
			}
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].key < candidates[j].key
	})
	return candidates
}

func evaluateWorkloadMetric(
	window *model.BaselineTemplateWindow,
	delta model.DigestTemplateDelta,
	identity model.BaselineTemplateIdentity,
	metric diagnosis.WorkloadDimensionDefinition,
	baselineReady bool,
	validWindows int,
	profiles []model.BaselineTemplateProfile,
) (workloadCandidate, bool) {
	observed := metric.CurrentRate(*delta.Metrics)
	keyDatabase := ""
	if identity.Database != nil {
		keyDatabase = *identity.Database
	}
	key := fmt.Sprintf(
		"workload:%s:%s:%s:%s",
		metric.Metric,
		identity.Scope,
		keyDatabase,
		identity.Digest,
	)
	if !baselineReady {
		if delta.Status != model.DigestChangeNewInWindow ||
			observed <= 0 ||
			observed < metric.Minimum {
			return workloadCandidate{}, false
		}
		observedCopy := observed
		minimumCopy := metric.Minimum
		return workloadCandidate{
			key:    key,
			metric: metric.Metric,
			evidence: model.BaselineEvidenceItem{
				At:              window.EndAt,
				Role:            "fact",
				Code:            "template_new_work",
				Metric:          metric.Metric,
				Observed:        &observedCopy,
				AbsoluteMinimum: &minimumCopy,
				Direct:          true,
				Template:        &identity,
				Missing:         append([]string{}, window.Quality.Missing...),
			},
		}, true
	}
	values := make([]float64, validWindows)
	if profile, found := findWorkloadProfile(profiles, identity); found {
		values = append([]float64{}, metric.BaselineSeries(profile)...)
	}
	if len(values) != validWindows {
		values = make([]float64, validWindows)
	}
	stats := significantGrowth(observed, values, metric.Minimum)
	if !stats.Triggered {
		return workloadCandidate{}, false
	}
	observedCopy := observed
	baselineCopy := stats.Baseline
	thresholdCopy := stats.Threshold
	madCopy := stats.MAD
	minimumCopy := metric.Minimum
	return workloadCandidate{
		key:    key,
		metric: metric.Metric,
		evidence: model.BaselineEvidenceItem{
			At:              window.EndAt,
			Role:            "inference",
			Code:            "template_relative_growth",
			Metric:          metric.Metric,
			Observed:        &observedCopy,
			Baseline:        &baselineCopy,
			Threshold:       &thresholdCopy,
			MAD:             &madCopy,
			AbsoluteMinimum: &minimumCopy,
			Direct:          false,
			Template:        &identity,
			Missing:         append([]string{}, window.Quality.Missing...),
		},
	}, true
}

func findWorkloadProfile(
	profiles []model.BaselineTemplateProfile,
	identity model.BaselineTemplateIdentity,
) (model.BaselineTemplateProfile, bool) {
	for _, profile := range profiles {
		if profile.Scope == identity.Scope &&
			profile.Digest == identity.Digest &&
			stringPointerEqual(profile.Database, identity.Database) {
			return profile, true
		}
	}
	return model.BaselineTemplateProfile{}, false
}

func (r *baselineRuntime) processCPU(node baselineNode) {
	index := node.index
	interval := &r.report.CPUIntervals[index]
	intervalStart := baselineInstant{monotonicNS: node.startMonoNS, wall: interval.CPU.StartAt}
	intervalEnd := baselineInstant{monotonicNS: node.endMonoNS, wall: interval.CPU.EndAt}
	valid := node.cpuValid
	cores := interval.CPU.MySQL.Cores
	capacityPressure := cpuDirectPressure(interval.CPU)
	signalPressure, threadsRunning := r.signalStateAt(intervalEnd)
	logicalCPUs := 0
	if interval.CPU.Host.LogicalCPUs != nil {
		logicalCPUs = *interval.CPU.Host.LogicalCPUs
	} else if interval.CPU.Capacity.EffectiveCores != nil {
		logicalCPUs = int(math.Ceil(*interval.CPU.Capacity.EffectiveCores))
	}
	runningBacklog := threadsRunning != nil &&
		logicalCPUs > 0 &&
		*threadsRunning > uint64(logicalCPUs)
	queuePressure := signalPressure || runningBacklog
	nearCoreBacklog := r.nearCoreThread(node) &&
		threadsRunning != nil &&
		*threadsRunning > 1
	directPressure := capacityPressure || nearCoreBacklog
	directCode := ""
	if nearCoreBacklog {
		directCode = "cpu_near_core_backlog"
	} else if capacityPressure {
		directCode = "cpu_capacity_threshold"
	}
	var relative statsResult
	relativeReady := false

	if r.episode == nil {
		eligible := eligibleCPUHistory(r.cpuHistory, intervalEnd.monotonicNS)
		relativeReady = len(eligible) >= baselineMinWindows
		if valid && cores != nil && relativeReady {
			relative = significantGrowth(*cores, cpuHistoryValues(eligible), baselineCPUAbsoluteMin)
		}
	} else {
		snapshot := &r.report.Snapshots[r.episode.snapshotIndex]
		relativeReady = snapshot.CPUReady
		if valid && cores != nil && relativeReady {
			relative = significantGrowth(*cores, snapshot.CPUValues, baselineCPUAbsoluteMin)
		}
	}
	triggered := valid && cores != nil &&
		(directPressure || (relativeReady && relative.Triggered))
	interval.BaselineReady = relativeReady
	interval.RelativeEvaluated = relativeReady
	interval.Triggered = triggered

	branchRuntime := (*baselineBranchRuntime)(nil)
	if r.episode != nil {
		branchRuntime = r.episode.branches[model.BaselineBranchCPU]
		if branchRuntime != nil {
			snapshotID := r.report.Snapshots[r.episode.snapshotIndex].ID
			interval.BaselineID = &snapshotID
		}
	}
	if branchRuntime == nil && triggered {
		r.startCPUBranch(interval, intervalEnd, directPressure, relative, directCode, queuePressure)
		return
	}
	if branchRuntime == nil {
		if r.episode == nil &&
			valid &&
			cores != nil &&
			(!r.hasEpisodeFree ||
				intervalStart.monotonicNS >= r.episodeFreeAfter.monotonicNS) {
			r.cpuHistory = append(r.cpuHistory, baselineCPUHistoryItem{
				interval:  *interval,
				endMonoNS: intervalEnd.monotonicNS,
			})
		}
		return
	}

	branch := &r.report.Branches[branchRuntime.reportIndex]
	if branch.Status == model.BaselineBranchConfirmed {
		if !valid {
			reason := node.gapReason
			if reason == "" {
				reason = cpuGapReason(interval.CPU)
			}
			r.interruptRecovery(r.episode, branchRuntime, intervalEnd, reason)
			return
		}
		if triggered {
			r.interruptRecovery(r.episode, branchRuntime, intervalEnd, "anomaly_recurred")
			appendBranchEvidence(
				branch,
				cpuEvidenceWithCode(interval.CPU, directPressure, relative, directCode),
			)
			return
		}
		snapshot := &r.report.Snapshots[r.episode.snapshotIndex]
		if !cpuHealthyForRecovery(interval.CPU, snapshot, relative, queuePressure) {
			r.interruptRecovery(r.episode, branchRuntime, intervalEnd, "health_unknown")
			return
		}
		episode := r.episode
		r.advanceRecovery(
			episode,
			model.BaselineBranchCPU,
			branchRuntime,
			intervalStart,
			intervalEnd,
		)
		return
	}

	if !valid {
		episode := r.episode
		r.closeShortPeak(episode, model.BaselineBranchCPU, branchRuntime,
			branchRuntime.lastAbnormalAt, intervalEnd)
		return
	}
	branchRuntime.cpuRecent = append(branchRuntime.cpuRecent, triggered)
	if len(branchRuntime.cpuRecent) > 5 {
		branchRuntime.cpuRecent = branchRuntime.cpuRecent[len(branchRuntime.cpuRecent)-5:]
	}
	if triggered {
		branchRuntime.lastAbnormalAt = intervalEnd
		appendBranchEvidence(
			branch,
			cpuEvidenceWithCode(interval.CPU, directPressure, relative, directCode),
		)
	}
	if directPressure || queuePressure {
		branchRuntime.cpuPressure = true
	}
	count := 0
	for _, hit := range branchRuntime.cpuRecent {
		if hit {
			count++
		}
	}
	if count >= 3 && branchRuntime.cpuPressure {
		r.confirmBranch(r.episode, branchRuntime, intervalEnd)
		return
	}
	if len(branchRuntime.cpuRecent) == 5 {
		episode := r.episode
		r.closeShortPeak(episode, model.BaselineBranchCPU, branchRuntime,
			branchRuntime.lastAbnormalAt, intervalEnd)
		if triggered && (r.episode == nil ||
			r.episode.branches[model.BaselineBranchCPU] == nil) {
			r.startCPUBranch(interval, intervalEnd, directPressure, relative, directCode, queuePressure)
		}
	}
}

func (r *baselineRuntime) startCPUBranch(
	interval *model.BaselineCPUInterval,
	at baselineInstant,
	directPressure bool,
	relative statsResult,
	directCode string,
	queuePressure bool,
) {
	episode := r.ensureEpisode(at)
	snapshotID := r.report.Snapshots[episode.snapshotIndex].ID
	interval.BaselineID = &snapshotID
	branchRuntime := r.createBranch(
		model.BaselineBranchCPU,
		model.BaselineBranchCPU,
		at,
		[]model.BaselineEvidenceItem{
			cpuEvidenceWithCode(interval.CPU, directPressure, relative, directCode),
		},
		interval.CPU.Quality.Missing,
	)
	branchRuntime.cpuRecent = []bool{true}
	branchRuntime.cpuPressure = directPressure || queuePressure
}

func (r *baselineRuntime) signalStateAt(at baselineInstant) (bool, *uint64) {
	if r.lastSignalIndex < 0 || r.lastSignalIndex >= len(r.report.SignalSnapshots) {
		return false, nil
	}
	snapshot := r.report.SignalSnapshots[r.lastSignalIndex]
	maxAge := 5 * time.Second
	if r.value.Signal != nil && r.value.Signal.RequestedIntervalNS > 0 {
		maxAge = time.Duration(r.value.Signal.RequestedIntervalNS)
	}
	ageNS := at.monotonicNS - snapshot.Signal.MonotonicNS
	if ageNS < 0 || ageNS > int64(maxAge) {
		return false, nil
	}
	rowLocks := snapshot.Signal.RowLocks
	if (rowLocks.CurrentWaits != nil && *rowLocks.CurrentWaits > 0) ||
		len(rowLocks.Blockers) > 0 ||
		len(rowLocks.Chains) > 0 {
		return true, snapshot.Signal.Global.ThreadsRunning
	}
	connection := snapshot.Signal.Connection
	if (connection.ConnectionUtilization != nil &&
		*connection.ConnectionUtilization >= 0.90) ||
		connection.ConnectionRefusalState == model.RefusalStateIncreased {
		return true, snapshot.Signal.Global.ThreadsRunning
	}
	return false, snapshot.Signal.Global.ThreadsRunning
}

func (r *baselineRuntime) nearCoreThread(cpu baselineNode) bool {
	if r.attributionReport == nil || r.value.Attribution == nil {
		return false
	}
	for index, candidate := range r.attributionReport.Intervals {
		if index+1 >= len(r.value.Attribution.Rounds) {
			break
		}
		startMonoNS := r.value.Attribution.Rounds[index].Post.MonotonicNS
		endMonoNS := r.value.Attribution.Rounds[index+1].Pre.MonotonicNS
		if endMonoNS <= cpu.startMonoNS || startMonoNS >= cpu.endMonoNS {
			continue
		}
		for _, attribution := range candidate.Attributions {
			if attribution.Cores >= 0.90 {
				return true
			}
		}
	}
	return false
}

func (r *baselineRuntime) processSignal(node baselineNode) {
	index := node.index
	r.lastSignalIndex = index
	snapshot := r.report.SignalSnapshots[index].Signal
	continuityReason := signalContinuityReason(snapshot)
	lock := evaluateLockSignal(snapshot, continuityReason)
	r.processSignalBranch(
		model.BaselineBranchLock,
		lock,
		baselineInstant{monotonicNS: node.endMonoNS, wall: snapshot.CapturedAt},
	)
	connection := evaluateConnectionSignal(snapshot, continuityReason)
	r.processSignalBranch(
		model.BaselineBranchConnection,
		connection,
		baselineInstant{monotonicNS: node.endMonoNS, wall: snapshot.CapturedAt},
	)
	ioSignal := evaluateIOSignal(snapshot, continuityReason)
	r.processSignalBranch(
		model.BaselineBranchIO,
		ioSignal,
		baselineInstant{monotonicNS: node.endMonoNS, wall: snapshot.CapturedAt},
	)
}

type signalBranchEvaluation struct {
	abnormal      bool
	healthy       bool
	valid         bool
	direct        bool
	invalidReason string
	evidence      []model.BaselineEvidenceItem
	missing       []string
}

func (r *baselineRuntime) processSignalBranch(
	kind string,
	evaluation signalBranchEvaluation,
	instant baselineInstant,
) {
	var branchRuntime *baselineBranchRuntime
	if r.episode != nil {
		branchRuntime = r.episode.branches[kind]
	}
	if branchRuntime == nil {
		if !evaluation.valid || !evaluation.abnormal {
			return
		}
		r.ensureEpisode(instant)
		branchRuntime = r.createBranch(
			kind,
			kind,
			instant,
			evaluation.evidence,
			evaluation.missing,
		)
		if evaluation.direct {
			r.confirmBranch(r.episode, branchRuntime, instant)
		}
		return
	}
	branch := &r.report.Branches[branchRuntime.reportIndex]
	if branch.Status == model.BaselineBranchConfirmed {
		if !evaluation.valid {
			reason := evaluation.invalidReason
			if reason == "" {
				reason = "signal_gap"
			}
			r.interruptRecovery(r.episode, branchRuntime, instant, reason)
			return
		}
		if evaluation.abnormal {
			r.interruptRecovery(r.episode, branchRuntime, instant, "anomaly_recurred")
			appendSignalEvidence(branch, evaluation.evidence)
			return
		}
		if !evaluation.healthy {
			r.interruptRecovery(r.episode, branchRuntime, instant, "health_unknown")
			return
		}
		episode := r.episode
		r.advanceRecovery(episode, kind, branchRuntime, instant, instant)
		return
	}
	if !evaluation.valid {
		episode := r.episode
		r.closeShortPeak(episode, kind, branchRuntime,
			branchRuntime.lastAbnormalAt, instant)
		return
	}
	if evaluation.abnormal {
		branchRuntime.consecutive++
		branchRuntime.lastAbnormalAt = instant
		appendSignalEvidence(branch, evaluation.evidence)
		if evaluation.direct || branchRuntime.consecutive >= 2 {
			r.confirmBranch(r.episode, branchRuntime, instant)
		}
		return
	}
	if evaluation.healthy {
		episode := r.episode
		r.closeShortPeak(episode, kind, branchRuntime,
			branchRuntime.lastAbnormalAt, instant)
	}
}

func signalContinuityReason(snapshot model.SignalSnapshotReport) string {
	for _, flag := range snapshot.Quality.Flags {
		switch flag {
		case model.FlagMonotonicRegression,
			model.FlagServerGenerationChanged,
			model.FlagConnectionRefusalRegression,
			model.FlagInnodbIOCounterRegression:
			return flag
		}
	}
	for _, flag := range snapshot.Quality.Flags {
		switch flag {
		case model.FlagSamplingGap:
			return flag
		}
	}
	if snapshot.Quality.Status == model.QualityInvalid {
		return "health_unknown"
	}
	return ""
}

func evaluateLockSignal(
	snapshot model.SignalSnapshotReport,
	continuityReason string,
) signalBranchEvaluation {
	currentWaits := snapshot.RowLocks.CurrentWaits
	rows := snapshot.RowLocks
	abnormal := (rows.CurrentWaits != nil && *rows.CurrentWaits > 0) ||
		len(rows.Edges) > 0 ||
		len(rows.Blockers) > 0 ||
		len(rows.Chains) > 0 ||
		len(rows.Unresolved) > 0
	healthy := currentWaits != nil && *currentWaits == 0 && !abnormal
	valid := continuityReason == "" && (abnormal || healthy)
	direct := len(rows.Edges) > 0
	invalidReason := continuityReason
	if invalidReason == "" && !valid {
		invalidReason = "health_unknown"
	}
	var observed *float64
	if currentWaits != nil {
		value := float64(*currentWaits)
		observed = &value
	}
	evidence := []model.BaselineEvidenceItem{{
		At:       snapshot.CapturedAt,
		Role:     "fact",
		Code:     "lock_wait_observed",
		Observed: observed,
		Direct:   abnormal,
		Missing:  append([]string{}, snapshot.Quality.Missing...),
	}}
	if len(rows.Edges) > 0 {
		count := float64(len(rows.Edges))
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       snapshot.CapturedAt,
			Role:     "fact",
			Code:     model.EvidenceFactRowLockEdgesObserved,
			Observed: &count,
			Direct:   true,
		})
	}
	if len(rows.Blockers) > 0 {
		count := float64(len(rows.Blockers))
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       snapshot.CapturedAt,
			Role:     "inference",
			Code:     model.EvidenceInferenceRowLockBlockersRanked,
			Observed: &count,
			Direct:   true,
		})
	}
	if len(rows.Unresolved) > 0 {
		count := float64(len(rows.Unresolved))
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       snapshot.CapturedAt,
			Role:     "inference",
			Code:     model.EvidenceInferenceRowLockWaitUnresolved,
			Observed: &count,
			Direct:   false,
		})
	}
	if pending := metadataPendingCount(snapshot.Metadata); pending > 0 {
		count := float64(pending)
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       snapshot.CapturedAt,
			Role:     "inference",
			Code:     model.EvidenceInferenceMetadataLockCandidates,
			Observed: &count,
			Direct:   false,
		})
	}
	return signalBranchEvaluation{
		abnormal:      abnormal,
		healthy:       healthy,
		valid:         valid,
		direct:        direct,
		invalidReason: invalidReason,
		evidence:      evidence,
		missing:       append([]string{}, snapshot.Quality.Missing...),
	}
}

func evaluateConnectionSignal(
	snapshot model.SignalSnapshotReport,
	continuityReason string,
) signalBranchEvaluation {
	connection := snapshot.Connection
	refusal := connection.ConnectionRefusalState == model.RefusalStateIncreased &&
		connection.ConnectionRefusalDelta != nil &&
		*connection.ConnectionRefusalDelta > 0
	pressure := connection.ConnectionUtilization != nil &&
		*connection.ConnectionUtilization >= 0.90
	abnormal := refusal || pressure
	healthy := connection.ConnectionUtilization != nil &&
		*connection.ConnectionUtilization < 0.90 &&
		(connection.ConnectionRefusalState == model.RefusalStateNone ||
			connection.ConnectionRefusalState == model.RefusalStateBaseline)
	regressed := connection.ConnectionRefusalState == model.RefusalStateCounterRegression
	valid := continuityReason == "" && !regressed && (abnormal || healthy)
	invalidReason := continuityReason
	if invalidReason == "" && regressed {
		invalidReason = model.FlagConnectionRefusalRegression
	}
	if invalidReason == "" && !valid {
		invalidReason = "health_unknown"
	}
	observed := connection.ConnectionUtilization
	metric := "connection_utilization"
	if refusal {
		value := float64(*connection.ConnectionRefusalDelta)
		observed = &value
		metric = "connection_refusal_delta"
	}
	code := "connection_pressure_observed"
	if refusal {
		code = "connection_refusal_increased"
	}
	return signalBranchEvaluation{
		abnormal:      abnormal,
		healthy:       healthy,
		valid:         valid,
		direct:        refusal,
		invalidReason: invalidReason,
		evidence: []model.BaselineEvidenceItem{{
			At:       snapshot.CapturedAt,
			Role:     "fact",
			Code:     code,
			Metric:   metric,
			Observed: observed,
			Direct:   abnormal,
			Missing:  append([]string{}, snapshot.Quality.Missing...),
		}},
		missing: append([]string{}, snapshot.Quality.Missing...),
	}
}

func evaluateIOSignal(
	snapshot model.SignalSnapshotReport,
	continuityReason string,
) signalBranchEvaluation {
	ioReport := snapshot.IO
	abnormal := ioReport.SynchronizedEvidence &&
		ioReport.State == model.IOObservationElevated
	healthy := ioReport.State == model.IOObservationNormal
	valid := continuityReason == "" && (abnormal || healthy)
	invalidReason := continuityReason
	switch {
	case invalidReason != "":
	case ioReport.State == model.IOObservationCounterRegression:
		invalidReason = model.FlagInnodbIOCounterRegression
	case ioReport.State == model.IOObservationServerRestarted:
		invalidReason = model.FlagServerGenerationChanged
	case ioReport.State == model.IOObservationSamplingGap:
		invalidReason = model.FlagSamplingGap
	case ioReport.State == model.IOObservationUnavailable:
		if ioReport.Source == model.SignalSourcePermissionDenied {
			invalidReason = model.ReasonInnodbIOPermissionDenied
		} else if ioReport.Source == model.SignalSourceTimeout {
			invalidReason = model.ReasonInnodbIOTimeout
		} else {
			invalidReason = model.ReasonInnodbIOUnavailable
		}
	case ioReport.State == model.IOObservationRestricted || !valid:
		invalidReason = "innodb_io_evidence_incomplete"
	}
	evidence := ioBranchEvidence(snapshot.CapturedAt, ioReport)
	missing := append([]string{}, ioReport.Quality.Missing...)
	for _, reason := range snapshot.Quality.Missing {
		if reason == model.ReasonGlobalStatusPermissionDenied ||
			reason == model.ReasonGlobalStatusTimeout ||
			reason == model.ReasonGlobalStatusUnavailable ||
			reason == model.ReasonUptimeUnavailable ||
			reason == model.ReasonServerGenerationUnavailable {
			missing = append(missing, reason)
		}
	}
	return signalBranchEvaluation{
		abnormal:      abnormal,
		healthy:       healthy,
		valid:         valid,
		direct:        false,
		invalidReason: invalidReason,
		evidence:      evidence,
		missing:       normalizeStrings(missing),
	}
}

func ioBranchEvidence(
	at time.Time,
	report model.SignalIOReport,
) []model.BaselineEvidenceItem {
	evidence := []model.BaselineEvidenceItem{}
	if value, metric, ok := firstPositiveIODelta(report); ok {
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       at,
			Role:     "fact",
			Code:     model.EvidenceFactInnodbDataActivity,
			Metric:   metric,
			Observed: float64Pointer(float64(value)),
			Direct:   true,
			Missing:  append([]string{}, report.Quality.Missing...),
		})
	}
	if report.LogWaitsDelta != nil && *report.LogWaitsDelta > 0 {
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       at,
			Role:     "fact",
			Code:     model.EvidenceFactInnodbWaitPressure,
			Metric:   "innodb_log_waits_delta",
			Observed: float64Pointer(float64(*report.LogWaitsDelta)),
			Direct:   true,
			Missing:  append([]string{}, report.Quality.Missing...),
		})
	} else if report.BufferPoolWaitFreeDelta != nil &&
		*report.BufferPoolWaitFreeDelta > 0 {
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       at,
			Role:     "fact",
			Code:     model.EvidenceFactInnodbWaitPressure,
			Metric:   "innodb_buffer_pool_wait_free_delta",
			Observed: float64Pointer(float64(*report.BufferPoolWaitFreeDelta)),
			Direct:   true,
			Missing:  append([]string{}, report.Quality.Missing...),
		})
	}
	if value, metric, ok := firstPositivePendingIO(report); ok {
		evidence = append(evidence, model.BaselineEvidenceItem{
			At:       at,
			Role:     "fact",
			Code:     model.EvidenceFactInnodbPendingIO,
			Metric:   metric,
			Observed: float64Pointer(float64(value)),
			Direct:   true,
			Missing:  append([]string{}, report.Quality.Missing...),
		})
	}
	return evidence
}

func firstPositiveIODelta(
	report model.SignalIOReport,
) (uint64, string, bool) {
	for _, candidate := range []struct {
		metric string
		value  *uint64
	}{
		{"innodb_data_read_delta", report.DataReadDelta},
		{"innodb_data_reads_delta", report.DataReadsDelta},
		{"innodb_data_written_delta", report.DataWrittenDelta},
		{"innodb_data_writes_delta", report.DataWritesDelta},
		{"innodb_log_write_requests_delta", report.LogWriteRequestsDelta},
		{"innodb_log_writes_delta", report.LogWritesDelta},
		{"innodb_buffer_pool_read_requests_delta", report.BufferPoolReadRequestsDelta},
		{"innodb_buffer_pool_reads_delta", report.BufferPoolReadsDelta},
	} {
		if candidate.value != nil && *candidate.value > 0 {
			return *candidate.value, candidate.metric, true
		}
	}
	return 0, "", false
}

func firstPositivePendingIO(
	report model.SignalIOReport,
) (uint64, string, bool) {
	for _, candidate := range []struct {
		metric string
		value  *uint64
	}{
		{"innodb_data_pending_reads", report.DataPendingReads},
		{"innodb_data_pending_writes", report.DataPendingWrites},
		{"innodb_os_log_pending_fsyncs", report.OSLogPendingFsyncs},
		{"innodb_os_log_pending_writes", report.OSLogPendingWrites},
	} {
		if candidate.value != nil && *candidate.value > 0 {
			return *candidate.value, candidate.metric, true
		}
	}
	return 0, "", false
}

func float64Pointer(value float64) *float64 {
	return &value
}

func metadataPendingCount(metadata model.SignalMetadataReport) uint64 {
	var total uint64
	for _, object := range metadata.Objects {
		for _, count := range object.Pending {
			total += count.Count
		}
	}
	return total
}

func eventID(report *model.BaselineReplayReport, index int) string {
	if index < 0 || index >= len(report.Events) {
		return ""
	}
	return report.Events[index].ID
}

func containsString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func appendBranchEvidence(
	branch *model.BaselineBranch,
	item model.BaselineEvidenceItem,
) {
	if len(branch.Evidence) >= baselineBranchEvidenceLimit {
		branch.Evidence = append(
			branch.Evidence[:baselineBranchEvidenceLimit-1],
			item,
		)
	} else {
		branch.Evidence = append(branch.Evidence, item)
	}
	branch.Missing = normalizeStrings(append(branch.Missing, item.Missing...))
}

func appendSignalEvidence(
	branch *model.BaselineBranch,
	items []model.BaselineEvidenceItem,
) {
	for _, item := range items {
		appendBranchEvidence(branch, item)
	}
}
