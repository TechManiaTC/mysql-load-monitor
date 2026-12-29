package lifecycle

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

const (
	appRecoveryDurationNS = int64(60 * time.Second)
	appContinuityGapNS    = int64(15 * time.Second)
	appEvidenceLimit      = 256
)

type applicationAnalysis struct {
	Current  *AppReading
	Episodes []*appEpisode
	Samples  []appSamplePoint
}

type appSamplePoint struct {
	At                time.Time
	MonotonicNS       int64
	EvidenceID        string
	Reading           *AppReading
	Valid             bool
	Reason            string
	CaptureGeneration string
	Epoch             int
	BindingSignature  string
}

type appEpisode struct {
	ID                   string
	ObservationID        string
	SceneID              string
	StartedAt            time.Time
	TriggeredMonotonicNS int64
	ConfirmedAt          *time.Time
	RecoveredAt          *time.Time
	EndedAt              *time.Time
	State                string
	PostWindowStart      time.Time
	PostWindowEnd        time.Time
	Branches             []*appBranch
	Timeline             []model.BaselineTimelineEntry
}

type eventGroup struct {
	baselineIndices []int
	episodes        []*appEpisode
	start           time.Time
	end             *time.Time
}

type appBranch struct {
	ID                     string
	Kind                   string
	Key                    string
	Alias                  string
	TargetDatabase         string
	StartedAt              time.Time
	ConfirmedAt            *time.Time
	RecoveredAt            *time.Time
	EndedAt                *time.Time
	Status                 string
	Evidence               []model.BaselineEvidenceItem
	Missing                []string
	Recovery               model.BaselineRecoveryProgress
	lastAbnormalAt         time.Time
	consecutiveWait        int
	consecutiveWindows     int
	healthySinceMono       int64
	frozenThreadBaseline   *appThreadBaselineSnapshot
	threadLatencyTriggered bool
	threadErrorTriggered   bool
}

type appSample struct {
	at                time.Time
	monotonicNS       int64
	epoch             int
	captureGeneration string
	app               protocol.AppObservation
	bindingSignature  string
}

type appPoolPrevious struct {
	monotonicNS    int64
	generation     string
	pool           protocol.AppPoolObservation
	lastAcquireAvg *float64
	lastUsageAvg   *float64
}

type appPoolEvaluation struct {
	waiting         bool
	timeoutDelta    *float64
	timeoutIncrease bool
	borrowedFull    bool
	usageRise       bool
	acquireAvg      *float64
	usageAvg        *float64
	previousUsage   *float64
}

func analyzeApplication(
	instanceID string,
	targetDatabase string,
	batches []Batch,
	gapEpochs []int,
) applicationAnalysis {
	samples := collectAppSamples(batches, gapEpochs)
	analysis := applicationAnalysis{}
	if len(samples) == 0 {
		return analysis
	}
	var currentEpisode *appEpisode
	episodes := make([]*appEpisode, 0)
	active := make(map[string]*appBranch)
	previousPools := make(map[string]*appPoolPrevious)
	var previousSample *appSample
	previousUsable := false
	var lastReading *AppReading
	var threadState appThreadReadingState
	threadTracker := appThreadTracker{}

	for index := range samples {
		sample := samples[index]
		if previousSample != nil &&
			sample.monotonicNS == previousSample.monotonicNS &&
			sample.at.Equal(previousSample.at) {
			continue
		}
		targetValid := sample.app.Enabled &&
			(sample.app.Status == protocol.AppStatusAvailable ||
				sample.app.Status == protocol.AppStatusPartial) &&
			sample.app.TargetDatabase == targetDatabase
		group := sample.app.Groups.HikariCP
		groupValid := targetValid &&
			group.Freshness == protocol.AppFreshnessCurrent &&
			(group.Status == protocol.AppGroupAvailable ||
				group.Status == protocol.AppGroupPartial)
		tomcatGroupValid := targetValid &&
			sample.app.Groups.Tomcat.Freshness == protocol.AppFreshnessCurrent &&
			(sample.app.Groups.Tomcat.Status == protocol.AppGroupAvailable ||
				sample.app.Groups.Tomcat.Status == protocol.AppGroupPartial) &&
			sample.app.Tomcat != nil
		httpGroupValid := targetValid &&
			sample.app.Groups.HTTP.Freshness == protocol.AppFreshnessCurrent &&
			(sample.app.Groups.HTTP.Status == protocol.AppGroupAvailable ||
				sample.app.Groups.HTTP.Status == protocol.AppGroupPartial) &&
			sample.app.HTTP != nil
		currentEpisode, threadState = threadTracker.process(
			active,
			currentEpisode,
			&episodes,
			instanceID,
			sample,
			targetValid,
			tomcatGroupValid,
			httpGroupValid,
		)
		currentUsable := targetValid && groupValid
		continuityReason := ""
		if previousUsable && currentUsable {
			continuityReason = appContinuityBreak(previousSample, &sample)
		}
		if continuityReason != "" {
			for _, alias := range sortedAppBranchAliases(
				active,
				model.BaselineBranchAppPool,
			) {
				branch := active[alias]
				if branch == nil {
					continue
				}
				breakAppPoolBranch(
					active,
					currentEpisode,
					alias,
					branch,
					sample.at,
					continuityReason,
				)
			}
			clear(previousPools)
			currentEpisode = settleAppEpisode(
				currentEpisode,
				active,
				sample.at,
			)
		}

		pools := make(map[string]protocol.AppPoolObservation)
		if targetValid {
			for _, pool := range sample.app.Pools {
				if pool.TargetDatabase == targetDatabase {
					pools[pool.Alias] = pool
				}
			}
		}
		if !groupValid {
			reason := appInvalidReason(sample.app, targetDatabase)
			for _, alias := range sortedAppBranchAliases(
				active,
				model.BaselineBranchAppPool,
			) {
				branch := active[alias]
				if branch == nil {
					continue
				}
				breakAppPoolBranch(
					active,
					currentEpisode,
					alias,
					branch,
					sample.at,
					reason,
				)
			}
			clear(previousPools)
			currentEpisode = settleAppEpisode(
				currentEpisode,
				active,
				sample.at,
			)
			lastReading = buildAppReading(sample.app, targetDatabase)
			applyAppThreadReading(lastReading, threadState)
			pointReason := ""
			if !threadState.valid {
				pointReason = reason
			}
			analysis.Samples = append(analysis.Samples, appSamplePoint{
				At:                sample.at.UTC(),
				MonotonicNS:       sample.monotonicNS,
				EvidenceID:        appEvidenceID(instanceID, sample),
				Reading:           lastReading,
				Valid:             threadState.valid,
				Reason:            pointReason,
				CaptureGeneration: sample.captureGeneration,
				Epoch:             sample.epoch,
				BindingSignature:  sample.bindingSignature,
			})
			previousSample = &samples[index]
			previousUsable = false
			continue
		}

		for _, alias := range sortedAppBranchAliases(
			active,
			model.BaselineBranchAppPool,
		) {
			branch := active[alias]
			if branch == nil {
				continue
			}
			if _, present := pools[alias]; !present {
				breakAppPoolBranch(
					active,
					currentEpisode,
					alias,
					branch,
					sample.at,
					"application_pool_missing",
				)
				delete(previousPools, alias)
			}
		}

		derived := make(map[string]appPoolDerived)
		for _, alias := range sortedAppPoolAliases(pools) {
			pool := pools[alias]
			branch := active[alias]
			previous := previousPools[alias]
			usable := pool.Mapping == protocol.AppPoolMappingMatched &&
				(pool.Status == protocol.AppGroupAvailable ||
					pool.Status == protocol.AppGroupPartial)
			if !usable {
				if branch != nil {
					breakAppPoolBranch(
						active,
						currentEpisode,
						alias,
						branch,
						sample.at,
						appPoolInvalidReason(pool),
					)
				}
				delete(previousPools, alias)
				continue
			}
			if previous != nil && appPoolCounterRegressed(previous.pool, pool) {
				if branch != nil {
					breakAppPoolBranch(
						active,
						currentEpisode,
						alias,
						branch,
						sample.at,
						"application_counter_regressed",
					)
					if branch.Status == model.BaselineBranchShortPeak {
						branch = nil
						currentEpisode = settleAppEpisode(
							currentEpisode,
							active,
							sample.at,
						)
					}
				}
				delete(previousPools, alias)
				previous = nil
			}
			evaluation := evaluateAppPool(
				pool,
				previous,
				sample,
			)
			derived[alias] = appPoolDerived{
				acquireAvg: evaluation.acquireAvg,
				usageAvg:   evaluation.usageAvg,
			}
			observe := evaluation.waiting ||
				evaluation.borrowedFull ||
				evaluation.usageRise
			abnormal := evaluation.waiting || evaluation.timeoutIncrease
			healthy := pool.Pending != nil &&
				*pool.Pending == 0 &&
				pool.TimeoutTotal != nil

			if branch != nil {
				switch branch.Status {
				case model.BaselineBranchPending:
					if !observe && !evaluation.timeoutIncrease {
						closeAppPendingBranch(
							active,
							currentEpisode,
							alias,
							branch,
							sample.at,
						)
						break
					}
					appendAppObservationEvidence(
						branch,
						sample.at,
						pool,
						evaluation,
					)
					branch.lastAbnormalAt = sample.at.UTC()
					if evaluation.timeoutIncrease {
						confirmAppBranch(
							currentEpisode,
							branch,
							sample.at,
						)
						break
					}
					if evaluation.waiting {
						branch.consecutiveWait++
						if branch.consecutiveWait >= 2 {
							appendAppEvidence(branch, model.BaselineEvidenceItem{
								At:       sample.at.UTC(),
								Role:     "fact",
								Code:     "app_pool_waiting_confirmed",
								Metric:   "pending",
								Observed: cloneFloat(pool.Pending),
								Direct:   true,
							})
							confirmAppBranch(
								currentEpisode,
								branch,
								sample.at,
							)
						}
					} else {
						branch.consecutiveWait = 0
					}
				case model.BaselineBranchConfirmed:
					if abnormal {
						interruptAppRecovery(
							currentEpisode,
							branch,
							sample.at,
							"anomaly_recurred",
						)
						appendAppObservationEvidence(
							branch,
							sample.at,
							pool,
							evaluation,
						)
						branch.lastAbnormalAt = sample.at.UTC()
					} else if healthy {
						if recoverAppBranch(
							active,
							currentEpisode,
							alias,
							branch,
							sample.at,
							sample.monotonicNS,
						) {
							branch = nil
						}
					} else {
						interruptAppRecovery(
							currentEpisode,
							branch,
							sample.at,
							"health_unknown",
						)
					}
				}
			} else if observe || evaluation.timeoutIncrease {
				if currentEpisode == nil ||
					currentEpisode.State == model.BaselineEventRecovered {
					currentEpisode = createAppEpisode(
						instanceID,
						sample,
					)
					episodes = append(episodes, currentEpisode)
				}
				branch = createAppBranch(
					currentEpisode,
					instanceID,
					sample,
					pool,
					evaluation,
				)
				active[alias] = branch
				if evaluation.waiting {
					branch.consecutiveWait = 1
				}
				if evaluation.timeoutIncrease {
					confirmAppBranch(
						currentEpisode,
						branch,
						sample.at,
					)
				}
			}
			if executablePoolPresent(pool) {
				nextPrevious := &appPoolPrevious{
					monotonicNS: sample.monotonicNS,
					generation:  sample.app.Generation,
					pool:        pool,
				}
				if evaluation.acquireAvg != nil {
					nextPrevious.lastAcquireAvg = cloneFloat(evaluation.acquireAvg)
				} else if previous != nil {
					nextPrevious.lastAcquireAvg =
						cloneFloat(previous.lastAcquireAvg)
				}
				if evaluation.usageAvg != nil {
					nextPrevious.lastUsageAvg = cloneFloat(evaluation.usageAvg)
				} else if previous != nil {
					nextPrevious.lastUsageAvg =
						cloneFloat(previous.lastUsageAvg)
				}
				previousPools[alias] = nextPrevious
			}
		}
		currentEpisode = settleAppEpisode(currentEpisode, active, sample.at)
		lastReading = buildAppReading(sample.app, targetDatabase)
		applyAppDerived(lastReading, derived)
		applyAppThreadReading(lastReading, threadState)
		analysis.Samples = append(analysis.Samples, appSamplePoint{
			At:                sample.at.UTC(),
			MonotonicNS:       sample.monotonicNS,
			EvidenceID:        appEvidenceID(instanceID, sample),
			Reading:           lastReading,
			Valid:             true,
			CaptureGeneration: sample.captureGeneration,
			Epoch:             sample.epoch,
			BindingSignature:  sample.bindingSignature,
		})
		previousSample = &samples[index]
		previousUsable = true
	}

	finalizeAppEpisodes(episodes, analysis.Samples)
	analysis.Episodes = episodes
	if lastReading == nil {
		lastReading = buildAppReading(samples[len(samples)-1].app, targetDatabase)
	} else {
		ageApplicationReading(lastReading, analysis.Samples, batches)
	}
	analysis.Current = lastReading
	return analysis
}

func ageApplicationReading(
	reading *AppReading,
	points []appSamplePoint,
	batches []Batch,
) {
	if reading == nil || !reading.Enabled || len(points) == 0 || len(batches) == 0 {
		return
	}
	latestBatchMono := batches[len(batches)-1].MonotonicNS
	lastAppMono := points[len(points)-1].MonotonicNS
	if latestBatchMono < lastAppMono ||
		latestBatchMono-lastAppMono < int64(30*time.Second) {
		return
	}
	if reading.Freshness == protocol.AppFreshnessCurrent ||
		reading.Freshness == protocol.AppFreshnessStale {
		reading.Freshness = protocol.AppFreshnessInterrupted
	}
	if reading.Groups == nil {
		return
	}
	for _, group := range []*AppGroupReading{
		&reading.Groups.HikariCP,
		&reading.Groups.Tomcat,
		&reading.Groups.JVM,
		&reading.Groups.HTTP,
	} {
		if group.Freshness == protocol.AppFreshnessCurrent ||
			group.Freshness == protocol.AppFreshnessStale {
			group.Freshness = protocol.AppFreshnessInterrupted
		}
	}
}

func collectAppSamples(batches []Batch, gapEpochs []int) []appSample {
	samples := make([]appSample, 0)
	for index, batch := range batches {
		if batch.Observations == nil ||
			batch.Observations.Application == nil {
			continue
		}
		app := *batch.Observations.Application
		epoch := 0
		if index < len(gapEpochs) {
			epoch = gapEpochs[index]
		}
		samples = append(samples, appSample{
			at:                app.AttemptedAt.UTC(),
			monotonicNS:       app.MonotonicNS,
			epoch:             epoch,
			captureGeneration: batch.CaptureGeneration,
			app:               app,
			bindingSignature:  appBindingSignature(app),
		})
	}
	return samples
}

func appContinuityBreak(previous, current *appSample) string {
	if previous == nil {
		return ""
	}
	if current.monotonicNS < previous.monotonicNS {
		return "application_monotonic_regression"
	}
	if current.monotonicNS == previous.monotonicNS {
		return "application_sampling_gap"
	}
	if current.epoch != previous.epoch ||
		current.captureGeneration != previous.captureGeneration {
		return "application_sampling_gap"
	}
	if current.monotonicNS-previous.monotonicNS >= appContinuityGapNS {
		return "application_freshness_interrupted"
	}
	if current.app.TargetDatabase != previous.app.TargetDatabase ||
		current.app.Application != previous.app.Application ||
		current.bindingSignature != previous.bindingSignature {
		return "application_binding_changed"
	}
	if current.app.Generation != previous.app.Generation ||
		appJVMStartChanged(previous.app.JVM, current.app.JVM) {
		return "application_generation_changed"
	}
	return ""
}

func appJVMStartChanged(
	previous *protocol.AppJVMObservation,
	current *protocol.AppJVMObservation,
) bool {
	if previous == nil || current == nil ||
		previous.StartTimeSeconds == nil ||
		current.StartTimeSeconds == nil {
		return false
	}
	return math.Abs(
		*current.StartTimeSeconds-*previous.StartTimeSeconds,
	) > 1e-6
}

func evaluateAppPool(
	pool protocol.AppPoolObservation,
	previous *appPoolPrevious,
	sample appSample,
) appPoolEvaluation {
	evaluation := appPoolEvaluation{}
	evaluation.waiting = pool.Pending != nil && *pool.Pending > 0
	evaluation.borrowedFull = pool.Pending != nil &&
		*pool.Pending == 0 &&
		pool.Active != nil &&
		pool.Idle != nil &&
		pool.Max != nil &&
		*pool.Max > 0 &&
		*pool.Active >= *pool.Max &&
		*pool.Idle == 0
	if previous == nil ||
		sample.monotonicNS <= previous.monotonicNS ||
		sample.monotonicNS-previous.monotonicNS >= appContinuityGapNS {
		return evaluation
	}
	if pool.TimeoutTotal != nil &&
		previous.pool.TimeoutTotal != nil &&
		((previous.generation == "" && sample.app.Generation == "") ||
			(previous.generation != "" &&
				sample.app.Generation == previous.generation)) &&
		*pool.TimeoutTotal >= *previous.pool.TimeoutTotal {
		delta := *pool.TimeoutTotal - *previous.pool.TimeoutTotal
		evaluation.timeoutDelta = &delta
		evaluation.timeoutIncrease = delta > 0
	}
	if avg, ok := appCounterDeltaAverage(
		pool.AcquireCount,
		previous.pool.AcquireCount,
		pool.AcquireSeconds,
		previous.pool.AcquireSeconds,
	); ok {
		evaluation.acquireAvg = &avg
	}
	if avg, ok := appCounterDeltaAverage(
		pool.UsageCount,
		previous.pool.UsageCount,
		pool.UsageSeconds,
		previous.pool.UsageSeconds,
	); ok {
		evaluation.usageAvg = &avg
		evaluation.previousUsage = cloneFloat(previous.lastUsageAvg)
		if previous.lastUsageAvg != nil &&
			avg > *previous.lastUsageAvg+1e-9 {
			evaluation.usageRise = true
		}
	}
	return evaluation
}

func appCounterDeltaAverage(
	currentCount *float64,
	previousCount *float64,
	currentTotal *float64,
	previousTotal *float64,
) (float64, bool) {
	if currentCount == nil || previousCount == nil ||
		currentTotal == nil || previousTotal == nil {
		return 0, false
	}
	countDelta := *currentCount - *previousCount
	totalDelta := *currentTotal - *previousTotal
	if countDelta <= 0 || totalDelta < 0 {
		return 0, false
	}
	value := totalDelta / countDelta
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, false
	}
	return value, true
}

func appPoolCounterRegressed(
	previous protocol.AppPoolObservation,
	current protocol.AppPoolObservation,
) bool {
	for _, pair := range [][2]*float64{
		{current.TimeoutTotal, previous.TimeoutTotal},
		{current.AcquireCount, previous.AcquireCount},
		{current.AcquireSeconds, previous.AcquireSeconds},
		{current.UsageCount, previous.UsageCount},
		{current.UsageSeconds, previous.UsageSeconds},
	} {
		if pair[0] != nil && pair[1] != nil && *pair[0] < *pair[1]-1e-12 {
			return true
		}
	}
	return false
}

func createAppEpisode(
	instanceID string,
	sample appSample,
) *appEpisode {
	at := sample.at.UTC()
	seed := fmt.Sprintf("%d:%s", at.UnixNano(), strconv.FormatInt(sample.monotonicNS, 10))
	episode := &appEpisode{
		ID:                   stableIdentifier("app-episode", instanceID, seed),
		ObservationID:        stableIdentifier("obs", instanceID, "app", seed),
		SceneID:              stableIdentifier("scene", instanceID, "app", seed),
		StartedAt:            at,
		TriggeredMonotonicNS: sample.monotonicNS,
		State:                model.BaselineObservationPending,
		PostWindowStart:      at,
		PostWindowEnd:        at.Add(5 * time.Minute),
		Branches:             []*appBranch{},
		Timeline:             []model.BaselineTimelineEntry{},
	}
	appendAppEpisodeTimeline(
		episode,
		at,
		model.BaselineTimelineObservationStarted,
		"",
		model.BaselineObservationPending,
	)
	return episode
}

func createAppBranch(
	episode *appEpisode,
	instanceID string,
	sample appSample,
	pool protocol.AppPoolObservation,
	evaluation appPoolEvaluation,
) *appBranch {
	at := sample.at.UTC()
	seed := fmt.Sprintf(
		"%s:%d:%s",
		pool.Alias,
		at.UnixNano(),
		strconv.FormatInt(sample.monotonicNS, 10),
	)
	branch := &appBranch{
		ID:             stableIdentifier("branch-app", instanceID, seed),
		Kind:           model.BaselineBranchAppPool,
		Key:            pool.Alias,
		Alias:          pool.Alias,
		TargetDatabase: pool.TargetDatabase,
		StartedAt:      at,
		EndedAt:        nil,
		Status:         model.BaselineBranchPending,
		Evidence:       []model.BaselineEvidenceItem{},
		Missing:        []string{},
		Recovery: model.BaselineRecoveryProgress{
			State:      "not_started",
			RequiredNS: appRecoveryDurationNS,
		},
		lastAbnormalAt: at,
	}
	appendAppObservationEvidence(branch, at, pool, evaluation)
	episode.Branches = append(episode.Branches, branch)
	appendAppEpisodeTimeline(
		episode,
		at,
		model.BaselineTimelineBranchStarted,
		branch.ID,
		model.BaselineBranchPending,
	)
	return branch
}

func appendAppObservationEvidence(
	branch *appBranch,
	at time.Time,
	pool protocol.AppPoolObservation,
	evaluation appPoolEvaluation,
) {
	if evaluation.waiting && pool.Pending != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:       at.UTC(),
			Role:     "fact",
			Code:     "app_pool_pending_observed",
			Metric:   "pending",
			Observed: cloneFloat(pool.Pending),
			Direct:   true,
		})
	}
	if evaluation.timeoutIncrease && evaluation.timeoutDelta != nil {
		appendAppTimeoutEvidence(branch, at, evaluation)
	}
	if evaluation.borrowedFull && pool.Active != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:       at.UTC(),
			Role:     "fact",
			Code:     "app_pool_borrowed_full",
			Metric:   "active",
			Observed: cloneFloat(pool.Active),
			Direct:   false,
		})
	}
	if evaluation.usageRise && evaluation.usageAvg != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:       at.UTC(),
			Role:     "fact",
			Code:     "app_pool_usage_duration_increased",
			Metric:   "usage_average_seconds",
			Observed: cloneFloat(evaluation.usageAvg),
			Baseline: cloneFloat(evaluation.previousUsage),
			Direct:   false,
		})
	}
}

func appendAppTimeoutEvidence(
	branch *appBranch,
	at time.Time,
	evaluation appPoolEvaluation,
) {
	if !evaluation.timeoutIncrease || evaluation.timeoutDelta == nil {
		return
	}
	appendAppEvidence(branch, model.BaselineEvidenceItem{
		At:       at.UTC(),
		Role:     "fact",
		Code:     "app_pool_timeout_increased",
		Metric:   "timeout_delta",
		Observed: cloneFloat(evaluation.timeoutDelta),
		Direct:   true,
	})
}

func appendAppEvidence(branch *appBranch, item model.BaselineEvidenceItem) {
	if len(branch.Evidence) >= appEvidenceLimit {
		branch.Evidence = append(
			branch.Evidence[:appEvidenceLimit-1],
			item,
		)
	} else {
		branch.Evidence = append(branch.Evidence, item)
	}
	for _, missing := range item.Missing {
		branch.Missing = appendUniqueString(branch.Missing, missing)
	}
}

func appendAppBranchMissing(branch *appBranch, code string) {
	if code == "" {
		return
	}
	branch.Missing = appendUniqueString(branch.Missing, code)
}

func appendUniqueString(values []string, wanted string) []string {
	for _, value := range values {
		if value == wanted {
			return values
		}
	}
	return append(values, wanted)
}

func sortedAppBranchAliases(
	active map[string]*appBranch,
	kinds ...string,
) []string {
	aliases := make([]string, 0, len(active))
	for alias, branch := range active {
		if len(kinds) > 0 {
			matched := false
			for _, kind := range kinds {
				if appBranchKind(branch) == kind {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	return aliases
}

func sortedAppPoolAliases(
	pools map[string]protocol.AppPoolObservation,
) []string {
	aliases := make([]string, 0, len(pools))
	for alias := range pools {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	return aliases
}

func confirmAppBranch(
	episode *appEpisode,
	branch *appBranch,
	at time.Time,
) {
	if branch.Status != model.BaselineBranchPending {
		return
	}
	confirmed := at.UTC()
	branch.ConfirmedAt = &confirmed
	branch.Status = model.BaselineBranchConfirmed
	branch.Recovery = model.BaselineRecoveryProgress{
		State:      "not_started",
		RequiredNS: appRecoveryDurationNS,
	}
	appendAppEpisodeTimeline(
		episode,
		confirmed,
		model.BaselineTimelineBranchConfirmed,
		branch.ID,
		model.BaselineBranchConfirmed,
	)
	if episode.ConfirmedAt == nil {
		episode.ConfirmedAt = &confirmed
		episode.State = model.BaselineEventActive
		appendAppEpisodeTimeline(
			episode,
			confirmed,
			model.BaselineTimelineEventConfirmed,
			branch.ID,
			model.BaselineEventActive,
		)
	}
}

func closeAppPendingBranch(
	active map[string]*appBranch,
	episode *appEpisode,
	alias string,
	branch *appBranch,
	decisionAt time.Time,
) {
	if branch.Status != model.BaselineBranchPending {
		delete(active, alias)
		return
	}
	endedAt := branch.lastAbnormalAt.UTC()
	branch.Status = model.BaselineBranchShortPeak
	branch.EndedAt = &endedAt
	appendAppEpisodeTimeline(
		episode,
		decisionAt.UTC(),
		model.BaselineTimelineShortPeak,
		branch.ID,
		model.BaselineObservationShortPeak,
	)
	delete(active, alias)
}

func breakAppPoolBranch(
	active map[string]*appBranch,
	episode *appEpisode,
	alias string,
	branch *appBranch,
	at time.Time,
	reason string,
) {
	breakAppBranch(active, episode, alias, branch, at, reason)
}

func breakAppThreadBranch(
	active map[string]*appBranch,
	episode *appEpisode,
	branch *appBranch,
	at time.Time,
	reason string,
) {
	if branch != nil {
		branch.frozenThreadBaseline = nil
	}
	breakAppBranch(
		active,
		episode,
		appThreadActiveMapKey,
		branch,
		at,
		reason,
	)
}

func breakAppBranch(
	active map[string]*appBranch,
	episode *appEpisode,
	alias string,
	branch *appBranch,
	at time.Time,
	reason string,
) {
	if branch.Status == model.BaselineBranchPending {
		closeAppPendingBranch(active, episode, alias, branch, at)
		return
	}
	if branch.Status == model.BaselineBranchConfirmed {
		appendAppBranchMissing(branch, reason)
		interruptAppRecovery(episode, branch, at, reason)
	}
}

func interruptAppRecovery(
	episode *appEpisode,
	branch *appBranch,
	at time.Time,
	reason string,
) {
	if branch.Recovery.State != "accumulating" {
		return
	}
	branch.Recovery.State = "interrupted"
	branch.Recovery.HealthySince = nil
	interrupted := at.UTC()
	branch.Recovery.InterruptedAt = &interrupted
	branch.Recovery.InterruptReason = reason
	appendAppEpisodeTimeline(
		episode,
		interrupted,
		model.BaselineTimelineRecoveryInterrupted,
		branch.ID,
		"interrupted",
	)
}

func recoverAppBranch(
	active map[string]*appBranch,
	episode *appEpisode,
	alias string,
	branch *appBranch,
	at time.Time,
	monotonicNS int64,
) bool {
	if branch.Status != model.BaselineBranchConfirmed {
		return false
	}
	if branch.Recovery.State != "accumulating" {
		healthySince := at.UTC()
		branch.Recovery.State = "accumulating"
		branch.Recovery.HealthySince = &healthySince
		branch.Recovery.HealthyDurationNS = 0
		branch.healthySinceMono = monotonicNS
		appendAppEpisodeTimeline(
			episode,
			healthySince,
			model.BaselineTimelineRecoveryStarted,
			branch.ID,
			"accumulating",
		)
	}
	duration := monotonicNS - branch.healthySinceMono
	if duration < 0 {
		duration = 0
	}
	if duration > appRecoveryDurationNS {
		duration = appRecoveryDurationNS
	}
	branch.Recovery.HealthyDurationNS = duration
	if duration < appRecoveryDurationNS {
		return false
	}
	recovered := at.UTC()
	branch.Status = model.BaselineBranchRecovered
	branch.RecoveredAt = &recovered
	branch.EndedAt = &recovered
	branch.Recovery.State = "complete"
	branch.Recovery.HealthySince = nil
	branch.Recovery.HealthyDurationNS = appRecoveryDurationNS
	appendAppEvidence(branch, model.BaselineEvidenceItem{
		At:       recovered,
		Role:     "counterevidence",
		Code:     "sustained_valid_health_60s",
		Observed: floatPointer(60),
		Direct:   true,
	})
	appendAppEpisodeTimeline(
		episode,
		recovered,
		model.BaselineTimelineBranchRecovered,
		branch.ID,
		model.BaselineBranchRecovered,
	)
	delete(active, alias)
	return true
}

func completeAppEpisodeRecovered(episode *appEpisode, at time.Time) {
	if episode == nil || episode.State == model.BaselineEventRecovered {
		return
	}
	recovered := at.UTC()
	episode.State = model.BaselineEventRecovered
	episode.RecoveredAt = &recovered
	episode.EndedAt = &recovered
	episode.PostWindowStart = recovered
	episode.PostWindowEnd = recovered.Add(5 * time.Minute)
	appendAppEpisodeTimeline(
		episode,
		recovered,
		model.BaselineTimelineEventRecovered,
		"",
		model.BaselineEventRecovered,
	)
}

func settleAppEpisode(
	episode *appEpisode,
	active map[string]*appBranch,
	at time.Time,
) *appEpisode {
	if episode == nil {
		return nil
	}
	if episode.State == model.BaselineEventRecovered {
		return nil
	}
	if episode.ConfirmedAt != nil {
		hasConfirmed := false
		for _, branch := range active {
			if branch != nil &&
				branch.Status == model.BaselineBranchConfirmed {
				hasConfirmed = true
				break
			}
		}
		if !hasConfirmed {
			for _, alias := range sortedAppBranchAliases(active) {
				branch := active[alias]
				if branch != nil &&
					branch.Status == model.BaselineBranchPending {
					closeAppPendingBranch(active, episode, alias, branch, at)
				}
			}
			completeAppEpisodeRecovered(episode, at)
			return nil
		}
		return episode
	}
	for _, alias := range sortedAppBranchAliases(active) {
		branch := active[alias]
		if branch != nil && branch.Status == model.BaselineBranchPending {
			return episode
		}
	}
	if episode.State != model.BaselineObservationShortPeak {
		ended := episode.StartedAt
		for _, branch := range episode.Branches {
			if branch.EndedAt != nil && branch.EndedAt.After(ended) {
				ended = *branch.EndedAt
			}
		}
		episode.State = model.BaselineObservationShortPeak
		episode.EndedAt = &ended
		episode.PostWindowStart = ended
		episode.PostWindowEnd = ended.Add(5 * time.Minute)
	}
	return nil
}

func finalizeAppEpisodes(
	episodes []*appEpisode,
	points []appSamplePoint,
) {
	if len(points) == 0 {
		return
	}
	latest := points[len(points)-1].At
	for _, episode := range episodes {
		if episode.State == model.BaselineObservationPending ||
			episode.State == model.BaselineEventActive {
			if latest.After(episode.StartedAt) {
				episode.PostWindowStart = latest
				episode.PostWindowEnd = latest.Add(5 * time.Minute)
			}
		}
	}
}

func appInvalidReason(
	app protocol.AppObservation,
	targetDatabase string,
) string {
	if !app.Enabled || app.Status == protocol.AppStatusDisabled {
		return "application_disabled"
	}
	if app.TargetDatabase != targetDatabase {
		return "application_binding_mismatch"
	}
	switch app.Status {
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
	}
	group := app.Groups.HikariCP
	switch group.Freshness {
	case protocol.AppFreshnessInterrupted:
		return "application_freshness_interrupted"
	case protocol.AppFreshnessStale:
		return "application_freshness_stale"
	case protocol.AppFreshnessNeverAvailable:
		return "application_hikari_never_available"
	}
	if group.Status == protocol.AppGroupMissing {
		return "application_hikari_missing"
	}
	if group.Status == protocol.AppGroupUnavailable {
		return "application_hikari_unavailable"
	}
	return "application_unavailable"
}

func appPoolInvalidReason(pool protocol.AppPoolObservation) string {
	switch pool.Mapping {
	case protocol.AppPoolMappingAmbiguous:
		return "application_pool_mapping_ambiguous"
	case protocol.AppPoolMappingUnmatched:
		return "application_pool_mapping_unmatched"
	}
	return "application_metrics_incomplete"
}

func executablePoolPresent(pool protocol.AppPoolObservation) bool {
	return pool.Mapping == protocol.AppPoolMappingMatched &&
		(pool.Status == protocol.AppGroupAvailable ||
			pool.Status == protocol.AppGroupPartial)
}

func appBindingSignature(app protocol.AppObservation) string {
	if !app.Enabled || app.Status == protocol.AppStatusDisabled {
		return ""
	}
	entries := make([]string, 0, len(app.Pools))
	for _, pool := range app.Pools {
		entries = append(entries, pool.Alias+"@"+pool.TargetDatabase)
	}
	sort.Strings(entries)
	return app.Application + "|" + app.TargetDatabase + "|" +
		strconv.Itoa(len(entries)) + "|" +
		joinAppBindingEntries(entries)
}

func joinAppBindingEntries(entries []string) string {
	result := ""
	for _, entry := range entries {
		result += entry + ";"
	}
	return result
}

type appPoolDerived struct {
	acquireAvg *float64
	usageAvg   *float64
}

func applyAppDerived(
	reading *AppReading,
	derived map[string]appPoolDerived,
) {
	if reading == nil {
		return
	}
	for index := range reading.Pools {
		value, ok := derived[reading.Pools[index].Alias]
		if !ok {
			continue
		}
		reading.Pools[index].AcquireAverageSeconds = cloneFloat(value.acquireAvg)
		reading.Pools[index].UsageAverageSeconds = cloneFloat(value.usageAvg)
	}
}

func buildAppReading(
	app protocol.AppObservation,
	targetDatabase string,
) *AppReading {
	attempted := app.AttemptedAt.UTC()
	reading := &AppReading{
		AttemptedAt:    &attempted,
		Application:    app.Application,
		TargetDatabase: app.TargetDatabase,
		Enabled:        app.Enabled,
		Status:         app.Status,
		Freshness:      app.Freshness,
		LastSuccessAt:  cloneTimePointer(app.LastSuccessAt),
		Generation:     app.Generation,
		BindingStatus:  appBindingStatus(app, targetDatabase),
		Pools:          make([]AppPoolReading, 0, len(app.Pools)),
		Missing:        []string{},
	}
	reading.Groups = &AppGroupsReading{
		HikariCP: appGroupReading(app.Groups.HikariCP),
		Tomcat:   appGroupReading(app.Groups.Tomcat),
		JVM:      appGroupReading(app.Groups.JVM),
		HTTP:     appGroupReading(app.Groups.HTTP),
	}
	for _, pool := range app.Pools {
		binding := pool.Mapping
		if app.TargetDatabase != targetDatabase {
			binding = "mismatch"
		}
		reading.Pools = append(reading.Pools, AppPoolReading{
			Alias:          pool.Alias,
			TargetDatabase: pool.TargetDatabase,
			Mapping:        pool.Mapping,
			Status:         pool.Status,
			BindingStatus:  binding,
			Active:         cloneFloat(pool.Active),
			Idle:           cloneFloat(pool.Idle),
			Max:            cloneFloat(pool.Max),
			Pending:        cloneFloat(pool.Pending),
			TimeoutTotal:   cloneFloat(pool.TimeoutTotal),
			AcquireCount:   cloneFloat(pool.AcquireCount),
			AcquireSeconds: cloneFloat(pool.AcquireSeconds),
			UsageCount:     cloneFloat(pool.UsageCount),
			UsageSeconds:   cloneFloat(pool.UsageSeconds),
		})
	}
	if app.Tomcat != nil {
		reading.Tomcat = &AppTomcatReading{
			BusyThreads: cloneFloat(app.Tomcat.BusyThreads),
			MaxThreads:  cloneFloat(app.Tomcat.MaxThreads),
			Scope:       app.Tomcat.Scope,
		}
		if app.Tomcat.Scope == protocol.AppMetricScopeBusiness &&
			app.Tomcat.BusyThreads != nil &&
			app.Tomcat.MaxThreads != nil &&
			*app.Tomcat.MaxThreads > 0 {
			utilization := *app.Tomcat.BusyThreads /
				*app.Tomcat.MaxThreads
			reading.Tomcat.Utilization = &utilization
		}
	}
	if app.JVM != nil {
		reading.JVM = &AppJVMReading{
			StartTimeSeconds: cloneFloat(app.JVM.StartTimeSeconds),
			CPUUsage:         cloneFloat(app.JVM.CPUUsage),
			HeapUsedBytes:    cloneFloat(app.JVM.HeapUsedBytes),
			GCPauseCount:     cloneFloat(app.JVM.GCPauseCount),
			GCPauseSeconds:   cloneFloat(app.JVM.GCPauseSeconds),
		}
	}
	if app.HTTP != nil {
		reading.HTTP = &AppHTTPReading{
			CompletedCount:  cloneFloat(app.HTTP.CompletedCount),
			DurationSeconds: cloneFloat(app.HTTP.DurationSeconds),
			Error5xxCount:   cloneFloat(app.HTTP.Error5xxCount),
			Scope:           app.HTTP.Scope,
			Missing:         []string{},
		}
	}
	return reading
}

func appGroupReading(group protocol.AppGroupSummary) AppGroupReading {
	return AppGroupReading{
		Status:        group.Status,
		Freshness:     group.Freshness,
		LastSuccessAt: cloneTimePointer(group.LastSuccessAt),
	}
}

func appBindingStatus(
	app protocol.AppObservation,
	targetDatabase string,
) string {
	if !app.Enabled || app.Status == protocol.AppStatusDisabled {
		return "disabled"
	}
	if app.TargetDatabase != targetDatabase {
		return "mismatch"
	}
	if len(app.Pools) == 0 {
		return "unavailable"
	}
	matched, unmatched, ambiguous := 0, 0, 0
	for _, pool := range app.Pools {
		switch pool.Mapping {
		case protocol.AppPoolMappingMatched:
			matched++
		case protocol.AppPoolMappingAmbiguous:
			ambiguous++
		default:
			unmatched++
		}
	}
	switch {
	case matched == len(app.Pools):
		return "matched"
	case matched > 0:
		return "partial"
	case ambiguous > 0:
		return "ambiguous"
	case unmatched > 0:
		return "unmatched"
	default:
		return "unavailable"
	}
}

func appEvidenceID(instanceID string, sample appSample) string {
	return stableIdentifier(
		"app",
		instanceID,
		strconv.FormatInt(sample.at.UTC().UnixNano(), 10),
		strconv.FormatInt(sample.monotonicNS, 10),
	)
}

func appendAppEpisodeTimeline(
	episode *appEpisode,
	at time.Time,
	kind string,
	branchID string,
	state string,
) {
	episode.Timeline = append(episode.Timeline, model.BaselineTimelineEntry{
		Sequence:      uint64(len(episode.Timeline) + 1),
		At:            at.UTC(),
		Kind:          kind,
		ObservationID: episode.ObservationID,
		BranchID:      branchID,
		SceneID:       episode.SceneID,
		State:         state,
		Source:        "application",
	})
}

func floatPointer(value float64) *float64 {
	return &value
}

func integrateApplication(
	result *Result,
	analysis applicationAnalysis,
	input Input,
	batches []Batch,
	latestTime time.Time,
	baseline *model.BaselineReplayReport,
) {
	if analysis.Current != nil {
		result.Current.Application = analysis.Current
	}
	if len(analysis.Episodes) == 0 {
		return
	}
	frames := appBaselineEvidenceFrames(baseline)
	observationIndex := make(map[string]int)
	for _, episode := range analysis.Episodes {
		record := buildApplicationObservation(
			episode,
			analysis,
			input.InstanceID,
			frames,
		)
		result.Observations = append(result.Observations, record)
		observationIndex[episode.ID] = len(result.Observations) - 1
	}
	confirmed := make([]*appEpisode, 0)
	for _, episode := range analysis.Episodes {
		if episode.ConfirmedAt != nil &&
			(episode.State == model.BaselineEventActive ||
				episode.State == model.BaselineEventRecovered) {
			confirmed = append(confirmed, episode)
		}
	}
	if len(confirmed) == 0 {
		return
	}

	groups := make([]*eventGroup, 0, len(result.Events)+len(confirmed))
	for index := range result.Events {
		event := &result.Events[index]
		groups = append(groups, &eventGroup{
			baselineIndices: []int{index},
			start:           event.StartedAt.UTC(),
			end:             cloneTimePointer(event.RecoveredAt),
		})
	}
	for _, episode := range confirmed {
		groups = append(groups, &eventGroup{
			episodes: []*appEpisode{episode},
			start:    episode.StartedAt.UTC(),
			end:      cloneTimePointer(episode.RecoveredAt),
		})
	}
	changed := true
	for changed {
		changed = false
		for i := 0; i < len(groups) && !changed; i++ {
			for j := i + 1; j < len(groups); j++ {
				if !appEventGroupsOverlap(groups[i], groups[j]) {
					continue
				}
				groups[i] = mergeAppEventGroups(groups[i], groups[j])
				groups = append(groups[:j], groups[j+1:]...)
				changed = true
				break
			}
		}
	}

	usedIDs := make(map[string]struct{})
	newEvents := make([]Event, 0, len(groups))
	var appOnlyGroups []*eventGroup
	for _, group := range groups {
		if len(group.episodes) == 0 {
			event := result.Events[group.baselineIndices[0]]
			usedIDs[event.ID] = struct{}{}
			newEvents = append(newEvents, event)
			continue
		}
		if len(group.baselineIndices) > 0 {
			event := &result.Events[group.baselineIndices[0]]
			for _, index := range group.baselineIndices[1:] {
				mergeBaselineEventInto(event, &result.Events[index], result)
			}
			mergeBaselineWithApp(
				event,
				group.episodes,
				analysis,
				batches,
				latestTime,
			)
			usedIDs[event.ID] = struct{}{}
			newEvents = append(newEvents, *event)
			continue
		}
		appOnlyGroups = append(appOnlyGroups, group)
	}
	previous := make([]PreviousEvent, 0, len(input.PreviousEvents))
	for _, prior := range input.PreviousEvents {
		if _, used := usedIDs[prior.ID]; used {
			continue
		}
		previous = append(previous, prior)
	}
	candidates := make([]eventIdentityCandidate, 0, len(appOnlyGroups))
	for _, group := range appOnlyGroups {
		episode := group.episodes[0]
		startedAt := group.start
		if startedAt.IsZero() {
			startedAt = episode.StartedAt
		}
		recovered := group.end
		if len(group.episodes) == 1 {
			recovered = episode.RecoveredAt
		}
		confirmed := startedAt
		hasConfirmed := false
		for _, candidateEpisode := range group.episodes {
			if candidateEpisode.ConfirmedAt == nil {
				continue
			}
			if !hasConfirmed ||
				candidateEpisode.ConfirmedAt.Before(confirmed) {
				confirmed = *candidateEpisode.ConfirmedAt
				hasConfirmed = true
			}
		}
		state := model.BaselineEventActive
		if recovered != nil {
			state = model.BaselineEventRecovered
		}
		support := eventSupportKeysForRange(
			batches,
			startedAt,
			recovered,
			latestTime,
		)
		candidates = append(candidates, eventIdentityCandidate{
			baselineID: episode.ID,
			state:      state,
			symptom:    appEpisodeSymptom(episode),
			startedAt:  startedAt,
			confirmed:  confirmed,
			recovered:  recovered,
			support:    support,
		})
	}
	assignedIDs, _ := assignEventIDs(
		input.InstanceID,
		previous,
		candidates,
		latestTime,
	)
	for _, group := range appOnlyGroups {
		episodes := append([]*appEpisode{}, group.episodes...)
		sort.SliceStable(episodes, func(i, j int) bool {
			if !episodes[i].StartedAt.Equal(episodes[j].StartedAt) {
				return episodes[i].StartedAt.Before(episodes[j].StartedAt)
			}
			return episodes[i].ID < episodes[j].ID
		})
		event := buildAppOnlyGroupEvent(
			episodes,
			assignedIDs[episodes[0].ID],
			analysis,
			input,
			batches,
			latestTime,
		)
		newEvents = append(newEvents, event)
	}
	sort.SliceStable(newEvents, func(i, j int) bool {
		if !newEvents[i].StartedAt.Equal(newEvents[j].StartedAt) {
			return newEvents[i].StartedAt.Before(newEvents[j].StartedAt)
		}
		return newEvents[i].ID < newEvents[j].ID
	})
	result.Events = newEvents
	linkApplicationObservations(result, observationIndex, confirmed)
	mergeApplicationEvidenceIntoEventObservations(result, analysis)
	appendApplicationTimeline(result, analysis)
}

func buildAppOnlyGroupEvent(
	episodes []*appEpisode,
	eventID string,
	analysis applicationAnalysis,
	input Input,
	batches []Batch,
	latestTime time.Time,
) Event {
	if len(episodes) == 0 {
		return Event{}
	}
	primary := episodes[0]
	event := buildAppOnlyEvent(
		primary,
		eventID,
		analysis,
		input,
		batches,
		latestTime,
	)
	for _, episode := range episodes[1:] {
		for _, branch := range appEventBranches(episode) {
			if !eventHasBranch(&event, branch.ID) {
				event.Branches = append(event.Branches, branch)
			}
		}
		for _, entry := range episode.Timeline {
			entry.EventID = eventID
			event.Timeline = append(event.Timeline, entry)
		}
	}
	event.BranchIDs = event.BranchIDs[:0]
	for _, branch := range event.Branches {
		event.BranchIDs = append(event.BranchIDs, branch.ID)
	}
	if len(event.Branches) > 0 {
		sort.SliceStable(event.Branches, func(i, j int) bool {
			if !event.Branches[i].StartedAt.Equal(event.Branches[j].StartedAt) {
				return event.Branches[i].StartedAt.Before(event.Branches[j].StartedAt)
			}
			return event.Branches[i].ID < event.Branches[j].ID
		})
		event.Symptom = appBranchesSymptom(event.Branches)
	}
	recomputeEventInterval(&event)
	event.SupportKeys = eventSupportKeysForRange(
		batches,
		event.StartedAt,
		event.RecoveredAt,
		latestTime,
	)
	event.History.Application = appEventHistory(analysis, event)
	appendApplicationHistoryEvidence(&event.History, event.Branches)
	sort.SliceStable(event.Timeline, func(i, j int) bool {
		if !event.Timeline[i].At.Equal(event.Timeline[j].At) {
			return event.Timeline[i].At.Before(event.Timeline[j].At)
		}
		return event.Timeline[i].Kind < event.Timeline[j].Kind
	})
	for index := range event.Timeline {
		event.Timeline[index].Sequence = uint64(index + 1)
	}
	return event
}

func appBranchesSymptom(branches []Branch) string {
	if len(branches) == 0 {
		return model.BaselineBranchAppPool
	}
	selected := branches[0]
	for _, branch := range branches[1:] {
		if branch.StartedAt.Before(selected.StartedAt) ||
			(branch.StartedAt.Equal(selected.StartedAt) &&
				branch.Kind < selected.Kind) {
			selected = branch
		}
	}
	return selected.Kind
}

func appEventGroupsOverlap(left, right *eventGroup) bool {
	if left.end == nil || right.end == nil {
		if left.end != nil && !left.end.After(right.start) {
			return false
		}
		if right.end != nil && !right.end.After(left.start) {
			return false
		}
		return true
	}
	return left.start.Before(*right.end) && right.start.Before(*left.end)
}

func mergeAppEventGroups(left, right *eventGroup) *eventGroup {
	merged := *left
	merged.episodes = append(
		append([]*appEpisode{}, left.episodes...),
		right.episodes...,
	)
	if right.start.Before(merged.start) {
		merged.start = right.start
	}
	if merged.end == nil || right.end == nil {
		merged.end = nil
	} else if right.end.After(*merged.end) {
		merged.end = cloneTimePointer(right.end)
	}
	for _, index := range right.baselineIndices {
		if !containsInt(merged.baselineIndices, index) {
			merged.baselineIndices = append(merged.baselineIndices, index)
		}
	}
	return &merged
}

func containsInt(values []int, wanted int) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func mergeBaselineEventInto(
	primary *Event,
	other *Event,
	result *Result,
) {
	if primary == nil || other == nil {
		return
	}
	if other.StartedAt.Before(primary.StartedAt) {
		primary.StartedAt = other.StartedAt.UTC()
		primary.ObservationID = other.ObservationID
		primary.SceneID = other.SceneID
		primary.CaptureGeneration = other.CaptureGeneration
	}
	if other.ConfirmedAt.Before(primary.ConfirmedAt) {
		primary.ConfirmedAt = other.ConfirmedAt.UTC()
	}
	for _, branch := range other.Branches {
		if !eventHasBranch(primary, branch.ID) {
			primary.Branches = append(primary.Branches, branch)
			primary.BranchIDs = appendUniqueString(primary.BranchIDs, branch.ID)
		}
	}
	for _, entry := range other.Timeline {
		entry.EventID = primary.ID
		primary.Timeline = append(primary.Timeline, entry)
	}
	primary.History.Evidence.Facts = append(
		primary.History.Evidence.Facts,
		other.History.Evidence.Facts...,
	)
	primary.History.Evidence.Inferences = append(
		primary.History.Evidence.Inferences,
		other.History.Evidence.Inferences...,
	)
	primary.History.Evidence.Counterevidence = append(
		primary.History.Evidence.Counterevidence,
		other.History.Evidence.Counterevidence...,
	)
	for _, missing := range other.History.Evidence.Missing {
		primary.History.Evidence.Missing = appendUniqueString(
			primary.History.Evidence.Missing,
			missing,
		)
	}
	if primary.History.CPU.Confirmation == nil {
		primary.History.CPU.Confirmation = other.History.CPU.Confirmation
	}
	if primary.History.CPU.Trigger == nil {
		primary.History.CPU.Trigger = other.History.CPU.Trigger
	}
	primary.History.Lock = mergeLockHistories(
		primary.History.Lock,
		other.History.Lock,
	)
	primary.History.Connection = mergeConnectionHistories(
		primary.History.Connection,
		other.History.Connection,
	)
	primary.History.IO = mergeIOHistories(
		primary.History.IO,
		other.History.IO,
	)
	for index := range result.Observations {
		if result.Observations[index].EventID != nil &&
			*result.Observations[index].EventID == other.ID {
			copyID := primary.ID
			result.Observations[index].EventID = &copyID
		}
	}
	for index := range result.Timeline {
		if result.Timeline[index].EventID == other.ID {
			result.Timeline[index].EventID = primary.ID
		}
	}
}

func mergeBaselineWithApp(
	event *Event,
	episodes []*appEpisode,
	analysis applicationAnalysis,
	batches []Batch,
	latestTime time.Time,
) {
	for _, episode := range episodes {
		for _, branch := range appEventBranches(episode) {
			if !eventHasBranch(event, branch.ID) {
				event.Branches = append(event.Branches, branch)
				event.BranchIDs = appendUniqueString(event.BranchIDs, branch.ID)
			}
		}
		if episode.StartedAt.Before(event.StartedAt) {
			event.StartedAt = episode.StartedAt.UTC()
			event.ObservationID = episode.ObservationID
			event.SceneID = episode.SceneID
		}
		if episode.ConfirmedAt != nil &&
			episode.ConfirmedAt.Before(event.ConfirmedAt) {
			event.ConfirmedAt = episode.ConfirmedAt.UTC()
		}
		for _, entry := range episode.Timeline {
			entry.EventID = event.ID
			event.Timeline = append(event.Timeline, entry)
		}
	}
	recomputeEventInterval(event)
	event.SupportKeys = eventSupportKeysForRange(
		batches,
		event.StartedAt,
		event.RecoveredAt,
		latestTime,
	)
	event.CaptureGeneration = eventGeneration(batches, event.StartedAt)
	if event.History.Application == nil {
		event.History.Application = appEventHistory(analysis, *event)
	} else if reading := latestAppReadingForRange(analysis, event.StartedAt, event.RecoveredAt); reading != nil {
		event.History.Application.Reading = reading
	}
	appendApplicationHistoryEvidence(&event.History, event.Branches)
	sort.SliceStable(event.Timeline, func(i, j int) bool {
		if !event.Timeline[i].At.Equal(event.Timeline[j].At) {
			return event.Timeline[i].At.Before(event.Timeline[j].At)
		}
		return event.Timeline[i].Kind < event.Timeline[j].Kind
	})
	for index := range event.Timeline {
		event.Timeline[index].Sequence = uint64(index + 1)
	}
}

func buildAppOnlyEvent(
	episode *appEpisode,
	eventID string,
	analysis applicationAnalysis,
	input Input,
	batches []Batch,
	latestTime time.Time,
) Event {
	event := Event{
		ID:                eventID,
		InstanceID:        input.InstanceID,
		State:             eventStateForAppEpisode(episode),
		Confirmed:         true,
		Symptom:           appEpisodeSymptom(episode),
		StartedAt:         episode.StartedAt.UTC(),
		ConfirmedAt:       episode.StartedAt.UTC(),
		RecoveredAt:       cloneTimePointer(episode.RecoveredAt),
		CaptureGeneration: eventGeneration(batches, episode.StartedAt),
		ObservationID:     episode.ObservationID,
		SceneID:           episode.SceneID,
		BranchIDs:         []string{},
		Branches:          appEventBranches(episode),
		History: EventHistory{
			CPU: CPUHistory{},
			Roles: model.ReportRoles{
				PressureSources: []model.DiagnosisAssessment{},
				AffectedParties: []model.DiagnosisAssessment{},
				Amplifiers:      []model.DiagnosisAssessment{},
				Unknown:         []model.DiagnosisAssessment{},
			},
			Evidence: emptyEvidence(),
			Unknowns: emptyUnknowns(),
			Quality: model.ReportQuality{
				Status:  model.QualityOK,
				Flags:   []string{},
				Missing: []string{},
				Streams: []model.ReportStreamQuality{},
			},
		},
		Timeline:    append([]model.BaselineTimelineEntry{}, episode.Timeline...),
		SupportKeys: eventSupportKeysForRange(batches, episode.StartedAt, episode.RecoveredAt, latestTime),
	}
	if episode.ConfirmedAt != nil {
		event.ConfirmedAt = episode.ConfirmedAt.UTC()
	}
	for _, branch := range event.Branches {
		event.BranchIDs = append(event.BranchIDs, branch.ID)
	}
	event.History.Application = appEventHistory(analysis, event)
	appendApplicationHistoryEvidence(&event.History, event.Branches)
	return event
}

func appEventBranches(episode *appEpisode) []Branch {
	result := make([]Branch, 0)
	for _, branch := range episode.Branches {
		if branch.Status != model.BaselineBranchConfirmed &&
			branch.Status != model.BaselineBranchRecovered {
			continue
		}
		result = append(result, Branch{
			ID:            branch.ID,
			Kind:          appBranchKind(branch),
			Key:           appBranchKey(branch),
			Status:        branch.Status,
			ObservationID: episode.ObservationID,
			StartedAt:     branch.StartedAt.UTC(),
			ConfirmedAt:   cloneTimePointer(branch.ConfirmedAt),
			EndedAt:       cloneTimePointer(branch.EndedAt),
			RecoveredAt:   cloneTimePointer(branch.RecoveredAt),
			Evidence:      append([]model.BaselineEvidenceItem{}, branch.Evidence...),
			Missing:       append([]string{}, branch.Missing...),
			Recovery:      branch.Recovery,
		})
	}
	return result
}

func recomputeEventInterval(event *Event) {
	if len(event.Branches) == 0 {
		return
	}
	started := event.Branches[0].StartedAt
	confirmed := time.Time{}
	allRecovered := true
	var latestRecovered *time.Time
	for _, branch := range event.Branches {
		if branch.StartedAt.Before(started) {
			started = branch.StartedAt
		}
		if branch.ConfirmedAt != nil &&
			(confirmed.IsZero() || branch.ConfirmedAt.Before(confirmed)) {
			confirmed = *branch.ConfirmedAt
		}
		if branch.Status != model.BaselineBranchRecovered ||
			branch.RecoveredAt == nil {
			allRecovered = false
			continue
		}
		if latestRecovered == nil ||
			branch.RecoveredAt.After(*latestRecovered) {
			latestRecovered = cloneTimePointer(branch.RecoveredAt)
		}
	}
	event.StartedAt = started.UTC()
	if !confirmed.IsZero() {
		event.ConfirmedAt = confirmed.UTC()
	}
	if allRecovered && latestRecovered != nil {
		event.State = model.BaselineEventRecovered
		event.RecoveredAt = latestRecovered
	} else {
		event.State = model.BaselineEventActive
		event.RecoveredAt = nil
	}
}

func eventHasBranch(event *Event, branchID string) bool {
	for _, branch := range event.Branches {
		if branch.ID == branchID {
			return true
		}
	}
	return false
}

func eventStateForAppEpisode(episode *appEpisode) string {
	if episode.State == model.BaselineEventRecovered {
		return model.BaselineEventRecovered
	}
	return model.BaselineEventActive
}

func appEventHistory(
	analysis applicationAnalysis,
	event Event,
) *AppEventHistory {
	return &AppEventHistory{
		Reading:     latestAppReadingForRange(analysis, event.StartedAt, event.RecoveredAt),
		Cause:       "unknown",
		ReasonCodes: appCauseReasonCodes(event.Branches),
	}
}

func latestAppReadingForRange(
	analysis applicationAnalysis,
	startedAt time.Time,
	recoveredAt *time.Time,
) *AppReading {
	var latest *AppReading
	end := startedAt.Add(24 * time.Hour)
	if recoveredAt != nil {
		end = recoveredAt.UTC()
	}
	for _, point := range analysis.Samples {
		if point.At.Before(startedAt) || point.At.After(end) {
			continue
		}
		latest = point.Reading
	}
	if latest != nil {
		return cloneAppReading(latest)
	}
	latest = analysis.Current
	if latest == nil {
		return nil
	}
	return cloneAppReading(latest)
}

func appendApplicationHistoryEvidence(
	history *EventHistory,
	branches []Branch,
) {
	for _, branch := range branches {
		if !isApplicationBranchKind(branch.Kind) {
			continue
		}
		for _, item := range branch.Evidence {
			diagnosis := model.DiagnosisEvidenceItem{
				Code:     item.Code,
				Metric:   item.Metric,
				Value:    cloneFloat(item.Observed),
				BranchID: branch.ID,
			}
			switch item.Role {
			case "fact":
				history.Evidence.Facts = append(history.Evidence.Facts, diagnosis)
			case "inference":
				history.Evidence.Inferences = append(history.Evidence.Inferences, diagnosis)
			case "counterevidence":
				history.Evidence.Counterevidence = append(
					history.Evidence.Counterevidence,
					diagnosis,
				)
			}
			for _, missing := range item.Missing {
				history.Evidence.Missing = appendUniqueString(
					history.Evidence.Missing,
					missing,
				)
			}
		}
		for _, missing := range branch.Missing {
			history.Evidence.Missing = appendUniqueString(
				history.Evidence.Missing,
				missing,
			)
		}
	}
	for _, code := range appCauseReasonCodes(branches) {
		history.Evidence.Missing = appendUniqueString(
			history.Evidence.Missing,
			code,
		)
	}
}

func buildApplicationObservation(
	episode *appEpisode,
	analysis applicationAnalysis,
	instanceID string,
	baselineFrames []appEvidenceFrame,
) ObservationRecord {
	state := episode.State
	switch state {
	case model.BaselineEventActive:
		state = model.BaselineObservationConfirmed
	case model.BaselineEventRecovered:
		state = model.BaselineObservationRecovered
	}
	preStart := episode.StartedAt.Add(-5 * time.Minute)
	postStart := episode.PostWindowStart
	postEnd := episode.PostWindowEnd
	if episode.State == model.BaselineObservationPending ||
		episode.State == model.BaselineObservationShortPeak {
		state = episode.State
	}
	frozen, retained, availableStart, availableEnd, gaps := appSceneEvidence(
		episode,
		analysis,
		baselineFrames,
		preStart,
		postEnd,
	)
	triggeredMono := episode.TriggeredMonotonicNS
	return ObservationRecord{
		ID:                     episode.ObservationID,
		SceneID:                episode.SceneID,
		InstanceID:             instanceID,
		State:                  state,
		StartedAt:              episode.StartedAt.UTC(),
		ConfirmedAt:            cloneTimePointer(episode.ConfirmedAt),
		EndedAt:                cloneTimePointer(episode.EndedAt),
		TriggeredAt:            episode.StartedAt.UTC(),
		TriggeredMonotonicNS:   &triggeredMono,
		PreWindowStart:         preStart.UTC(),
		PreWindowEnd:           episode.StartedAt.UTC(),
		PostWindowStart:        postStart.UTC(),
		PostWindowEnd:          postEnd.UTC(),
		FrozenEvidenceIDs:      frozen,
		RetainedEvidenceIDs:    retained,
		AvailableEvidenceStart: availableStart,
		AvailableEvidenceEnd:   availableEnd,
		Gaps:                   gaps,
		Timeline:               append([]model.BaselineTimelineEntry{}, episode.Timeline...),
	}
}

func appSceneEvidence(
	episode *appEpisode,
	analysis applicationAnalysis,
	baselineFrames []appEvidenceFrame,
	preStart time.Time,
	postEnd time.Time,
) (
	[]string,
	[]string,
	*time.Time,
	*time.Time,
	[]model.BaselineSceneGap,
) {
	frozen := []string{}
	retained := []string{}
	gaps := []model.BaselineSceneGap{}
	var availableStart, availableEnd *time.Time
	for _, frame := range baselineFrames {
		if frame.End.Before(preStart) || frame.Start.After(postEnd) {
			continue
		}
		if !frame.Start.Before(preStart) && !frame.End.After(episode.StartedAt) {
			frozen = appendUniqueID(frozen, frame.ID)
		}
		if !frame.Start.Before(preStart) && !frame.End.After(postEnd) {
			retained = appendUniqueID(retained, frame.ID)
		}
		start := frame.Start.UTC()
		end := frame.End.UTC()
		if availableStart == nil || start.Before(*availableStart) {
			availableStart = &start
		}
		if availableEnd == nil || end.After(*availableEnd) {
			availableEnd = &end
		}
	}
	for _, point := range analysis.Samples {
		if point.At.Before(preStart) || point.At.After(postEnd) {
			continue
		}
		retained = appendUniqueID(retained, point.EvidenceID)
		if !point.At.After(episode.StartedAt) {
			frozen = appendUniqueID(frozen, point.EvidenceID)
		}
		at := point.At.UTC()
		if availableStart == nil || at.Before(*availableStart) {
			availableStart = &at
		}
		if availableEnd == nil || at.After(*availableEnd) {
			availableEnd = &at
		}
		if !point.Valid {
			reason := point.Reason
			if reason == "" {
				reason = "application_unavailable"
			}
			gaps = append(gaps, model.BaselineSceneGap{
				Source:  "application",
				StartAt: at,
				EndAt:   at,
				Reason:  reason,
			})
		}
	}
	if len(retained) == 0 {
		gaps = append(gaps, model.BaselineSceneGap{
			Source:  "application",
			StartAt: preStart.UTC(),
			EndAt:   postEnd.UTC(),
			Reason:  "application_evidence_unavailable",
		})
	}
	return frozen, retained, availableStart, availableEnd, gaps
}

type appEvidenceFrame struct {
	ID    string
	Start time.Time
	End   time.Time
}

func appBaselineEvidenceFrames(
	baseline *model.BaselineReplayReport,
) []appEvidenceFrame {
	if baseline == nil {
		return nil
	}
	frames := make(
		[]appEvidenceFrame,
		0,
		len(baseline.CPUIntervals)+len(baseline.SignalSnapshots)+len(baseline.TemplateWindows),
	)
	for _, item := range baseline.CPUIntervals {
		frames = append(frames, appEvidenceFrame{
			ID:    item.ID,
			Start: item.CPU.StartAt.UTC(),
			End:   item.CPU.EndAt.UTC(),
		})
	}
	for _, item := range baseline.SignalSnapshots {
		at := item.Signal.CapturedAt.UTC()
		frames = append(frames, appEvidenceFrame{
			ID:    item.ID,
			Start: at,
			End:   at,
		})
	}
	for _, item := range baseline.TemplateWindows {
		frames = append(frames, appEvidenceFrame{
			ID:    item.ID,
			Start: item.StartAt.UTC(),
			End:   item.EndAt.UTC(),
		})
	}
	return frames
}

func mergeApplicationEvidenceIntoEventObservations(
	result *Result,
	analysis applicationAnalysis,
) {
	eventHasApp := make(map[string]bool)
	for _, event := range result.Events {
		for _, branch := range event.Branches {
			if isApplicationBranchKind(branch.Kind) {
				eventHasApp[event.ID] = true
				break
			}
		}
	}
	if len(eventHasApp) == 0 {
		return
	}
	for index := range result.Observations {
		observation := &result.Observations[index]
		if observation.EventID == nil || !eventHasApp[*observation.EventID] {
			continue
		}
		for _, point := range analysis.Samples {
			if point.At.Before(observation.PreWindowStart) ||
				point.At.After(observation.PostWindowEnd) {
				continue
			}
			observation.RetainedEvidenceIDs = appendUniqueID(
				observation.RetainedEvidenceIDs,
				point.EvidenceID,
			)
			if !point.At.After(observation.TriggeredAt) {
				observation.FrozenEvidenceIDs = appendUniqueID(
					observation.FrozenEvidenceIDs,
					point.EvidenceID,
				)
			}
			at := point.At.UTC()
			if observation.AvailableEvidenceStart == nil ||
				at.Before(*observation.AvailableEvidenceStart) {
				observation.AvailableEvidenceStart = &at
			}
			if observation.AvailableEvidenceEnd == nil ||
				at.After(*observation.AvailableEvidenceEnd) {
				observation.AvailableEvidenceEnd = &at
			}
			if !point.Valid {
				reason := point.Reason
				if reason == "" {
					reason = "application_unavailable"
				}
				appendObservationGap(observation, model.BaselineSceneGap{
					Source:  "application",
					StartAt: at,
					EndAt:   at,
					Reason:  reason,
				})
			}
		}
	}
}

func appendUniqueID(values []string, wanted string) []string {
	for _, value := range values {
		if value == wanted {
			return values
		}
	}
	return append(values, wanted)
}

func appendObservationGap(
	observation *ObservationRecord,
	gap model.BaselineSceneGap,
) {
	for _, existing := range observation.Gaps {
		if existing.Source == gap.Source &&
			existing.StartAt.Equal(gap.StartAt) &&
			existing.EndAt.Equal(gap.EndAt) &&
			existing.Reason == gap.Reason {
			return
		}
	}
	observation.Gaps = append(observation.Gaps, gap)
}

func linkApplicationObservations(
	result *Result,
	observationIndex map[string]int,
	episodes []*appEpisode,
) {
	eventByObservation := make(map[string]string)
	for _, event := range result.Events {
		for _, branch := range event.Branches {
			if isApplicationBranchKind(branch.Kind) {
				eventByObservation[branch.ObservationID] = event.ID
			}
		}
		if event.ObservationID != "" {
			eventByObservation[event.ObservationID] = event.ID
		}
	}
	for _, episode := range episodes {
		index, ok := observationIndex[episode.ID]
		if !ok {
			continue
		}
		eventID, ok := eventByObservation[episode.ObservationID]
		if !ok {
			continue
		}
		copyID := eventID
		result.Observations[index].EventID = &copyID
		event := findResultEvent(result.Events, eventID)
		if event == nil {
			continue
		}
		if event.State == model.BaselineEventRecovered {
			result.Observations[index].State = model.BaselineObservationRecovered
			result.Observations[index].EndedAt = cloneTimePointer(event.RecoveredAt)
		} else {
			result.Observations[index].State = model.BaselineObservationConfirmed
			result.Observations[index].EndedAt = nil
		}
	}
}

func findResultEvent(events []Event, id string) *Event {
	for index := range events {
		if events[index].ID == id {
			return &events[index]
		}
	}
	return nil
}

func appendApplicationTimeline(
	result *Result,
	analysis applicationAnalysis,
) {
	if len(analysis.Episodes) == 0 {
		return
	}
	next := uint64(len(result.Timeline) + 1)
	for _, episode := range analysis.Episodes {
		eventID := ""
		for _, event := range result.Events {
			if event.ObservationID == episode.ObservationID {
				eventID = event.ID
				break
			}
			for _, branch := range event.Branches {
				if branch.ObservationID == episode.ObservationID {
					eventID = event.ID
					break
				}
			}
			if eventID != "" {
				break
			}
		}
		for _, entry := range episode.Timeline {
			entry.Sequence = next
			next++
			if eventID != "" {
				entry.EventID = eventID
			}
			result.Timeline = append(result.Timeline, entry)
		}
	}
}

func refreshNotificationIntents(
	result *Result,
	previous []PreviousEvent,
	receivedAt time.Time,
) {
	result.NotificationIntents = []NotificationIntent{}
	seen := map[string]bool{}
	appendIntent := func(intent NotificationIntent) {
		key := intent.EventID + "\x00" + intent.Kind
		if seen[key] {
			return
		}
		seen[key] = true
		result.NotificationIntents = append(result.NotificationIntents, intent)
	}
	for _, event := range result.Events {
		prior := findPreviousEvent(previous, event.ID)
		if event.State == model.BaselineEventActive &&
			(prior == nil || prior.State != model.BaselineEventActive) &&
			notificationPhaseIsLive(receivedAt, event.ConfirmedAt) {
			appendIntent(NotificationIntent{
				EventID:    event.ID,
				InstanceID: event.InstanceID,
				Kind:       NotificationIntentStarted,
				ObservedAt: event.ConfirmedAt,
			})
			continue
		}
		if event.State == model.BaselineEventRecovered &&
			prior != nil &&
			prior.State != model.BaselineEventRecovered &&
			prior.HasStartedIntent &&
			event.RecoveredAt != nil &&
			notificationPhaseIsLive(receivedAt, *event.RecoveredAt) {
			appendIntent(NotificationIntent{
				EventID:    event.ID,
				InstanceID: event.InstanceID,
				Kind:       NotificationIntentRecovered,
				ObservedAt: event.RecoveredAt.UTC(),
			})
		}
	}
}

func notificationPhaseIsLive(receivedAt, observedAt time.Time) bool {
	if receivedAt.IsZero() {
		return true
	}
	if observedAt.IsZero() {
		return false
	}
	return receivedAt.UTC().Sub(observedAt.UTC()) <= DefaultNotificationMaxDelay
}

func refreshCurrentSummary(result *Result) {
	result.Current.ActiveEventID = activeEventID(result.Events)
	result.Current.LatestEventID = latestEventID(result.Events)
	result.Current.UnconfirmedObservationID =
		unconfirmedObservationID(result.Observations)
	if result.Current.ActiveEventID != nil {
		result.Current.State = "active"
	} else if result.Current.UnconfirmedObservationID != nil {
		result.Current.State = "unconfirmed"
	} else {
		result.Current.State = "normal"
	}
}

func eventSupportKeysForRange(
	batches []Batch,
	start time.Time,
	recovered *time.Time,
	latestTime time.Time,
) []string {
	end := latestTime.UTC()
	if recovered != nil {
		end = recovered.UTC()
	}
	keys := make([]string, 0)
	for _, batch := range batches {
		collectedAt := batch.CollectedAt.UTC()
		if collectedAt.Before(start.UTC()) || collectedAt.After(end) {
			continue
		}
		keys = append(
			keys,
			fmt.Sprintf("%s:%d", batch.CaptureGeneration, batch.Sequence),
		)
	}
	return uniqueStrings(keys)
}

func cloneAppReading(value *AppReading) *AppReading {
	if value == nil {
		return nil
	}
	copyValue := *value
	copyValue.AttemptedAt = cloneTimePointer(value.AttemptedAt)
	copyValue.LastSuccessAt = cloneTimePointer(value.LastSuccessAt)
	if value.Groups != nil {
		groups := *value.Groups
		groups.HikariCP.LastSuccessAt =
			cloneTimePointer(value.Groups.HikariCP.LastSuccessAt)
		groups.Tomcat.LastSuccessAt =
			cloneTimePointer(value.Groups.Tomcat.LastSuccessAt)
		groups.JVM.LastSuccessAt =
			cloneTimePointer(value.Groups.JVM.LastSuccessAt)
		groups.HTTP.LastSuccessAt =
			cloneTimePointer(value.Groups.HTTP.LastSuccessAt)
		copyValue.Groups = &groups
	}
	copyValue.Pools = make([]AppPoolReading, len(value.Pools))
	for index, pool := range value.Pools {
		copyValue.Pools[index] = pool
		copyValue.Pools[index].Active = cloneFloat(pool.Active)
		copyValue.Pools[index].Idle = cloneFloat(pool.Idle)
		copyValue.Pools[index].Max = cloneFloat(pool.Max)
		copyValue.Pools[index].Pending = cloneFloat(pool.Pending)
		copyValue.Pools[index].TimeoutTotal = cloneFloat(pool.TimeoutTotal)
		copyValue.Pools[index].AcquireCount = cloneFloat(pool.AcquireCount)
		copyValue.Pools[index].AcquireSeconds = cloneFloat(pool.AcquireSeconds)
		copyValue.Pools[index].UsageCount = cloneFloat(pool.UsageCount)
		copyValue.Pools[index].UsageSeconds = cloneFloat(pool.UsageSeconds)
		copyValue.Pools[index].AcquireAverageSeconds =
			cloneFloat(pool.AcquireAverageSeconds)
		copyValue.Pools[index].UsageAverageSeconds =
			cloneFloat(pool.UsageAverageSeconds)
	}
	copyValue.Missing = append([]string{}, value.Missing...)
	if value.Tomcat != nil {
		tomcat := *value.Tomcat
		tomcat.BusyThreads = cloneFloat(value.Tomcat.BusyThreads)
		tomcat.MaxThreads = cloneFloat(value.Tomcat.MaxThreads)
		tomcat.Utilization = cloneFloat(value.Tomcat.Utilization)
		copyValue.Tomcat = &tomcat
	}
	if value.JVM != nil {
		jvm := *value.JVM
		jvm.StartTimeSeconds = cloneFloat(value.JVM.StartTimeSeconds)
		jvm.CPUUsage = cloneFloat(value.JVM.CPUUsage)
		jvm.HeapUsedBytes = cloneFloat(value.JVM.HeapUsedBytes)
		jvm.GCPauseCount = cloneFloat(value.JVM.GCPauseCount)
		jvm.GCPauseSeconds = cloneFloat(value.JVM.GCPauseSeconds)
		copyValue.JVM = &jvm
	}
	if value.HTTP != nil {
		httpMetrics := *value.HTTP
		httpMetrics.CompletedCount = cloneFloat(value.HTTP.CompletedCount)
		httpMetrics.DurationSeconds = cloneFloat(value.HTTP.DurationSeconds)
		httpMetrics.Error5xxCount = cloneFloat(value.HTTP.Error5xxCount)
		httpMetrics.WindowCompleted = cloneFloat(value.HTTP.WindowCompleted)
		httpMetrics.WindowDurationSeconds = cloneFloat(value.HTTP.WindowDurationSeconds)
		httpMetrics.WindowError5xx = cloneFloat(value.HTTP.WindowError5xx)
		httpMetrics.AverageLatencySeconds = cloneFloat(value.HTTP.AverageLatencySeconds)
		httpMetrics.Error5xxRate = cloneFloat(value.HTTP.Error5xxRate)
		httpMetrics.Missing = append([]string{}, value.HTTP.Missing...)
		copyValue.HTTP = &httpMetrics
	}
	return &copyValue
}
