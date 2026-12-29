package lifecycle

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

const (
	appThreadBusyRatioThreshold  = 0.90
	appThreadMinimumCompletions  = 20.0
	appThreadLatencyFloorSeconds = 0.100
	appThreadErrorRateFloor      = 0.05
	appThreadBaselineMinWindows  = 12
	appThreadBaselineHorizonNS   = int64(15 * time.Minute)
	appThreadBaselineExcludeNS   = int64(30 * time.Second)
	appThreadBranchKey           = "request_threads"
	appThreadActiveMapKey        = "\x00app_threads"
)

type appThreadTracker struct {
	previousSample *appSample
	previousHTTP   *appHTTPPrevious
	healthyWindows []appHTTPBaselineWindow
}

type appHTTPPrevious struct {
	monotonicNS int64
	observation protocol.AppHTTPObservation
}

type appHTTPBaselineWindow struct {
	endMonotonicNS int64
	latencySeconds *float64
	error5xxRate   *float64
}

type appThreadBaselineSnapshot struct {
	latencies []float64
	errorRate []float64
}

type appHTTPWindow struct {
	startMonotonicNS int64
	endMonotonicNS   int64
	completed        *float64
	duration         *float64
	error5xx         *float64
	latency          *float64
	errorRate        *float64
	scope            string
}

type appThreadEvaluation struct {
	busyRatio          *float64
	tomcatReady        bool
	busyHigh           bool
	latencySignificant bool
	errorSignificant   bool
	httpSignificant    bool
	latencyEvaluated   bool
	errorEvaluated     bool
	latencyDelta       *float64
	latencyBaseline    *float64
	latencyMAD         *float64
	latencyThreshold   *float64
	errorDelta         *float64
	errorBaseline      *float64
	errorMAD           *float64
	errorThreshold     *float64
	baselineReady      bool
	baselineWindows    int
	decisionReady      bool
	candidate          bool
	baselineWindow     bool
	healthyRecovery    bool
	missing            []string
}

type appThreadReadingState struct {
	valid                 bool
	baselineReady         bool
	baselineWindows       int
	decisionReady         bool
	significant           bool
	windowCompleted       *float64
	windowDurationSeconds *float64
	windowError5xx        *float64
	averageLatencySeconds *float64
	error5xxRate          *float64
	missing               []string
}

func (tracker *appThreadTracker) process(
	active map[string]*appBranch,
	currentEpisode *appEpisode,
	episodes *[]*appEpisode,
	instanceID string,
	sample appSample,
	targetValid bool,
	tomcatGroupValid bool,
	httpGroupValid bool,
) (*appEpisode, appThreadReadingState) {
	state := appThreadReadingState{}
	if !targetValid || !tomcatGroupValid || !httpGroupValid {
		reasons := appThreadInvalidReasons(
			sample.app,
			instanceID,
			targetValid,
			tomcatGroupValid,
			httpGroupValid,
		)
		state.missing = reasons
		if activeBranch := active[appThreadActiveMapKey]; activeBranch != nil {
			breakAppThreadBranch(
				active,
				currentEpisode,
				activeBranch,
				sample.at,
				firstAppMissingReason(reasons, "application_thread_metrics_unavailable"),
			)
		}
		tracker.previousSample = nil
		tracker.previousHTTP = nil
		tracker.healthyWindows = nil
		state.valid = targetValid && (tomcatGroupValid || httpGroupValid)
		return currentEpisode, state
	}

	state.valid = true
	if tracker.previousSample != nil {
		if reason := appThreadContinuityBreak(tracker.previousSample, &sample); reason != "" {
			if activeBranch := active[appThreadActiveMapKey]; activeBranch != nil {
				breakAppThreadBranch(
					active,
					currentEpisode,
					activeBranch,
					sample.at,
					reason,
				)
			}
			tracker.previousHTTP = nil
			tracker.healthyWindows = nil
			state.missing = appendUniqueString(state.missing, reason)
		}
	}

	var window *appHTTPWindow
	if tracker.previousHTTP != nil {
		if appHTTPCountersRegressed(
			tracker.previousHTTP.observation,
			*sample.app.HTTP,
		) {
			if activeBranch := active[appThreadActiveMapKey]; activeBranch != nil {
				breakAppThreadBranch(
					active,
					currentEpisode,
					activeBranch,
					sample.at,
					"application_counter_regressed",
				)
			}
			tracker.previousHTTP = nil
			tracker.healthyWindows = nil
			state.missing = appendUniqueString(
				state.missing,
				"application_counter_regressed",
			)
		} else {
			window = buildAppHTTPWindow(tracker.previousHTTP, sample)
		}
	}
	tracker.previousHTTP = &appHTTPPrevious{
		monotonicNS: sample.monotonicNS,
		observation: cloneAppHTTPObservation(*sample.app.HTTP),
	}
	sampleCopy := sample
	tracker.previousSample = &sampleCopy

	activeBranch := active[appThreadActiveMapKey]
	if window == nil {
		state.missing = appendUniqueString(
			state.missing,
			"application_http_window_unavailable",
		)
		if activeBranch != nil {
			if activeBranch.Status == model.BaselineBranchPending {
				closeAppPendingBranch(
					active,
					currentEpisode,
					appThreadActiveMapKey,
					activeBranch,
					sample.at,
				)
			} else {
				appendAppBranchMissing(
					activeBranch,
					"application_http_window_unavailable",
				)
				interruptAppRecovery(
					currentEpisode,
					activeBranch,
					sample.at,
					"application_http_window_unavailable",
				)
			}
		}
		applyThreadWindowToState(&state, window)
		return currentEpisode, state
	}

	baseline := tracker.baselineFor(window)
	if activeBranch != nil && activeBranch.frozenThreadBaseline != nil {
		baseline = activeBranch.frozenThreadBaseline
	}
	evaluation := evaluateAppRequestThreads(sample, *window, baseline)
	applyThreadEvaluationToState(&state, *window, evaluation)

	if activeBranch != nil {
		switch activeBranch.Status {
		case model.BaselineBranchPending:
			if evaluation.candidate {
				appendAppThreadCandidateEvidence(
					activeBranch,
					sample.at,
					evaluation,
				)
				activeBranch.threadLatencyTriggered =
					activeBranch.threadLatencyTriggered ||
						evaluation.latencySignificant
				activeBranch.threadErrorTriggered =
					activeBranch.threadErrorTriggered ||
						evaluation.errorSignificant
				activeBranch.lastAbnormalAt = sample.at.UTC()
				activeBranch.consecutiveWindows++
				if activeBranch.consecutiveWindows >= 2 {
					appendAppEvidence(activeBranch, model.BaselineEvidenceItem{
						At:       sample.at.UTC(),
						Role:     "fact",
						Code:     "app_threads_pressure_confirmed",
						Metric:   "consecutive_valid_windows",
						Observed: floatPointer(2),
						Direct:   true,
					})
					confirmAppBranch(currentEpisode, activeBranch, sample.at)
				}
			} else {
				for _, missing := range evaluation.missing {
					appendAppBranchMissing(activeBranch, missing)
				}
				closeAppPendingBranch(
					active,
					currentEpisode,
					appThreadActiveMapKey,
					activeBranch,
					sample.at,
				)
				activeBranch = nil
			}
		case model.BaselineBranchConfirmed:
			if evaluation.candidate {
				interruptAppRecovery(
					currentEpisode,
					activeBranch,
					sample.at,
					"anomaly_recurred",
				)
				appendAppThreadCandidateEvidence(
					activeBranch,
					sample.at,
					evaluation,
				)
				activeBranch.threadLatencyTriggered =
					activeBranch.threadLatencyTriggered ||
						evaluation.latencySignificant
				activeBranch.threadErrorTriggered =
					activeBranch.threadErrorTriggered ||
						evaluation.errorSignificant
				activeBranch.lastAbnormalAt = sample.at.UTC()
			} else if threadRecoveryHealthy(activeBranch, evaluation) {
				if recoverAppBranch(
					active,
					currentEpisode,
					appThreadActiveMapKey,
					activeBranch,
					sample.at,
					sample.monotonicNS,
				) {
					activeBranch = nil
					tracker.healthyWindows = nil
				}
			} else {
				reason := "health_unknown"
				for _, missing := range evaluation.missing {
					appendAppBranchMissing(activeBranch, missing)
					if reason == "health_unknown" && missing != "" {
						reason = missing
					}
				}
				interruptAppRecovery(
					currentEpisode,
					activeBranch,
					sample.at,
					reason,
				)
			}
		}
	} else if evaluation.candidate {
		if currentEpisode == nil ||
			currentEpisode.State == model.BaselineEventRecovered {
			currentEpisode = createAppEpisode(instanceID, sample)
			*episodes = append(*episodes, currentEpisode)
		}
		branch := createAppThreadBranch(
			currentEpisode,
			instanceID,
			sample,
			evaluation,
			baseline,
		)
		active[appThreadActiveMapKey] = branch
		activeBranch = branch
		tracker.healthyWindows = nil
	}

	activeAfter := active[appThreadActiveMapKey]
	if evaluation.baselineWindow &&
		(activeAfter == nil || activeAfter.frozenThreadBaseline == nil) {
		tracker.addHealthyWindow(window)
	}
	return currentEpisode, state
}

func (tracker *appThreadTracker) baselineFor(
	window *appHTTPWindow,
) *appThreadBaselineSnapshot {
	if window == nil || len(tracker.healthyWindows) == 0 {
		return nil
	}
	snapshot := &appThreadBaselineSnapshot{
		latencies: []float64{},
		errorRate: []float64{},
	}
	for _, healthy := range tracker.healthyWindows {
		age := window.startMonotonicNS - healthy.endMonotonicNS
		if age < appThreadBaselineExcludeNS ||
			age > appThreadBaselineHorizonNS {
			continue
		}
		if healthy.latencySeconds != nil {
			snapshot.latencies = append(
				snapshot.latencies,
				*healthy.latencySeconds,
			)
		}
		if healthy.error5xxRate != nil {
			snapshot.errorRate = append(
				snapshot.errorRate,
				*healthy.error5xxRate,
			)
		}
	}
	if len(snapshot.latencies) == 0 && len(snapshot.errorRate) == 0 {
		return nil
	}
	return snapshot
}

func (tracker *appThreadTracker) addHealthyWindow(window *appHTTPWindow) {
	if window == nil || (window.latency == nil && window.errorRate == nil) {
		return
	}
	tracker.healthyWindows = append(
		tracker.healthyWindows,
		appHTTPBaselineWindow{
			endMonotonicNS: window.endMonotonicNS,
			latencySeconds: cloneFloat(window.latency),
			error5xxRate:   cloneFloat(window.errorRate),
		},
	)
	cutoff := window.endMonotonicNS - appThreadBaselineHorizonNS
	keep := 0
	for keep < len(tracker.healthyWindows) &&
		tracker.healthyWindows[keep].endMonotonicNS < cutoff {
		keep++
	}
	if keep > 0 {
		tracker.healthyWindows = append(
			[]appHTTPBaselineWindow{},
			tracker.healthyWindows[keep:]...,
		)
	}
}

func evaluateAppRequestThreads(
	sample appSample,
	window appHTTPWindow,
	baseline *appThreadBaselineSnapshot,
) appThreadEvaluation {
	evaluation := appThreadEvaluation{}
	if sample.app.Tomcat != nil {
		if sample.app.Tomcat.Scope != protocol.AppMetricScopeBusiness {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_tomcat_scope_unknown",
			)
		} else if sample.app.Tomcat.BusyThreads == nil ||
			sample.app.Tomcat.MaxThreads == nil {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_tomcat_metrics_missing",
			)
		} else if *sample.app.Tomcat.MaxThreads <= 0 {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_tomcat_invalid_limit",
			)
		} else {
			ratio := *sample.app.Tomcat.BusyThreads /
				*sample.app.Tomcat.MaxThreads
			evaluation.busyRatio = &ratio
			evaluation.tomcatReady = true
			evaluation.busyHigh = ratio+1e-12 >= appThreadBusyRatioThreshold
		}
	} else {
		evaluation.missing = appendUniqueString(
			evaluation.missing,
			"application_tomcat_missing",
		)
	}

	if window.scope != protocol.AppMetricScopeBusiness {
		evaluation.missing = appendUniqueString(
			evaluation.missing,
			"application_http_scope_unknown",
		)
	}
	switch {
	case window.completed == nil:
		evaluation.missing = appendUniqueString(
			evaluation.missing,
			"application_http_completed_unavailable",
		)
	case *window.completed < appThreadMinimumCompletions-1e-9:
		evaluation.missing = appendUniqueString(
			evaluation.missing,
			"application_http_insufficient_completions",
		)
	}

	latencyBaseline := baselineValues(baseline, true)
	errorBaseline := baselineValues(baseline, false)
	evaluation.baselineWindows = max(
		len(latencyBaseline),
		len(errorBaseline),
	)
	latencyReady := len(latencyBaseline) >= appThreadBaselineMinWindows
	errorReady := len(errorBaseline) >= appThreadBaselineMinWindows
	evaluation.baselineReady = latencyReady || errorReady

	if window.scope == protocol.AppMetricScopeBusiness &&
		window.completed != nil &&
		*window.completed >= appThreadMinimumCompletions-1e-9 {
		if window.latency == nil {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_http_latency_unavailable",
			)
		} else if !latencyReady {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_thread_latency_baseline_unavailable",
			)
		} else if significant, delta, median, mad, threshold :=
			appSignificantGrowth(
				*window.latency,
				latencyBaseline,
				appThreadLatencyFloorSeconds,
			); true {
			evaluation.latencyEvaluated = true
			evaluation.latencySignificant = significant
			evaluation.latencyDelta = floatPointer(delta)
			evaluation.latencyBaseline = floatPointer(median)
			evaluation.latencyMAD = floatPointer(mad)
			evaluation.latencyThreshold = floatPointer(threshold)
		}
		if window.errorRate == nil {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_http_error_rate_unavailable",
			)
		} else if !errorReady {
			evaluation.missing = appendUniqueString(
				evaluation.missing,
				"application_thread_error_baseline_unavailable",
			)
		} else if significant, delta, median, mad, threshold :=
			appSignificantGrowth(
				*window.errorRate,
				errorBaseline,
				appThreadErrorRateFloor,
			); true {
			evaluation.errorEvaluated = true
			evaluation.errorSignificant = significant
			evaluation.errorDelta = floatPointer(delta)
			evaluation.errorBaseline = floatPointer(median)
			evaluation.errorMAD = floatPointer(mad)
			evaluation.errorThreshold = floatPointer(threshold)
		}
	}

	evaluation.httpSignificant = evaluation.latencySignificant ||
		evaluation.errorSignificant
	evaluation.decisionReady = evaluation.tomcatReady &&
		window.scope == protocol.AppMetricScopeBusiness &&
		window.completed != nil &&
		*window.completed >= appThreadMinimumCompletions-1e-9 &&
		(evaluation.latencyEvaluated || evaluation.errorEvaluated)
	evaluation.candidate = evaluation.tomcatReady &&
		evaluation.busyHigh &&
		window.scope == protocol.AppMetricScopeBusiness &&
		window.completed != nil &&
		*window.completed >= appThreadMinimumCompletions-1e-9 &&
		evaluation.httpSignificant
	evaluation.baselineWindow = evaluation.tomcatReady &&
		!evaluation.busyHigh &&
		window.scope == protocol.AppMetricScopeBusiness &&
		window.completed != nil &&
		*window.completed >= appThreadMinimumCompletions-1e-9 &&
		(window.latency != nil || window.errorRate != nil) &&
		!evaluation.httpSignificant
	evaluation.healthyRecovery = evaluation.tomcatReady &&
		!evaluation.busyHigh &&
		window.scope == protocol.AppMetricScopeBusiness &&
		window.completed != nil &&
		*window.completed >= appThreadMinimumCompletions-1e-9 &&
		!evaluation.httpSignificant &&
		(evaluation.latencyEvaluated || evaluation.errorEvaluated)
	return evaluation
}

func threadRecoveryHealthy(
	branch *appBranch,
	evaluation appThreadEvaluation,
) bool {
	if branch == nil || !evaluation.healthyRecovery {
		return false
	}
	if branch.threadLatencyTriggered &&
		(!evaluation.latencyEvaluated || evaluation.latencySignificant) {
		return false
	}
	if branch.threadErrorTriggered &&
		(!evaluation.errorEvaluated || evaluation.errorSignificant) {
		return false
	}
	return branch.threadLatencyTriggered ||
		branch.threadErrorTriggered ||
		evaluation.latencyEvaluated ||
		evaluation.errorEvaluated
}

func baselineValues(
	baseline *appThreadBaselineSnapshot,
	latency bool,
) []float64 {
	if baseline == nil {
		return nil
	}
	if latency {
		return baseline.latencies
	}
	return baseline.errorRate
}

func appSignificantGrowth(
	current float64,
	baseline []float64,
	absoluteFloor float64,
) (bool, float64, float64, float64, float64) {
	median := appMedian(baseline)
	deviations := make([]float64, len(baseline))
	for index, value := range baseline {
		deviations[index] = math.Abs(value - median)
	}
	mad := 1.4826 * appMedian(deviations)
	statisticalThreshold := math.Max(4*mad, 0.5*math.Abs(median))
	threshold := math.Max(statisticalThreshold, absoluteFloor)
	delta := current - median
	if statisticalThreshold > absoluteFloor+1e-12 {
		return delta > statisticalThreshold+1e-9,
			delta,
			median,
			mad,
			threshold
	}
	return delta+1e-9 >= absoluteFloor, delta, median, mad, threshold
}

func appMedian(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64{}, values...)
	sort.Float64s(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 0 {
		return (sorted[middle-1] + sorted[middle]) / 2
	}
	return sorted[middle]
}

func buildAppHTTPWindow(
	previous *appHTTPPrevious,
	sample appSample,
) *appHTTPWindow {
	if previous == nil || sample.app.HTTP == nil {
		return nil
	}
	current := sample.app.HTTP
	window := &appHTTPWindow{
		startMonotonicNS: previous.monotonicNS,
		endMonotonicNS:   sample.monotonicNS,
		scope:            protocol.AppMetricScopeUnknown,
	}
	if previous.observation.Scope == protocol.AppMetricScopeBusiness &&
		current.Scope == protocol.AppMetricScopeBusiness {
		window.scope = protocol.AppMetricScopeBusiness
	}
	if previous.observation.CompletedCount != nil &&
		current.CompletedCount != nil {
		delta := *current.CompletedCount -
			*previous.observation.CompletedCount
		window.completed = &delta
	}
	if previous.observation.DurationSeconds != nil &&
		current.DurationSeconds != nil {
		delta := *current.DurationSeconds -
			*previous.observation.DurationSeconds
		window.duration = &delta
	}
	if previous.observation.Error5xxCount != nil &&
		current.Error5xxCount != nil {
		delta := *current.Error5xxCount -
			*previous.observation.Error5xxCount
		window.error5xx = &delta
	}
	if window.completed != nil && *window.completed > 0 {
		if window.duration != nil {
			value := *window.duration / *window.completed
			if !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 {
				window.latency = &value
			}
		}
		if window.error5xx != nil &&
			*window.error5xx <= *window.completed+1e-9 {
			value := *window.error5xx / *window.completed
			if !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 {
				window.errorRate = &value
			}
		}
	}
	return window
}

func appHTTPCountersRegressed(
	previous protocol.AppHTTPObservation,
	current protocol.AppHTTPObservation,
) bool {
	for _, pair := range [][2]*float64{
		{current.CompletedCount, previous.CompletedCount},
		{current.DurationSeconds, previous.DurationSeconds},
		{current.Error5xxCount, previous.Error5xxCount},
	} {
		if pair[0] != nil && pair[1] != nil &&
			*pair[0] < *pair[1]-1e-12 {
			return true
		}
	}
	return false
}

func applyThreadWindowToState(
	state *appThreadReadingState,
	window *appHTTPWindow,
) {
	if state == nil || window == nil {
		return
	}
	state.windowCompleted = cloneFloat(window.completed)
	state.windowDurationSeconds = cloneFloat(window.duration)
	state.windowError5xx = cloneFloat(window.error5xx)
	state.averageLatencySeconds = cloneFloat(window.latency)
	state.error5xxRate = cloneFloat(window.errorRate)
}

func applyThreadEvaluationToState(
	state *appThreadReadingState,
	window appHTTPWindow,
	evaluation appThreadEvaluation,
) {
	applyThreadWindowToState(state, &window)
	state.baselineReady = evaluation.baselineReady
	state.baselineWindows = evaluation.baselineWindows
	state.decisionReady = evaluation.decisionReady
	state.significant = evaluation.httpSignificant
	for _, missing := range evaluation.missing {
		state.missing = appendUniqueString(state.missing, missing)
	}
}

func applyAppThreadReading(
	reading *AppReading,
	state appThreadReadingState,
) {
	if reading == nil {
		return
	}
	missing := normalizeAppThreadMissing(state.missing)
	if len(missing) > 0 {
		for _, reason := range missing {
			reading.Missing = appendUniqueString(reading.Missing, reason)
		}
	}
	if reading.HTTP == nil {
		return
	}
	reading.HTTP.WindowCompleted = cloneFloat(state.windowCompleted)
	reading.HTTP.WindowDurationSeconds = cloneFloat(state.windowDurationSeconds)
	reading.HTTP.WindowError5xx = cloneFloat(state.windowError5xx)
	reading.HTTP.AverageLatencySeconds = cloneFloat(state.averageLatencySeconds)
	reading.HTTP.Error5xxRate = cloneFloat(state.error5xxRate)
	reading.HTTP.BaselineReady = state.baselineReady
	reading.HTTP.BaselineWindows = state.baselineWindows
	reading.HTTP.DecisionReady = state.decisionReady
	reading.HTTP.Significant = state.significant
	reading.HTTP.Missing = missing
}

func createAppThreadBranch(
	episode *appEpisode,
	instanceID string,
	sample appSample,
	evaluation appThreadEvaluation,
	baseline *appThreadBaselineSnapshot,
) *appBranch {
	at := sample.at.UTC()
	seed := fmt.Sprintf(
		"%s:%d:%s",
		appThreadBranchKey,
		at.UnixNano(),
		strconv.FormatInt(sample.monotonicNS, 10),
	)
	branch := &appBranch{
		ID:                     stableIdentifier("branch-app", instanceID, seed),
		Kind:                   model.BaselineBranchAppThreads,
		Key:                    appThreadBranchKey,
		Alias:                  appThreadBranchKey,
		TargetDatabase:         "",
		StartedAt:              at,
		Status:                 model.BaselineBranchPending,
		Evidence:               []model.BaselineEvidenceItem{},
		Missing:                []string{},
		Recovery:               model.BaselineRecoveryProgress{State: "not_started", RequiredNS: appRecoveryDurationNS},
		lastAbnormalAt:         at,
		consecutiveWindows:     1,
		frozenThreadBaseline:   cloneThreadBaseline(baseline),
		threadLatencyTriggered: evaluation.latencySignificant,
		threadErrorTriggered:   evaluation.errorSignificant,
	}
	appendAppThreadCandidateEvidence(branch, at, evaluation)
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

func appendAppThreadCandidateEvidence(
	branch *appBranch,
	at time.Time,
	evaluation appThreadEvaluation,
) {
	if evaluation.busyRatio != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:       at.UTC(),
			Role:     "fact",
			Code:     "app_threads_busy_observed",
			Metric:   "tomcat_busy_ratio",
			Observed: cloneFloat(evaluation.busyRatio),
			Direct:   true,
		})
	}
	if evaluation.latencySignificant && evaluation.latencyDelta != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:              at.UTC(),
			Role:            "fact",
			Code:            "app_http_latency_increased",
			Metric:          "http_latency_delta_seconds",
			Observed:        cloneFloat(evaluation.latencyDelta),
			AbsoluteMinimum: floatPointer(appThreadLatencyFloorSeconds),
			Threshold:       cloneFloat(evaluation.latencyThreshold),
			Baseline:        cloneFloat(evaluation.latencyBaseline),
			MAD:             cloneFloat(evaluation.latencyMAD),
			Direct:          false,
		})
	}
	if evaluation.errorSignificant && evaluation.errorDelta != nil {
		appendAppEvidence(branch, model.BaselineEvidenceItem{
			At:              at.UTC(),
			Role:            "fact",
			Code:            "app_http_error_5xx_increased",
			Metric:          "http_error_5xx_rate_delta",
			Observed:        cloneFloat(evaluation.errorDelta),
			AbsoluteMinimum: floatPointer(appThreadErrorRateFloor),
			Threshold:       cloneFloat(evaluation.errorThreshold),
			Baseline:        cloneFloat(evaluation.errorBaseline),
			MAD:             cloneFloat(evaluation.errorMAD),
			Direct:          false,
		})
	}
}

func cloneThreadBaseline(
	value *appThreadBaselineSnapshot,
) *appThreadBaselineSnapshot {
	if value == nil {
		return nil
	}
	return &appThreadBaselineSnapshot{
		latencies: append([]float64{}, value.latencies...),
		errorRate: append([]float64{}, value.errorRate...),
	}
}

func cloneAppHTTPObservation(
	value protocol.AppHTTPObservation,
) protocol.AppHTTPObservation {
	return protocol.AppHTTPObservation{
		CompletedCount:  cloneFloat(value.CompletedCount),
		DurationSeconds: cloneFloat(value.DurationSeconds),
		Error5xxCount:   cloneFloat(value.Error5xxCount),
		Scope:           value.Scope,
	}
}

func appThreadContinuityBreak(
	previous *appSample,
	current *appSample,
) string {
	if reason := appContinuityBreak(previous, current); reason != "" {
		return reason
	}
	if previous.app.Tomcat == nil ||
		current.app.Tomcat == nil ||
		previous.app.Tomcat.Scope != current.app.Tomcat.Scope {
		return "application_binding_changed"
	}
	if previous.app.HTTP == nil ||
		current.app.HTTP == nil ||
		previous.app.HTTP.Scope != current.app.HTTP.Scope {
		return "application_http_scope_changed"
	}
	return ""
}

func appThreadInvalidReasons(
	app protocol.AppObservation,
	targetDatabase string,
	targetValid bool,
	tomcatGroupValid bool,
	httpGroupValid bool,
) []string {
	if !targetValid {
		return []string{appInvalidReason(app, targetDatabase)}
	}
	reasons := []string{}
	if !tomcatGroupValid {
		reasons = appendUniqueString(
			reasons,
			appThreadGroupReason(app.Groups.Tomcat, "tomcat"),
		)
	}
	if !httpGroupValid {
		reasons = appendUniqueString(
			reasons,
			appThreadGroupReason(app.Groups.HTTP, "http"),
		)
	}
	return reasons
}

func appThreadGroupReason(
	group protocol.AppGroupSummary,
	name string,
) string {
	if group.Freshness != protocol.AppFreshnessCurrent {
		return "application_" + name + "_freshness_" + group.Freshness
	}
	switch group.Status {
	case protocol.AppGroupMissing:
		return "application_" + name + "_missing"
	case protocol.AppGroupUnavailable:
		return "application_" + name + "_unavailable"
	case protocol.AppGroupDisabled:
		return "application_disabled"
	default:
		return "application_" + name + "_unavailable"
	}
}

func firstAppMissingReason(values []string, fallback string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return fallback
}

func isApplicationBranchKind(kind string) bool {
	return kind == model.BaselineBranchAppPool ||
		kind == model.BaselineBranchAppThreads
}

func appBranchKind(branch *appBranch) string {
	if branch == nil || branch.Kind == "" {
		return model.BaselineBranchAppPool
	}
	return branch.Kind
}

func appBranchKey(branch *appBranch) string {
	if branch == nil {
		return ""
	}
	if branch.Key != "" {
		return branch.Key
	}
	return branch.Alias
}

func appEventKinds(branches []Branch) map[string]bool {
	result := make(map[string]bool)
	for _, branch := range branches {
		if isApplicationBranchKind(branch.Kind) {
			result[branch.Kind] = true
		}
	}
	return result
}

func appCauseReasonCodes(branches []Branch) []string {
	kinds := appEventKinds(branches)
	codes := []string{}
	if kinds[model.BaselineBranchAppPool] {
		codes = append(codes, "application_pool_cause_unknown")
	}
	if kinds[model.BaselineBranchAppThreads] {
		codes = append(codes, "application_thread_cause_unknown")
	}
	if len(codes) == 0 {
		codes = append(codes, "application_pool_cause_unknown")
	}
	return codes
}

func appEpisodeSymptom(episode *appEpisode) string {
	if episode == nil {
		return model.BaselineBranchAppPool
	}
	var selected *appBranch
	for _, branch := range episode.Branches {
		if branch.Status != model.BaselineBranchConfirmed &&
			branch.Status != model.BaselineBranchRecovered {
			continue
		}
		if selected == nil ||
			branch.StartedAt.Before(selected.StartedAt) ||
			(branch.StartedAt.Equal(selected.StartedAt) &&
				appBranchKind(branch) < appBranchKind(selected)) {
			selected = branch
		}
	}
	if selected == nil {
		for _, branch := range episode.Branches {
			if selected == nil ||
				branch.StartedAt.Before(selected.StartedAt) {
				selected = branch
			}
		}
	}
	if selected == nil {
		return model.BaselineBranchAppPool
	}
	return appBranchKind(selected)
}

func normalizeAppThreadMissing(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	output := make([]string, 0, len(values))
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			continue
		}
		output = appendUniqueString(output, value)
	}
	return output
}
