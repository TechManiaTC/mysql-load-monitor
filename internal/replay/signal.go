package replay

import (
	"slices"
	"sort"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

func ReplaySignal(value model.SignalReplayRecord) (model.SignalReplayReport, error) {
	if err := recordpkg.ValidateSignal(value); err != nil {
		return model.SignalReplayReport{}, err
	}
	report := model.SignalReplayReport{
		SchemaVersion:       value.SchemaVersion,
		RuleVersion:         value.RuleVersion,
		InstanceID:          value.InstanceID,
		CaptureGeneration:   value.CaptureGeneration,
		RequestedIntervalNS: value.RequestedIntervalNS,
		Snapshots:           make([]model.SignalSnapshotReport, 0, len(value.Samples)),
	}
	var previous *model.SignalSample
	for index := range value.Samples {
		sample := value.Samples[index]
		continuity := analyzeSignalContinuity(previous, sample, value.RequestedIntervalNS)
		quality := cloneSignalQuality(sample.Quality)
		quality.Flags = []string{}
		quality.GapNS = cloneInt64(continuity.gapNS)
		snapshot := model.SignalSnapshotReport{
			Sequence:         sample.Sequence,
			CapturedAt:       sample.CapturedAt.UTC(),
			MonotonicNS:      sample.MonotonicNS,
			ServerGeneration: sample.ServerGeneration,
			Quality:          quality,
			Sources:          sample.Sources,
			Global:           cloneSignalGlobal(sample.Global),
			RowLocks:         replayRowLocks(sample),
			Metadata:         replayMetadata(sample),
		}
		connection, connectionFlags, connectionMissing := replayConnection(
			previous,
			sample,
			continuity,
		)
		snapshot.Connection = connection
		ioReport, ioFlags := replayIO(previous, sample, continuity)
		snapshot.IO = ioReport
		applySignalQuality(
			&snapshot.Quality,
			append(append(continuity.flags, connectionFlags...), ioFlags...),
			append(continuity.missing, connectionMissing...),
			continuity.monotonicInvalid,
		)
		snapshot.Evidence = buildSignalEvidence(sample, snapshot)
		report.Snapshots = append(report.Snapshots, snapshot)
		previous = &value.Samples[index]
	}
	return report, nil
}

type signalContinuity struct {
	monotonicInvalid bool
	gap              bool
	restart          bool
	generationKnown  bool
	gapNS            *int64
	flags            []string
	missing          []string
}

func analyzeSignalContinuity(
	previous *model.SignalSample,
	current model.SignalSample,
	requestedIntervalNS int64,
) signalContinuity {
	result := signalContinuity{
		flags:   []string{},
		missing: []string{},
	}
	if previous == nil {
		return result
	}
	if current.MonotonicNS <= previous.MonotonicNS || current.MonotonicNS < 0 {
		result.monotonicInvalid = true
		result.gap = true
		result.flags = append(result.flags, model.FlagMonotonicRegression)
	} else {
		intervalNS := current.MonotonicNS - previous.MonotonicNS
		if requestedIntervalNS > 0 &&
			intervalNS > requestedIntervalNS &&
			intervalNS-requestedIntervalNS > requestedIntervalNS {
			result.gap = true
			gapNS := intervalNS - requestedIntervalNS
			result.gapNS = &gapNS
			result.flags = append(result.flags, model.FlagSamplingGap)
		}
	}
	if current.Sequence != previous.Sequence+1 {
		result.gap = true
		result.flags = append(result.flags, model.FlagSamplingGap)
	}

	sameGeneration, known := sameServerGeneration(*previous, current)
	result.generationKnown = known
	if known && !sameGeneration {
		result.restart = true
		result.flags = append(result.flags, model.FlagServerGenerationChanged)
	}
	return result
}

func sameServerGeneration(
	previous model.SignalSample,
	current model.SignalSample,
) (bool, bool) {
	if previous.ServerGeneration == "" || current.ServerGeneration == "" {
		return false, false
	}
	if previous.Global.UptimeSeconds != nil &&
		current.Global.UptimeSeconds != nil &&
		*current.Global.UptimeSeconds < *previous.Global.UptimeSeconds {
		return false, true
	}
	if previous.ServerGeneration == current.ServerGeneration {
		return true, true
	}
	previousIdentity, previousStart, previousOK := splitServerGeneration(
		previous.ServerGeneration,
	)
	currentIdentity, currentStart, currentOK := splitServerGeneration(
		current.ServerGeneration,
	)
	if previousOK && currentOK && previousIdentity == currentIdentity {
		difference := currentStart - previousStart
		if difference < 0 {
			difference = -difference
		}
		if difference <= 1 {
			return true, true
		}
	}
	return false, true
}

func splitServerGeneration(value string) (string, int64, bool) {
	index := strings.LastIndexByte(value, ':')
	if index <= 0 || index == len(value)-1 {
		return "", 0, false
	}
	started, err := strconv.ParseInt(value[index+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return value[:index], started, true
}

func replayConnection(
	previous *model.SignalSample,
	current model.SignalSample,
	continuity signalContinuity,
) (model.SignalConnectionReport, []string, []string) {
	report := model.SignalConnectionReport{
		ThreadsConnected:       cloneUint64(current.Global.ThreadsConnected),
		ThreadsRunning:         cloneUint64(current.Global.ThreadsRunning),
		MaxConnections:         cloneUint64(current.Global.MaxConnections),
		ConnectionRefusalTotal: cloneUint64(current.Global.ConnectionRefusalTotal),
		ConnectionRefusalState: model.RefusalStateUnavailable,
	}
	if current.Global.ThreadsConnected != nil &&
		current.Global.MaxConnections != nil &&
		*current.Global.MaxConnections > 0 {
		utilization := float64(*current.Global.ThreadsConnected) /
			float64(*current.Global.MaxConnections)
		report.ConnectionUtilization = &utilization
	}
	flags := []string{}
	missing := []string{}
	if current.Global.ConnectionRefusalTotal == nil {
		missing = append(missing, model.ReasonConnectionRefusalCounterUnavailable)
		return report, flags, missing
	}
	if previous == nil {
		report.ConnectionRefusalState = model.RefusalStateBaseline
		return report, flags, missing
	}
	if previous.Global.ConnectionRefusalTotal == nil {
		missing = append(missing, model.ReasonConnectionRefusalCounterUnavailable)
		return report, flags, missing
	}
	if !continuity.generationKnown {
		missing = append(missing, model.ReasonServerGenerationUnavailable)
		return report, flags, missing
	}
	if continuity.restart {
		report.ConnectionRefusalState = model.RefusalStateServerRestarted
		flags = append(flags, model.FlagServerGenerationChanged)
		return report, flags, missing
	}
	if continuity.gap || continuity.monotonicInvalid {
		report.ConnectionRefusalState = model.RefusalStateSamplingGap
		return report, flags, missing
	}
	before := *previous.Global.ConnectionRefusalTotal
	after := *current.Global.ConnectionRefusalTotal
	if after < before {
		report.ConnectionRefusalState = model.RefusalStateCounterRegression
		flags = append(flags, model.FlagConnectionRefusalRegression)
		return report, flags, missing
	}
	delta := after - before
	report.ConnectionRefusalDelta = &delta
	if delta == 0 {
		report.ConnectionRefusalState = model.RefusalStateNone
	} else {
		report.ConnectionRefusalState = model.RefusalStateIncreased
	}
	return report, flags, missing
}

func replayIO(
	previous *model.SignalSample,
	current model.SignalSample,
	continuity signalContinuity,
) (model.SignalIOReport, []string) {
	report := model.SignalIOReport{
		Source: inferSignalIOSource(current),
		Quality: model.SignalQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
	}
	metrics := ioReplayMetrics(previous, current, &report)
	sourceUnavailable := report.Source == model.SignalSourcePermissionDenied ||
		report.Source == model.SignalSourceTimeout ||
		report.Source == model.SignalSourceUnavailable ||
		report.Source == model.SignalSourceDisabled
	if sourceUnavailable {
		report.Quality.Missing = append(
			report.Quality.Missing,
			ioSourceReason(report.Source),
		)
	} else {
		for _, metric := range metrics {
			if *metric.current == nil {
				report.Quality.Missing = append(
					report.Quality.Missing,
					metric.reason,
				)
			}
		}
	}
	report.PressureObserved = ioPendingObserved(report)

	extraFlags := []string{}
	comparisonValid := previous != nil &&
		continuity.generationKnown &&
		!continuity.restart &&
		!continuity.gap &&
		!continuity.monotonicInvalid
	if previous != nil {
		if !continuity.generationKnown {
			report.Quality.Missing = append(
				report.Quality.Missing,
				model.ReasonServerGenerationUnavailable,
			)
		}
		if comparisonValid {
			regressed := false
			for _, metric := range metrics {
				if metric.cumulative &&
					*metric.current != nil && *metric.previous != nil &&
					**metric.current < **metric.previous {
					regressed = true
					break
				}
			}
			if regressed {
				extraFlags = append(extraFlags, model.FlagInnodbIOCounterRegression)
			} else {
				for _, metric := range metrics {
					if *metric.current == nil || *metric.previous == nil ||
						metric.delta == nil {
						continue
					}
					delta := **metric.current - **metric.previous
					value := delta
					*metric.delta = &value
				}
			}
		}
	}

	report.ActivityObserved = ioActivityObserved(report)
	if ioWaitObserved(report) {
		report.PressureObserved = true
	}
	report.SynchronizedEvidence = ioSynchronizedEvidence(report)
	if previous != nil && comparisonValid &&
		!healthyIOComparisonComplete(*previous, current, report) &&
		!containsSignalReason(report.Quality.Missing, model.ReasonInnodbIOComparisonUnavailable) {
		report.Quality.Missing = append(
			report.Quality.Missing,
			model.ReasonInnodbIOComparisonUnavailable,
		)
	}

	report.Quality.Flags = normalizeStrings(append(
		append([]string{}, continuity.flags...),
		extraFlags...,
	))
	switch {
	case continuity.monotonicInvalid:
		report.State = model.IOObservationSamplingGap
		report.Quality.Status = model.QualityInvalid
	case report.Source == model.SignalSourcePermissionDenied ||
		report.Source == model.SignalSourceTimeout:
		report.State = model.IOObservationUnavailable
		report.Quality.Status = model.QualityUnavailable
	case report.Source == model.SignalSourceUnavailable ||
		report.Source == model.SignalSourceDisabled:
		report.State = model.IOObservationUnavailable
		report.Quality.Status = model.QualityPartial
	case previous == nil:
		if healthyIOInputs(current) {
			report.State = model.IOObservationBaseline
		} else {
			report.State = model.IOObservationRestricted
		}
	case continuity.restart:
		report.State = model.IOObservationServerRestarted
	case continuity.gap:
		report.State = model.IOObservationSamplingGap
	case containsSignalReason(extraFlags, model.FlagInnodbIOCounterRegression):
		report.State = model.IOObservationCounterRegression
	case !comparisonValid:
		report.State = model.IOObservationRestricted
	case report.SynchronizedEvidence:
		report.State = model.IOObservationElevated
	case !healthyIOComparisonComplete(*previous, current, report):
		report.State = model.IOObservationRestricted
	default:
		report.State = model.IOObservationNormal
	}
	if report.Quality.Status != model.QualityInvalid &&
		report.Quality.Status != model.QualityUnavailable &&
		(len(report.Quality.Flags) > 0 || len(report.Quality.Missing) > 0) {
		report.Quality.Status = model.QualityPartial
	}
	report.Quality.Missing = normalizeStrings(report.Quality.Missing)
	return report, extraFlags
}

type ioReplayMetric struct {
	reason     string
	current    **uint64
	previous   **uint64
	delta      **uint64
	cumulative bool
}

func ioReplayMetrics(
	previous *model.SignalSample,
	current model.SignalSample,
	report *model.SignalIOReport,
) []ioReplayMetric {
	report.DataRead = cloneUint64(current.Global.InnodbDataRead)
	report.DataReads = cloneUint64(current.Global.InnodbDataReads)
	report.DataWritten = cloneUint64(current.Global.InnodbDataWritten)
	report.DataWrites = cloneUint64(current.Global.InnodbDataWrites)
	report.LogWaits = cloneUint64(current.Global.InnodbLogWaits)
	report.LogWriteRequests = cloneUint64(current.Global.InnodbLogWriteRequests)
	report.LogWrites = cloneUint64(current.Global.InnodbLogWrites)
	report.BufferPoolWaitFree = cloneUint64(current.Global.InnodbBufferPoolWaitFree)
	report.BufferPoolReadRequests = cloneUint64(current.Global.InnodbBufferPoolReadRequests)
	report.BufferPoolReads = cloneUint64(current.Global.InnodbBufferPoolReads)
	report.DataPendingReads = cloneUint64(current.Global.InnodbDataPendingReads)
	report.DataPendingWrites = cloneUint64(current.Global.InnodbDataPendingWrites)
	report.OSLogPendingFsyncs = cloneUint64(current.Global.InnodbOSLogPendingFsyncs)
	report.OSLogPendingWrites = cloneUint64(current.Global.InnodbOSLogPendingWrites)
	previousGlobal := model.SignalGlobalSnapshot{}
	if previous != nil {
		previousGlobal = previous.Global
	}
	return []ioReplayMetric{
		{model.ReasonInnodbDataReadUnavailable, &report.DataRead, &previousGlobal.InnodbDataRead, &report.DataReadDelta, true},
		{model.ReasonInnodbDataReadsUnavailable, &report.DataReads, &previousGlobal.InnodbDataReads, &report.DataReadsDelta, true},
		{model.ReasonInnodbDataWrittenUnavailable, &report.DataWritten, &previousGlobal.InnodbDataWritten, &report.DataWrittenDelta, true},
		{model.ReasonInnodbDataWritesUnavailable, &report.DataWrites, &previousGlobal.InnodbDataWrites, &report.DataWritesDelta, true},
		{model.ReasonInnodbLogWaitsUnavailable, &report.LogWaits, &previousGlobal.InnodbLogWaits, &report.LogWaitsDelta, true},
		{model.ReasonInnodbLogWriteRequestsUnavailable, &report.LogWriteRequests, &previousGlobal.InnodbLogWriteRequests, &report.LogWriteRequestsDelta, true},
		{model.ReasonInnodbLogWritesUnavailable, &report.LogWrites, &previousGlobal.InnodbLogWrites, &report.LogWritesDelta, true},
		{model.ReasonInnodbBufferPoolWaitFreeUnavailable, &report.BufferPoolWaitFree, &previousGlobal.InnodbBufferPoolWaitFree, &report.BufferPoolWaitFreeDelta, true},
		{model.ReasonInnodbBufferPoolReadRequestsUnavailable, &report.BufferPoolReadRequests, &previousGlobal.InnodbBufferPoolReadRequests, &report.BufferPoolReadRequestsDelta, true},
		{model.ReasonInnodbBufferPoolReadsUnavailable, &report.BufferPoolReads, &previousGlobal.InnodbBufferPoolReads, &report.BufferPoolReadsDelta, true},
		{model.ReasonInnodbDataPendingReadsUnavailable, &report.DataPendingReads, &previousGlobal.InnodbDataPendingReads, nil, false},
		{model.ReasonInnodbDataPendingWritesUnavailable, &report.DataPendingWrites, &previousGlobal.InnodbDataPendingWrites, nil, false},
		{model.ReasonInnodbOSLogPendingFsyncsUnavailable, &report.OSLogPendingFsyncs, &previousGlobal.InnodbOSLogPendingFsyncs, nil, false},
		{model.ReasonInnodbOSLogPendingWritesUnavailable, &report.OSLogPendingWrites, &previousGlobal.InnodbOSLogPendingWrites, nil, false},
	}
}

func inferSignalIOSource(sample model.SignalSample) model.SignalSourceState {
	if sample.Sources.InnodbIO != "" {
		return sample.Sources.InnodbIO
	}
	values := []*uint64{
		sample.Global.InnodbDataRead,
		sample.Global.InnodbDataReads,
		sample.Global.InnodbDataWritten,
		sample.Global.InnodbDataWrites,
		sample.Global.InnodbLogWaits,
		sample.Global.InnodbLogWriteRequests,
		sample.Global.InnodbLogWrites,
		sample.Global.InnodbBufferPoolWaitFree,
		sample.Global.InnodbBufferPoolReadRequests,
		sample.Global.InnodbBufferPoolReads,
		sample.Global.InnodbDataPendingReads,
		sample.Global.InnodbDataPendingWrites,
		sample.Global.InnodbOSLogPendingFsyncs,
		sample.Global.InnodbOSLogPendingWrites,
	}
	count := 0
	for _, value := range values {
		if value != nil {
			count++
		}
	}
	switch {
	case count == 0:
		return model.SignalSourceUnavailable
	case count == len(values):
		return model.SignalSourceAvailable
	default:
		return model.SignalSourcePartial
	}
}

func ioSourceReason(state model.SignalSourceState) string {
	switch state {
	case model.SignalSourcePermissionDenied:
		return model.ReasonInnodbIOPermissionDenied
	case model.SignalSourceTimeout:
		return model.ReasonInnodbIOTimeout
	default:
		return model.ReasonInnodbIOUnavailable
	}
}

func healthyIOInputs(sample model.SignalSample) bool {
	return sample.Global.InnodbLogWaits != nil &&
		sample.Global.InnodbBufferPoolWaitFree != nil &&
		sample.Global.InnodbDataPendingReads != nil &&
		sample.Global.InnodbDataPendingWrites != nil &&
		sample.Global.InnodbOSLogPendingFsyncs != nil &&
		sample.Global.InnodbOSLogPendingWrites != nil
}

func healthyIOComparisonComplete(
	previous model.SignalSample,
	current model.SignalSample,
	report model.SignalIOReport,
) bool {
	return healthyIOInputs(previous) &&
		healthyIOInputs(current) &&
		report.LogWaitsDelta != nil &&
		report.BufferPoolWaitFreeDelta != nil
}

func ioWaitObserved(report model.SignalIOReport) bool {
	return (report.LogWaitsDelta != nil && *report.LogWaitsDelta > 0) ||
		(report.BufferPoolWaitFreeDelta != nil &&
			*report.BufferPoolWaitFreeDelta > 0)
}

func ioPendingObserved(report model.SignalIOReport) bool {
	for _, value := range []*uint64{
		report.DataPendingReads,
		report.DataPendingWrites,
		report.OSLogPendingFsyncs,
		report.OSLogPendingWrites,
	} {
		if value != nil && *value > 0 {
			return true
		}
	}
	return false
}

func ioActivityObserved(report model.SignalIOReport) bool {
	for _, value := range []*uint64{
		report.DataReadDelta,
		report.DataReadsDelta,
		report.DataWrittenDelta,
		report.DataWritesDelta,
		report.LogWriteRequestsDelta,
		report.LogWritesDelta,
		report.BufferPoolReadRequestsDelta,
		report.BufferPoolReadsDelta,
	} {
		if value != nil && *value > 0 {
			return true
		}
	}
	return false
}

func ioSynchronizedEvidence(report model.SignalIOReport) bool {
	logActivity := (report.LogWriteRequestsDelta != nil &&
		*report.LogWriteRequestsDelta > 0) ||
		(report.LogWritesDelta != nil && *report.LogWritesDelta > 0) ||
		(report.DataWritesDelta != nil && *report.DataWritesDelta > 0)
	dataActivity := (report.DataReadDelta != nil && *report.DataReadDelta > 0) ||
		(report.DataReadsDelta != nil && *report.DataReadsDelta > 0) ||
		(report.DataWrittenDelta != nil && *report.DataWrittenDelta > 0) ||
		(report.DataWritesDelta != nil && *report.DataWritesDelta > 0) ||
		(report.BufferPoolReadRequestsDelta != nil &&
			*report.BufferPoolReadRequestsDelta > 0) ||
		(report.BufferPoolReadsDelta != nil && *report.BufferPoolReadsDelta > 0)
	logWait := report.LogWaitsDelta != nil && *report.LogWaitsDelta > 0
	poolWait := report.BufferPoolWaitFreeDelta != nil &&
		*report.BufferPoolWaitFreeDelta > 0
	pending := ioPendingObserved(report)
	return (logWait && logActivity) ||
		(poolWait && (dataActivity || logActivity)) ||
		(pending && (dataActivity || logActivity))
}

func applySignalQuality(
	quality *model.SignalQuality,
	flags []string,
	missing []string,
	monotonicInvalid bool,
) {
	quality.Flags = normalizeStrings(append(quality.Flags, flags...))
	quality.Missing = normalizeStrings(append(quality.Missing, missing...))
	if monotonicInvalid {
		quality.Status = model.QualityInvalid
		return
	}
	if (len(quality.Flags) > 0 || len(quality.Missing) > 0) &&
		quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func buildSignalEvidence(
	sample model.SignalSample,
	snapshot model.SignalSnapshotReport,
) model.SignalEvidenceSet {
	evidence := model.SignalEvidenceSet{
		Facts:           make([]string, 0),
		Inferences:      make([]string, 0),
		Counterevidence: make([]string, 0),
		Missing:         append([]string{}, snapshot.Quality.Missing...),
	}
	if sourceObserved(sample.Sources.GlobalStatus) {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactGlobalStatusObserved)
	}
	if snapshot.Global.RowLockCurrentWaits != nil {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactRowLockCurrentWaits)
	}
	if snapshot.Global.ThreadsConnected != nil {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactThreadsConnected)
	}
	if snapshot.Global.ThreadsRunning != nil {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactThreadsRunning)
	}
	if snapshot.Global.MaxConnections != nil {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactMaxConnections)
	}
	if snapshot.Global.ConnectionRefusalTotal != nil {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactConnectionRefusalCounter)
	}
	if snapshot.IO.ActivityObserved {
		evidence.Facts = append(
			evidence.Facts,
			model.EvidenceFactInnodbDataActivity,
		)
	}
	if ioWaitObserved(snapshot.IO) {
		evidence.Facts = append(
			evidence.Facts,
			model.EvidenceFactInnodbWaitPressure,
		)
	}
	if ioPendingObserved(snapshot.IO) {
		evidence.Facts = append(
			evidence.Facts,
			model.EvidenceFactInnodbPendingIO,
		)
	}
	if sourceObserved(sample.Sources.Transactions) {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactTransactionsObserved)
	}
	if sourceObserved(sample.Sources.LockWaits) && len(snapshot.RowLocks.Edges) > 0 {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactRowLockEdgesObserved)
	}
	if sourceObserved(sample.Sources.MetadataLocks) {
		evidence.Facts = append(evidence.Facts, model.EvidenceFactMetadataLocksObserved)
	}
	if len(snapshot.RowLocks.Blockers) > 0 {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceRowLockBlockersRanked,
		)
	}
	if len(snapshot.RowLocks.Cycles) > 0 {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceRowLockCycleDetected,
		)
	}
	if len(snapshot.RowLocks.Unresolved) > 0 {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceRowLockWaitUnresolved,
		)
	}
	if len(snapshot.Metadata.Objects) > 0 {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceMetadataLockCandidates,
		)
	}
	if snapshot.Connection.ConnectionRefusalState == model.RefusalStateIncreased {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceConnectionRefusalIncreased,
		)
	}
	if snapshot.IO.SynchronizedEvidence {
		evidence.Inferences = append(
			evidence.Inferences,
			model.EvidenceInferenceInnodbIOPressure,
		)
	}
	if snapshot.Connection.ConnectionRefusalState == model.RefusalStateNone {
		evidence.Counterevidence = append(
			evidence.Counterevidence,
			model.EvidenceCounterNoConnectionRefusal,
		)
	}
	if snapshot.IO.State == model.IOObservationNormal {
		evidence.Counterevidence = append(
			evidence.Counterevidence,
			model.EvidenceCounterNoInnodbIOPressure,
		)
	}
	if snapshot.Global.RowLockCurrentWaits != nil &&
		*snapshot.Global.RowLockCurrentWaits == 0 &&
		sourceObserved(sample.Sources.LockWaits) &&
		len(snapshot.RowLocks.Edges) == 0 &&
		!hasTransactionState(sample.Transactions, model.TransactionLockWait) {
		evidence.Counterevidence = append(
			evidence.Counterevidence,
			model.EvidenceCounterNoRowLockWait,
		)
	}
	if sourceObserved(sample.Sources.MetadataLocks) &&
		len(snapshot.Metadata.Objects) == 0 {
		evidence.Counterevidence = append(
			evidence.Counterevidence,
			model.EvidenceCounterNoMetadataLockPending,
		)
	}
	evidence.Facts = normalizeStrings(evidence.Facts)
	evidence.Inferences = normalizeStrings(evidence.Inferences)
	evidence.Counterevidence = normalizeStrings(evidence.Counterevidence)
	evidence.Missing = normalizeStrings(append(
		evidence.Missing,
		snapshot.IO.Quality.Missing...,
	))
	return evidence
}

func sourceObserved(state model.SignalSourceState) bool {
	return state == model.SignalSourceAvailable || state == model.SignalSourcePartial
}

func hasTransactionState(
	values []model.SignalTransaction,
	wanted model.TransactionLockState,
) bool {
	for _, value := range values {
		if value.State == wanted {
			return true
		}
	}
	return false
}

func replayRowLocks(sample model.SignalSample) model.SignalRowLockReport {
	result := model.SignalRowLockReport{
		Edges:      []model.SignalLockWait{},
		Blockers:   []model.SignalBlockerRanking{},
		Chains:     []model.SignalWaitChain{},
		Cycles:     []model.SignalLockCycle{},
		Unresolved: []model.SignalUnresolvedWait{},
	}
	if sourceObserved(sample.Sources.GlobalStatus) {
		result.CurrentWaits = cloneUint64(sample.Global.RowLockCurrentWaits)
	}
	if sourceObserved(sample.Sources.LockWaits) {
		result.Edges = normalizeSignalLockWaits(sample.RowLockWaits)
	}
	transactions := make(map[string]model.SignalTransaction, len(sample.Transactions))
	if sourceObserved(sample.Sources.Transactions) {
		for _, transaction := range sample.Transactions {
			transactions[transaction.ID] = transaction
		}
	}
	outgoing := make(map[string][]string)
	for _, edge := range result.Edges {
		outgoing[edge.WaitingTransactionID] = append(
			outgoing[edge.WaitingTransactionID],
			edge.BlockingTransactionID,
		)
	}
	for waitingID := range outgoing {
		sort.Strings(outgoing[waitingID])
	}
	type blockerAggregate struct {
		blocked map[string]struct{}
		maxWait *int64
	}
	aggregates := make(map[string]*blockerAggregate)
	transactionsComplete := sample.Sources.Transactions == model.SignalSourceAvailable &&
		!containsSignalReason(sample.Quality.Missing,
			model.ReasonTransactionsUnavailable,
			model.ReasonTransactionsPermissionDenied,
			model.ReasonTransactionsTimeout,
		)
	lockWaitsComplete := sample.Sources.LockWaits == model.SignalSourceAvailable &&
		!containsSignalReason(sample.Quality.Missing,
			model.ReasonLockWaitsUnavailable,
			model.ReasonLockWaitsPermissionDenied,
			model.ReasonLockWaitsTimeout,
		)
	completeGraph := transactionsComplete && lockWaitsComplete
	if completeGraph {
		cycles, cycleNodes := findLockCycles(outgoing, transactions)
		result.Cycles = cycles
		for waitingID := range outgoing {
			waiting, present := transactions[waitingID]
			if !present {
				continue
			}
			roots, incompletePaths := terminalRoots(
				waitingID,
				outgoing,
				transactions,
			)
			for _, path := range incompletePaths {
				result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
					WaitingTransactionID: waitingID,
					Path:                 path,
					Reason:               model.UnresolvedReasonConnectionMappingIncomplete,
				})
			}
			for terminalID, path := range roots {
				blocking := transactions[terminalID]
				result.Chains = append(result.Chains, model.SignalWaitChain{
					WaitingTransactionID:    waitingID,
					Path:                    path,
					TerminalTransactionID:   terminalID,
					TerminalConnectionState: blocking.ConnectionState,
				})
				aggregate := aggregates[terminalID]
				if aggregate == nil {
					aggregate = &blockerAggregate{blocked: make(map[string]struct{})}
					aggregates[terminalID] = aggregate
				}
				aggregate.blocked[waitingID] = struct{}{}
				if waiting.WaitDurationNS != nil &&
					(aggregate.maxWait == nil || *waiting.WaitDurationNS > *aggregate.maxWait) {
					aggregate.maxWait = cloneInt64(waiting.WaitDurationNS)
				}
			}
		}
		for waitingID := range outgoing {
			if _, present := transactions[waitingID]; !present {
				continue
			}
			if path := pathToCycle(waitingID, outgoing, transactions, cycleNodes); len(path) > 0 {
				result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
					WaitingTransactionID: waitingID,
					Path:                 path,
					Reason:               model.UnresolvedReasonCycle,
				})
			}
		}
	}
	for _, edge := range result.Edges {
		if !transactionsComplete {
			result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
				WaitingTransactionID: edge.WaitingTransactionID,
				Path: []string{
					edge.WaitingTransactionID,
					edge.BlockingTransactionID,
				},
				Reason: model.UnresolvedReasonTransactionSnapshotUnavailable,
			})
			continue
		}
		if !lockWaitsComplete {
			result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
				WaitingTransactionID: edge.WaitingTransactionID,
				Path: []string{
					edge.WaitingTransactionID,
					edge.BlockingTransactionID,
				},
				Reason: model.UnresolvedReasonLockWaitEdgesUnavailable,
			})
			continue
		}
		_, waitingPresent := transactions[edge.WaitingTransactionID]
		_, blockingPresent := transactions[edge.BlockingTransactionID]
		if waitingPresent && blockingPresent {
			continue
		}
		result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
			WaitingTransactionID: edge.WaitingTransactionID,
			Path: []string{
				edge.WaitingTransactionID,
				edge.BlockingTransactionID,
			},
			Reason: model.UnresolvedReasonMissingTransaction,
		})
	}
	for _, transaction := range sample.Transactions {
		if !sourceObserved(sample.Sources.Transactions) {
			break
		}
		if transaction.State != model.TransactionLockWait {
			continue
		}
		switch {
		case !lockWaitsComplete && len(outgoing[transaction.ID]) == 0:
			result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
				WaitingTransactionID: transaction.ID,
				Path:                 []string{transaction.ID},
				Reason:               model.UnresolvedReasonLockWaitEdgesUnavailable,
			})
		case lockWaitsComplete && len(outgoing[transaction.ID]) == 0:
			result.Unresolved = append(result.Unresolved, model.SignalUnresolvedWait{
				WaitingTransactionID: transaction.ID,
				Path:                 []string{transaction.ID},
				Reason:               model.UnresolvedReasonWaitEdgeNotVisible,
			})
		}
	}
	for terminalID, aggregate := range aggregates {
		blocked := make([]string, 0, len(aggregate.blocked))
		for waitingID := range aggregate.blocked {
			blocked = append(blocked, waitingID)
		}
		sort.Strings(blocked)
		blocking := transactions[terminalID]
		result.Blockers = append(result.Blockers, model.SignalBlockerRanking{
			TransactionID:         terminalID,
			ConnectionState:       blocking.ConnectionState,
			StillHoldsLock:        true,
			BlockedCount:          len(blocked),
			BlockedTransactionIDs: blocked,
			MaxWaitDurationNS:     aggregate.maxWait,
		})
	}
	sort.Slice(result.Blockers, func(i, j int) bool {
		if result.Blockers[i].BlockedCount != result.Blockers[j].BlockedCount {
			return result.Blockers[i].BlockedCount > result.Blockers[j].BlockedCount
		}
		leftWait := result.Blockers[i].MaxWaitDurationNS
		rightWait := result.Blockers[j].MaxWaitDurationNS
		switch {
		case leftWait != nil && rightWait != nil && *leftWait != *rightWait:
			return *leftWait > *rightWait
		case leftWait != nil && rightWait == nil:
			return true
		case leftWait == nil && rightWait != nil:
			return false
		default:
			return result.Blockers[i].TransactionID < result.Blockers[j].TransactionID
		}
	})
	sort.Slice(result.Chains, func(i, j int) bool {
		if result.Chains[i].WaitingTransactionID != result.Chains[j].WaitingTransactionID {
			return result.Chains[i].WaitingTransactionID < result.Chains[j].WaitingTransactionID
		}
		return result.Chains[i].TerminalTransactionID < result.Chains[j].TerminalTransactionID
	})
	sort.Slice(result.Cycles, func(i, j int) bool {
		return result.Cycles[i].TransactionIDs[0] < result.Cycles[j].TransactionIDs[0]
	})
	sort.Slice(result.Unresolved, func(i, j int) bool {
		if result.Unresolved[i].WaitingTransactionID != result.Unresolved[j].WaitingTransactionID {
			return result.Unresolved[i].WaitingTransactionID < result.Unresolved[j].WaitingTransactionID
		}
		if result.Unresolved[i].Reason != result.Unresolved[j].Reason {
			return result.Unresolved[i].Reason < result.Unresolved[j].Reason
		}
		return strings.Join(result.Unresolved[i].Path, "\x00") <
			strings.Join(result.Unresolved[j].Path, "\x00")
	})
	result.Unresolved = uniqueUnresolvedWaits(result.Unresolved)
	return result
}

func containsSignalReason(values []string, wanted ...string) bool {
	for _, value := range values {
		for _, candidate := range wanted {
			if value == candidate {
				return true
			}
		}
	}
	return false
}

func terminalRoots(
	waitingID string,
	outgoing map[string][]string,
	transactions map[string]model.SignalTransaction,
) (map[string][]string, map[string][]string) {
	roots := make(map[string][]string)
	incomplete := make(map[string][]string)
	type walkState struct {
		id      string
		path    []string
		unknown bool
	}
	waiting, ok := transactions[waitingID]
	if !ok {
		return roots, incomplete
	}
	queue := []walkState{{
		id:      waitingID,
		path:    []string{waitingID},
		unknown: waiting.ConnectionState == model.ConnectionUnknown,
	}}
	visited := make(map[struct {
		id      string
		unknown bool
	}]struct{})
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		key := struct {
			id      string
			unknown bool
		}{id: current.id, unknown: current.unknown}
		if _, exists := visited[key]; exists {
			continue
		}
		visited[key] = struct{}{}
		neighbors := append([]string{}, outgoing[current.id]...)
		sort.Strings(neighbors)
		if len(neighbors) == 0 {
			if current.unknown {
				if _, exists := incomplete[current.id]; !exists {
					incomplete[current.id] = current.path
				}
			} else if _, exists := roots[current.id]; !exists {
				roots[current.id] = current.path
			}
			continue
		}
		for _, nextID := range neighbors {
			nextTransaction, present := transactions[nextID]
			if !present {
				continue
			}
			nextPath := append(append([]string{}, current.path...), nextID)
			queue = append(queue, walkState{
				id:   nextID,
				path: nextPath,
				unknown: current.unknown ||
					nextTransaction.ConnectionState == model.ConnectionUnknown,
			})
		}
	}
	return roots, incomplete
}

func normalizeSignalLockWaits(values []model.SignalLockWait) []model.SignalLockWait {
	output := append([]model.SignalLockWait{}, values...)
	sort.Slice(output, func(i, j int) bool {
		if output[i].WaitingTransactionID != output[j].WaitingTransactionID {
			return output[i].WaitingTransactionID < output[j].WaitingTransactionID
		}
		return output[i].BlockingTransactionID < output[j].BlockingTransactionID
	})
	unique := make([]model.SignalLockWait, 0, len(output))
	for _, value := range output {
		if len(unique) > 0 &&
			unique[len(unique)-1].WaitingTransactionID == value.WaitingTransactionID &&
			unique[len(unique)-1].BlockingTransactionID == value.BlockingTransactionID {
			continue
		}
		unique = append(unique, value)
	}
	return unique
}

func findLockCycles(
	outgoing map[string][]string,
	transactions map[string]model.SignalTransaction,
) ([]model.SignalLockCycle, map[string]bool) {
	index := 0
	indices := make(map[string]int)
	lowLink := make(map[string]int)
	stack := make([]string, 0)
	onStack := make(map[string]bool)
	cycleNodes := make(map[string]bool)
	cycles := make([]model.SignalLockCycle, 0)
	var visit func(string)
	visit = func(node string) {
		index++
		indices[node] = index
		lowLink[node] = index
		stack = append(stack, node)
		onStack[node] = true

		neighbors := append([]string{}, outgoing[node]...)
		sort.Strings(neighbors)
		for _, next := range neighbors {
			if _, present := transactions[next]; !present {
				continue
			}
			if indices[next] == 0 {
				visit(next)
				if lowLink[next] < lowLink[node] {
					lowLink[node] = lowLink[next]
				}
			} else if onStack[next] && indices[next] < lowLink[node] {
				lowLink[node] = indices[next]
			}
		}
		if lowLink[node] != indices[node] {
			return
		}
		component := make([]string, 0)
		for {
			last := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			onStack[last] = false
			component = append(component, last)
			if last == node {
				break
			}
		}
		cyclic := len(component) > 1
		if !cyclic {
			for _, next := range outgoing[component[0]] {
				if next == component[0] {
					cyclic = true
					break
				}
			}
		}
		if !cyclic {
			return
		}
		sort.Strings(component)
		for _, member := range component {
			cycleNodes[member] = true
		}
		cycles = append(cycles, model.SignalLockCycle{TransactionIDs: component})
	}
	nodes := make([]string, 0, len(transactions))
	for id := range transactions {
		nodes = append(nodes, id)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		if indices[node] == 0 {
			visit(node)
		}
	}
	return cycles, cycleNodes
}

func pathToCycle(
	start string,
	outgoing map[string][]string,
	transactions map[string]model.SignalTransaction,
	cycleNodes map[string]bool,
) []string {
	if len(cycleNodes) == 0 {
		return nil
	}
	if cycleNodes[start] {
		return []string{start}
	}
	type queuedPath struct {
		node string
		path []string
	}
	queue := []queuedPath{{node: start, path: []string{start}}}
	seen := map[string]bool{start: true}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		neighbors := append([]string{}, outgoing[current.node]...)
		sort.Strings(neighbors)
		for _, next := range neighbors {
			if seen[next] {
				continue
			}
			if _, present := transactions[next]; !present {
				continue
			}
			nextPath := append(append([]string{}, current.path...), next)
			if cycleNodes[next] {
				return nextPath
			}
			seen[next] = true
			queue = append(queue, queuedPath{node: next, path: nextPath})
		}
	}
	return nil
}

func uniqueUnresolvedWaits(values []model.SignalUnresolvedWait) []model.SignalUnresolvedWait {
	if len(values) == 0 {
		return []model.SignalUnresolvedWait{}
	}
	output := make([]model.SignalUnresolvedWait, 0, len(values))
	for _, value := range values {
		if len(output) > 0 &&
			output[len(output)-1].WaitingTransactionID == value.WaitingTransactionID &&
			output[len(output)-1].Reason == value.Reason &&
			slices.Equal(output[len(output)-1].Path, value.Path) {
			continue
		}
		output = append(output, value)
	}
	return output
}

func replayMetadata(sample model.SignalSample) model.SignalMetadataReport {
	result := model.SignalMetadataReport{
		Objects: make([]model.SignalMetadataCandidate, 0, len(sample.MetadataLocks)),
	}
	if !sourceObserved(sample.Sources.MetadataLocks) {
		return result
	}
	for _, object := range sample.MetadataLocks {
		pending := cloneMetadataCounts(object.Pending)
		sortMetadataCounts(pending)
		granted := cloneMetadataCounts(object.Granted)
		sortMetadataCounts(granted)
		result.Objects = append(result.Objects, model.SignalMetadataCandidate{
			ObjectType:    object.ObjectType,
			Schema:        object.Schema,
			Name:          object.Name,
			OpaqueID:      object.OpaqueID,
			Pending:       pending,
			Granted:       granted,
			CandidateOnly: true,
			Limitation:    model.MetadataCandidateLimitation,
		})
	}
	sort.Slice(result.Objects, func(i, j int) bool {
		left := result.Objects[i]
		right := result.Objects[j]
		if left.ObjectType != right.ObjectType {
			return left.ObjectType < right.ObjectType
		}
		if left.Schema != right.Schema {
			return left.Schema < right.Schema
		}
		if left.Name != right.Name {
			return left.Name < right.Name
		}
		return left.OpaqueID < right.OpaqueID
	})
	return result
}

func sortMetadataCounts(values []model.SignalMetadataLockCount) {
	sort.Slice(values, func(i, j int) bool {
		if values[i].LockType != values[j].LockType {
			return values[i].LockType < values[j].LockType
		}
		return values[i].LockDuration < values[j].LockDuration
	})
}

func cloneSignalQuality(value model.SignalQuality) model.SignalQuality {
	return model.SignalQuality{
		Status:  value.Status,
		Flags:   append([]string{}, value.Flags...),
		Missing: append([]string{}, value.Missing...),
		GapNS:   cloneInt64(value.GapNS),
	}
}

func cloneSignalGlobal(value model.SignalGlobalSnapshot) model.SignalGlobalSnapshot {
	return model.SignalGlobalSnapshot{
		UptimeSeconds:                cloneUint64(value.UptimeSeconds),
		ThreadsConnected:             cloneUint64(value.ThreadsConnected),
		ThreadsRunning:               cloneUint64(value.ThreadsRunning),
		MaxConnections:               cloneUint64(value.MaxConnections),
		RowLockCurrentWaits:          cloneUint64(value.RowLockCurrentWaits),
		ConnectionRefusalTotal:       cloneUint64(value.ConnectionRefusalTotal),
		InnodbDataRead:               cloneUint64(value.InnodbDataRead),
		InnodbDataReads:              cloneUint64(value.InnodbDataReads),
		InnodbDataWritten:            cloneUint64(value.InnodbDataWritten),
		InnodbDataWrites:             cloneUint64(value.InnodbDataWrites),
		InnodbLogWaits:               cloneUint64(value.InnodbLogWaits),
		InnodbLogWriteRequests:       cloneUint64(value.InnodbLogWriteRequests),
		InnodbLogWrites:              cloneUint64(value.InnodbLogWrites),
		InnodbBufferPoolWaitFree:     cloneUint64(value.InnodbBufferPoolWaitFree),
		InnodbBufferPoolReadRequests: cloneUint64(value.InnodbBufferPoolReadRequests),
		InnodbBufferPoolReads:        cloneUint64(value.InnodbBufferPoolReads),
		InnodbDataPendingReads:       cloneUint64(value.InnodbDataPendingReads),
		InnodbDataPendingWrites:      cloneUint64(value.InnodbDataPendingWrites),
		InnodbOSLogPendingFsyncs:     cloneUint64(value.InnodbOSLogPendingFsyncs),
		InnodbOSLogPendingWrites:     cloneUint64(value.InnodbOSLogPendingWrites),
	}
}

func cloneMetadataCounts(values []model.SignalMetadataLockCount) []model.SignalMetadataLockCount {
	return append([]model.SignalMetadataLockCount{}, values...)
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}
