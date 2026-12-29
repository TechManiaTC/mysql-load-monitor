package capture

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidSignalOptions = errors.New("invalid signal capture options")

type SignalReader interface {
	ReadSignal(ctx context.Context) (model.SignalObservation, error)
}

type SignalOptions struct {
	InstanceID        string
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureSignal(
	ctx context.Context,
	reader SignalReader,
	clock Clock,
	options SignalOptions,
) (model.SignalReplayRecord, error) {
	if reader == nil || clock == nil ||
		options.Samples <= 0 ||
		options.SampleInterval <= 0 ||
		!record.ValidIdentifier(options.InstanceID) ||
		(options.CaptureGeneration != "" &&
			!record.ValidIdentifier(options.CaptureGeneration)) {
		return model.SignalReplayRecord{}, ErrInvalidSignalOptions
	}

	result := model.SignalReplayRecord{
		SchemaVersion:       model.SignalSchemaVersion,
		RuleVersion:         model.SignalRuleVersion,
		InstanceID:          options.InstanceID,
		CaptureGeneration:   options.CaptureGeneration,
		RequestedIntervalNS: int64(options.SampleInterval),
		Samples:             make([]model.SignalSample, 0, options.Samples),
	}
	var previousMonotonic int64
	for index := 0; index < options.Samples; index++ {
		if index > 0 {
			if err := clock.Wait(ctx, options.SampleInterval); err != nil {
				return model.SignalReplayRecord{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return model.SignalReplayRecord{}, err
		}
		observation, err := reader.ReadSignal(ctx)
		if err != nil {
			return model.SignalReplayRecord{}, err
		}
		capturedAt, monotonicNS := clock.Now()
		if index == 0 && result.CaptureGeneration == "" {
			result.CaptureGeneration = fmt.Sprintf(
				"capture-%d",
				capturedAt.UTC().UnixNano(),
			)
		}

		missing := mergeReasons(
			observation.Missing,
			signalSourceMissingReasons(observation.Sources),
		)
		quality := model.SignalQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: missing,
		}
		if len(missing) > 0 || signalSourcesIncomplete(observation.Sources) {
			quality.Status = model.QualityPartial
		}
		sample := model.SignalSample{
			Sequence:         uint64(index + 1),
			CapturedAt:       capturedAt.UTC(),
			MonotonicNS:      monotonicNS,
			ServerGeneration: observation.ServerGeneration,
			Quality:          quality,
			Sources:          observation.Sources,
			Global:           cloneSignalGlobalSnapshot(observation.Global),
			Transactions:     append([]model.SignalTransaction{}, observation.Transactions...),
			RowLockWaits:     append([]model.SignalLockWait{}, observation.RowLockWaits...),
			MetadataLocks:    append([]model.SignalMetadataObject{}, observation.MetadataLocks...),
		}
		if index > 0 {
			setSignalIntervalQuality(
				&sample,
				previousMonotonic,
				result.RequestedIntervalNS,
			)
		}
		previousMonotonic = monotonicNS
		result.Samples = append(result.Samples, sample)
	}
	return result, nil
}

func setSignalIntervalQuality(
	sample *model.SignalSample,
	previousMonotonic int64,
	requestedIntervalNS int64,
) {
	if sample.MonotonicNS < 0 ||
		previousMonotonic < 0 ||
		sample.MonotonicNS <= previousMonotonic {
		sample.Quality.Status = model.QualityInvalid
		sample.Quality.Flags = append(
			sample.Quality.Flags,
			model.FlagMonotonicRegression,
		)
		return
	}
	actualInterval := sample.MonotonicNS - previousMonotonic
	sample.ActualIntervalNS = &actualInterval
	if requestedIntervalNS > 0 &&
		actualInterval > requestedIntervalNS &&
		actualInterval-requestedIntervalNS > requestedIntervalNS {
		gapNS := actualInterval - requestedIntervalNS
		sample.Quality.GapNS = &gapNS
		sample.Quality.Flags = append(sample.Quality.Flags, model.FlagSamplingGap)
		sample.Quality.Status = model.QualityPartial
	}
}

func signalSourcesIncomplete(sources model.SignalSources) bool {
	return sources.GlobalStatus != model.SignalSourceAvailable ||
		sources.InnodbIO != model.SignalSourceAvailable ||
		sources.Transactions != model.SignalSourceAvailable ||
		sources.LockWaits != model.SignalSourceAvailable ||
		sources.Processlist != model.SignalSourceAvailable ||
		sources.MetadataLocks != model.SignalSourceAvailable
}

func signalSourceMissingReasons(sources model.SignalSources) []string {
	missing := make([]string, 0)
	appendSource := func(state model.SignalSourceState, kind string) {
		switch kind {
		case "global":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonGlobalStatusPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonGlobalStatusTimeout)
			case model.SignalSourceUnavailable, model.SignalSourceDisabled:
				missing = append(missing, model.ReasonGlobalStatusUnavailable)
			}
		case "innodb_io":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonInnodbIOPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonInnodbIOTimeout)
			case model.SignalSourceUnavailable,
				model.SignalSourceDisabled,
				model.SignalSourceState(""):
				missing = append(missing, model.ReasonInnodbIOUnavailable)
			}
		case "transactions":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonTransactionsPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonTransactionsTimeout)
			case model.SignalSourceUnavailable, model.SignalSourceDisabled:
				missing = append(missing, model.ReasonTransactionsUnavailable)
			}
		case "lock_waits":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonLockWaitsPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonLockWaitsTimeout)
			case model.SignalSourceUnavailable, model.SignalSourceDisabled:
				missing = append(missing, model.ReasonLockWaitsUnavailable)
			}
		case "processlist":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonProcesslistPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonProcesslistTimeout)
			case model.SignalSourceUnavailable, model.SignalSourceDisabled:
				missing = append(missing, model.ReasonProcesslistUnavailable)
			}
		case "metadata":
			switch state {
			case model.SignalSourcePermissionDenied:
				missing = append(missing, model.ReasonMetadataLocksPermissionDenied)
			case model.SignalSourceTimeout:
				missing = append(missing, model.ReasonMetadataLocksTimeout)
			case model.SignalSourceDisabled:
				missing = append(missing, model.ReasonMetadataLocksDisabled)
			case model.SignalSourceUnavailable:
				missing = append(missing, model.ReasonMetadataLocksUnavailable)
			}
		}
	}
	appendSource(sources.GlobalStatus, "global")
	appendSource(sources.InnodbIO, "innodb_io")
	appendSource(sources.Transactions, "transactions")
	appendSource(sources.LockWaits, "lock_waits")
	appendSource(sources.Processlist, "processlist")
	appendSource(sources.MetadataLocks, "metadata")
	sort.Strings(missing)
	return missing
}

func cloneSignalGlobalSnapshot(value model.SignalGlobalSnapshot) model.SignalGlobalSnapshot {
	clone := func(pointer *uint64) *uint64 {
		if pointer == nil {
			return nil
		}
		copyValue := *pointer
		return &copyValue
	}
	return model.SignalGlobalSnapshot{
		UptimeSeconds:                clone(value.UptimeSeconds),
		ThreadsConnected:             clone(value.ThreadsConnected),
		ThreadsRunning:               clone(value.ThreadsRunning),
		MaxConnections:               clone(value.MaxConnections),
		RowLockCurrentWaits:          clone(value.RowLockCurrentWaits),
		ConnectionRefusalTotal:       clone(value.ConnectionRefusalTotal),
		InnodbDataRead:               clone(value.InnodbDataRead),
		InnodbDataReads:              clone(value.InnodbDataReads),
		InnodbDataWritten:            clone(value.InnodbDataWritten),
		InnodbDataWrites:             clone(value.InnodbDataWrites),
		InnodbLogWaits:               clone(value.InnodbLogWaits),
		InnodbLogWriteRequests:       clone(value.InnodbLogWriteRequests),
		InnodbLogWrites:              clone(value.InnodbLogWrites),
		InnodbBufferPoolWaitFree:     clone(value.InnodbBufferPoolWaitFree),
		InnodbBufferPoolReadRequests: clone(value.InnodbBufferPoolReadRequests),
		InnodbBufferPoolReads:        clone(value.InnodbBufferPoolReads),
		InnodbDataPendingReads:       clone(value.InnodbDataPendingReads),
		InnodbDataPendingWrites:      clone(value.InnodbDataPendingWrites),
		InnodbOSLogPendingFsyncs:     clone(value.InnodbOSLogPendingFsyncs),
		InnodbOSLogPendingWrites:     clone(value.InnodbOSLogPendingWrites),
	}
}
