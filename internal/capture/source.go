package capture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidSourceOptions = errors.New("invalid source capture options")

type SourceReader interface {
	ReadSource(ctx context.Context, targetDatabase string) (model.SourceSnapshot, error)
}

type SourceOptions struct {
	InstanceID        string
	TargetDatabase    string
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureSource(
	ctx context.Context,
	reader SourceReader,
	clock Clock,
	options SourceOptions,
) (model.SourceReplayRecord, error) {
	if reader == nil || clock == nil ||
		options.Samples <= 0 ||
		options.SampleInterval <= 0 ||
		!record.ValidIdentifier(options.InstanceID) ||
		!record.ValidIdentifier(options.TargetDatabase) ||
		(options.CaptureGeneration != "" &&
			!record.ValidIdentifier(options.CaptureGeneration)) {
		return model.SourceReplayRecord{}, ErrInvalidSourceOptions
	}

	replayRecord := model.SourceReplayRecord{
		SchemaVersion:       model.SourceSchemaVersion,
		RuleVersion:         model.SourceRuleVersion,
		InstanceID:          options.InstanceID,
		CaptureGeneration:   options.CaptureGeneration,
		TargetDatabase:      options.TargetDatabase,
		RequestedIntervalNS: int64(options.SampleInterval),
		Samples:             make([]model.SourceSample, 0, options.Samples),
	}

	var previousMonotonic int64
	for index := 0; index < options.Samples; index++ {
		if index > 0 {
			if err := clock.Wait(ctx, options.SampleInterval); err != nil {
				return model.SourceReplayRecord{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return model.SourceReplayRecord{}, err
		}
		snapshot, err := reader.ReadSource(ctx, options.TargetDatabase)
		if err != nil {
			return model.SourceReplayRecord{}, err
		}
		capturedAt, monotonicNS := clock.Now()
		if index == 0 && replayRecord.CaptureGeneration == "" {
			replayRecord.CaptureGeneration = fmt.Sprintf(
				"capture-%d",
				capturedAt.UTC().UnixNano(),
			)
		}

		quality := model.SourceQuality{
			Status:  snapshot.Quality.Status,
			Flags:   append([]string{}, snapshot.Quality.Flags...),
			Missing: append([]string{}, snapshot.Quality.Missing...),
			GapNS:   cloneSourceInt64(snapshot.Quality.GapNS),
		}
		if quality.Status == "" {
			quality.Status = model.QualityOK
		}
		if quality.Flags == nil {
			quality.Flags = []string{}
		}
		if quality.Missing == nil {
			quality.Missing = []string{}
		}
		if !snapshot.Complete &&
			!sourceCaptureHasString(
				quality.Flags,
				model.SourceFlagIncompleteBatch,
			) {
			quality.Flags = append(
				quality.Flags,
				model.SourceFlagIncompleteBatch,
			)
			if quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
		}

		sample := model.SourceSample{
			Sequence:         uint64(index + 1),
			CapturedAt:       capturedAt.UTC(),
			MonotonicNS:      monotonicNS,
			Quality:          quality,
			Complete:         snapshot.Complete,
			ServerGeneration: cloneSourceGeneration(snapshot.ServerGeneration),
			Capacity: model.SourceCapacitySnapshot{
				HistorySize:      cloneSourceUint64(snapshot.Capacity.HistorySize),
				HistoryLongSize:  cloneSourceUint64(snapshot.Capacity.HistoryLongSize),
				MaxSQLTextLength: cloneSourceUint64(snapshot.Capacity.MaxSQLTextLength),
			},
			Coverage: snapshot.Coverage,
			GapClues: model.SourceGapClues{
				QueryCacheHits: cloneSourceUint64(
					snapshot.GapClues.QueryCacheHits,
				),
				PreparedStatementExecutes: cloneSourceUint64(
					snapshot.GapClues.PreparedStatementExecutes,
				),
			},
			Observations: cloneSourceObservations(snapshot.Observations),
		}
		if index > 0 {
			setSourceIntervalQuality(
				&sample,
				previousMonotonic,
				replayRecord.RequestedIntervalNS,
			)
		}
		previousMonotonic = monotonicNS
		replayRecord.Samples = append(replayRecord.Samples, sample)
	}
	return replayRecord, nil
}

func setSourceIntervalQuality(
	sample *model.SourceSample,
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
	intervalNS := sample.MonotonicNS - previousMonotonic
	sample.ActualIntervalNS = &intervalNS
	if requestedIntervalNS > 0 &&
		intervalNS > requestedIntervalNS &&
		intervalNS-requestedIntervalNS > requestedIntervalNS {
		gapNS := intervalNS - requestedIntervalNS
		sample.Quality.GapNS = &gapNS
		sample.Quality.Flags = append(
			sample.Quality.Flags,
			model.FlagSamplingGap,
		)
		if sample.Quality.Status != model.QualityInvalid {
			sample.Quality.Status = model.QualityPartial
		}
	}
}

func cloneSourceObservations(
	values []model.SourceObservation,
) []model.SourceObservation {
	output := make([]model.SourceObservation, len(values))
	for index, value := range values {
		output[index] = value
		output[index].EndEventID = cloneSourceUint64(value.EndEventID)
		output[index].Source = cloneSourceIdentity(value.Source)
	}
	return output
}

func cloneSourceIdentity(value model.SourceIdentity) model.SourceIdentity {
	output := value
	output.App = cloneSourceString(value.App)
	output.Method = cloneSourceString(value.Method)
	output.Route = cloneSourceString(value.Route)
	output.Task = cloneSourceString(value.Task)
	return output
}

func cloneSourceGeneration(
	value *model.SourceServerGeneration,
) *model.SourceServerGeneration {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneSourceString(value *string) *string {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneSourceUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneSourceInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func sourceCaptureHasString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
