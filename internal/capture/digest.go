package capture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidDigestOptions = errors.New("invalid digest capture options")

type DigestReader interface {
	ReadDigest(ctx context.Context, targetDatabase string) (model.DigestObservation, error)
}

type DigestOptions struct {
	InstanceID        string
	TargetDatabase    string
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureDigest(
	ctx context.Context,
	reader DigestReader,
	clock Clock,
	options DigestOptions,
) (model.DigestReplayRecord, error) {
	if reader == nil || clock == nil ||
		options.Samples <= 0 ||
		options.SampleInterval <= 0 ||
		!record.ValidIdentifier(options.InstanceID) ||
		!record.ValidIdentifier(options.TargetDatabase) ||
		(options.CaptureGeneration != "" && !record.ValidIdentifier(options.CaptureGeneration)) {
		return model.DigestReplayRecord{}, ErrInvalidDigestOptions
	}

	replayRecord := model.DigestReplayRecord{
		SchemaVersion:       model.DigestSchemaVersion,
		RuleVersion:         model.DigestRuleVersion,
		InstanceID:          options.InstanceID,
		CaptureGeneration:   options.CaptureGeneration,
		TargetDatabase:      options.TargetDatabase,
		RequestedIntervalNS: int64(options.SampleInterval),
		Samples:             make([]model.DigestSample, 0, options.Samples),
	}

	var previousMonotonic int64
	for index := 0; index < options.Samples; index++ {
		if index > 0 {
			if err := clock.Wait(ctx, options.SampleInterval); err != nil {
				return model.DigestReplayRecord{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return model.DigestReplayRecord{}, err
		}
		observation, err := reader.ReadDigest(ctx, options.TargetDatabase)
		if err != nil {
			return model.DigestReplayRecord{}, err
		}
		capturedAt, monotonicNS := clock.Now()
		if index == 0 && replayRecord.CaptureGeneration == "" {
			replayRecord.CaptureGeneration = fmt.Sprintf(
				"capture-%d",
				capturedAt.UTC().UnixNano(),
			)
		}

		quality := model.DigestQuality{
			Status:  observation.Quality.Status,
			Flags:   append([]string{}, observation.Quality.Flags...),
			Missing: append([]string{}, observation.Quality.Missing...),
			GapNS:   cloneDigestInt64(observation.Quality.GapNS),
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
		if !observation.Complete &&
			!hasDigestString(quality.Flags, model.DigestFlagIncompleteSnapshot) {
			quality.Flags = append(quality.Flags, model.DigestFlagIncompleteSnapshot)
			if quality.Status == model.QualityOK {
				quality.Status = model.QualityPartial
			}
		}

		sample := model.DigestSample{
			Sequence:         uint64(index + 1),
			CapturedAt:       capturedAt.UTC(),
			MonotonicNS:      monotonicNS,
			Quality:          quality,
			Complete:         observation.Complete,
			ServerGeneration: cloneDigestGeneration(observation.ServerGeneration),
			ServerTimeUnixUS: cloneDigestInt64(observation.ServerTimeUnixUS),
			Capacity: model.DigestCapacitySnapshot{
				DigestsSize:     cloneDigestUint64(observation.Capacity.DigestsSize),
				MaxDigestLength: cloneDigestUint64(observation.Capacity.MaxDigestLength),
			},
			GapClues: model.DigestGapClueSnapshot{
				QueryCacheHits:            cloneDigestUint64(observation.GapClues.QueryCacheHits),
				PreparedStatementExecutes: cloneDigestUint64(observation.GapClues.PreparedStatementExecutes),
				DigestLost:                cloneDigestUint64(observation.GapClues.DigestLost),
			},
			Entries: cloneDigestEntries(observation.Entries),
		}
		if index > 0 {
			setDigestIntervalQuality(&sample, previousMonotonic, replayRecord.RequestedIntervalNS)
		}
		previousMonotonic = monotonicNS
		replayRecord.Samples = append(replayRecord.Samples, sample)
	}
	return replayRecord, nil
}

func setDigestIntervalQuality(
	sample *model.DigestSample,
	previousMonotonic int64,
	requestedIntervalNS int64,
) {
	if sample.MonotonicNS < 0 ||
		previousMonotonic < 0 ||
		sample.MonotonicNS <= previousMonotonic {
		sample.Quality.Status = model.QualityInvalid
		sample.Quality.Flags = append(
			sample.Quality.Flags,
			model.DigestFlagMonotonicRegression,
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
			model.DigestFlagSamplingGap,
		)
		if sample.Quality.Status != model.QualityInvalid {
			sample.Quality.Status = model.QualityPartial
		}
	}
}

func cloneDigestEntries(entries []model.DigestEntry) []model.DigestEntry {
	output := make([]model.DigestEntry, len(entries))
	for index, entry := range entries {
		output[index] = entry
		output[index].Database = cloneDigestString(entry.Database)
		output[index].Digest = cloneDigestString(entry.Digest)
		output[index].Template = cloneDigestString(entry.Template)
		output[index].FirstSeenUnixUS = cloneDigestInt64(entry.FirstSeenUnixUS)
		output[index].Counters.SumTimerWaitPS = cloneDigestUint64(entry.Counters.SumTimerWaitPS)
	}
	return output
}

func cloneDigestGeneration(
	value *model.DigestServerGeneration,
) *model.DigestServerGeneration {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneDigestString(value *string) *string {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneDigestUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneDigestInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func hasDigestString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
