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

var ErrInvalidCPUOptions = errors.New("invalid cpu capture options")

const (
	FlagSamplingGap         = model.FlagSamplingGap
	FlagMonotonicRegression = model.FlagMonotonicRegression
)

type CPUReader interface {
	ReadCPU(pid int) (model.CPUObservation, error)
}

type Clock interface {
	Now() (time.Time, int64)
	Wait(ctx context.Context, interval time.Duration) error
}

type CPUOptions struct {
	InstanceID        string
	PID               int
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureCPU(
	ctx context.Context,
	reader CPUReader,
	clock Clock,
	options CPUOptions,
) (model.CPUReplayRecord, error) {
	if reader == nil || clock == nil ||
		options.PID <= 0 ||
		options.Samples <= 0 ||
		options.SampleInterval <= 0 ||
		!record.ValidIdentifier(options.InstanceID) ||
		(options.CaptureGeneration != "" && !record.ValidIdentifier(options.CaptureGeneration)) {
		return model.CPUReplayRecord{}, ErrInvalidCPUOptions
	}

	record := model.CPUReplayRecord{
		SchemaVersion:       model.CPUSchemaVersion,
		RuleVersion:         model.CPURuleVersion,
		InstanceID:          options.InstanceID,
		CaptureGeneration:   options.CaptureGeneration,
		RequestedIntervalNS: int64(options.SampleInterval),
		Samples:             make([]model.CPUSample, 0, options.Samples),
	}

	var previousMonotonic int64
	for index := 0; index < options.Samples; index++ {
		if index > 0 {
			if err := clock.Wait(ctx, options.SampleInterval); err != nil {
				return model.CPUReplayRecord{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return model.CPUReplayRecord{}, err
		}
		observation, err := reader.ReadCPU(options.PID)
		if err != nil {
			return model.CPUReplayRecord{}, err
		}
		capturedAt, monotonicNS := clock.Now()
		if index == 0 && record.CaptureGeneration == "" {
			record.CaptureGeneration = fmt.Sprintf("capture-%d", capturedAt.UTC().UnixNano())
		}

		sample := model.CPUSample{
			Sequence:    uint64(index + 1),
			CapturedAt:  capturedAt.UTC(),
			MonotonicNS: monotonicNS,
			Host:        observation.Host,
			Target:      observation.Target,
			Capacity:    observation.Capacity,
			Quality: model.CPUQuality{
				Status:  model.QualityOK,
				Flags:   []string{},
				Missing: mergeReasons(observation.Missing, observation.Capacity.Missing),
			},
		}
		sample.Capacity.Missing = append([]string{}, observation.Capacity.Missing...)
		sort.Strings(sample.Capacity.Missing)

		if len(sample.Quality.Missing) > 0 {
			sample.Quality.Status = model.QualityPartial
		}
		if index > 0 {
			setIntervalQuality(&sample, previousMonotonic, record.RequestedIntervalNS)
		}
		previousMonotonic = monotonicNS
		record.Samples = append(record.Samples, sample)
	}
	return record, nil
}

func setIntervalQuality(sample *model.CPUSample, previousMonotonic, requestedIntervalNS int64) {
	if sample.MonotonicNS < 0 || previousMonotonic < 0 || sample.MonotonicNS <= previousMonotonic {
		sample.Quality.Status = model.QualityInvalid
		sample.Quality.Flags = append(sample.Quality.Flags, FlagMonotonicRegression)
		return
	}
	intervalNS := sample.MonotonicNS - previousMonotonic
	sample.ActualIntervalNS = &intervalNS
	if requestedIntervalNS > 0 &&
		intervalNS > requestedIntervalNS &&
		intervalNS-requestedIntervalNS > requestedIntervalNS {
		gapNS := intervalNS - requestedIntervalNS
		sample.Quality.GapNS = &gapNS
		sample.Quality.Flags = append(sample.Quality.Flags, FlagSamplingGap)
		sample.Quality.Status = model.QualityPartial
	}
}

func mergeReasons(groups ...[]string) []string {
	var merged []string
	for _, group := range groups {
		merged = append(merged, group...)
	}
	sort.Strings(merged)
	output := make([]string, 0, len(merged))
	for _, reason := range merged {
		if reason == "" {
			continue
		}
		if len(output) > 0 && output[len(output)-1] == reason {
			continue
		}
		output = append(output, reason)
	}
	return output
}
