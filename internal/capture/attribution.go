package capture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidAttributionOptions = errors.New("invalid attribution capture options")

type ThreadReader interface {
	ReadThreads(pid int) (model.ThreadSnapshot, error)
}

type ActivityReader interface {
	ReadActivity(ctx context.Context) (model.ActivitySnapshot, error)
}

type AttributionOptions struct {
	InstanceID        string
	PID               int
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureAttribution(
	ctx context.Context,
	threads ThreadReader,
	activity ActivityReader,
	clock Clock,
	options AttributionOptions,
) (model.AttributionReplayRecord, error) {
	if threads == nil || activity == nil || clock == nil ||
		options.PID <= 0 ||
		options.Samples <= 0 ||
		options.SampleInterval <= 0 ||
		!record.ValidIdentifier(options.InstanceID) ||
		(options.CaptureGeneration != "" && !record.ValidIdentifier(options.CaptureGeneration)) {
		return model.AttributionReplayRecord{}, ErrInvalidAttributionOptions
	}

	value := model.AttributionReplayRecord{
		SchemaVersion:       model.AttributionSchemaVersion,
		RuleVersion:         model.AttributionRuleVersion,
		InstanceID:          options.InstanceID,
		CaptureGeneration:   options.CaptureGeneration,
		RequestedIntervalNS: int64(options.SampleInterval),
		Rounds:              make([]model.AttributionRound, 0, options.Samples),
	}

	for index := 0; index < options.Samples; index++ {
		if index > 0 {
			if err := clock.Wait(ctx, options.SampleInterval); err != nil {
				return model.AttributionReplayRecord{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return model.AttributionReplayRecord{}, err
		}

		pre, err := threads.ReadThreads(options.PID)
		if err != nil {
			return model.AttributionReplayRecord{}, err
		}
		preCapturedAt, preMonotonicNS := clock.Now()
		pre.CapturedAt = preCapturedAt.UTC()
		pre.MonotonicNS = preMonotonicNS
		if index == 0 && value.CaptureGeneration == "" {
			value.CaptureGeneration = fmt.Sprintf("capture-%d", preCapturedAt.UTC().UnixNano())
		}

		activitySnapshot, err := activity.ReadActivity(ctx)
		if err != nil {
			return model.AttributionReplayRecord{}, err
		}
		activityCapturedAt, activityMonotonicNS := clock.Now()
		activitySnapshot.CapturedAt = activityCapturedAt.UTC()
		activitySnapshot.MonotonicNS = activityMonotonicNS

		post, err := threads.ReadThreads(options.PID)
		if err != nil {
			return model.AttributionReplayRecord{}, err
		}
		postCapturedAt, postMonotonicNS := clock.Now()
		post.CapturedAt = postCapturedAt.UTC()
		post.MonotonicNS = postMonotonicNS

		value.Rounds = append(value.Rounds, model.AttributionRound{
			Sequence: uint64(index + 1),
			Pre:      pre,
			Activity: activitySnapshot,
			Post:     post,
		})
	}
	return value, nil
}
