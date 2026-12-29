package agent

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/uploadqueue"
)

const (
	defaultDrainAttempts   = 3
	defaultDrainBase       = time.Second
	defaultDrainMaxBackoff = time.Minute
)

type QueueSender interface {
	Send(ctx context.Context, encodedBatch []byte) (protocol.Ack, error)
}

type DrainClock interface {
	Sleep(ctx context.Context, delay time.Duration) error
}

type DrainerConfig struct {
	Queue       *uploadqueue.Queue
	Sender      QueueSender
	Clock       DrainClock
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	Jitter      func(time.Duration) time.Duration
}

type Drainer struct {
	queue       *uploadqueue.Queue
	sender      QueueSender
	clock       DrainClock
	maxAttempts int
	baseBackoff time.Duration
	maxBackoff  time.Duration
	jitter      func(time.Duration) time.Duration
}

type DrainReport struct {
	Accepted   int
	Duplicates int
	Attempts   int
	Pending    int64
}

func NewDrainer(config DrainerConfig) (*Drainer, error) {
	if config.Queue == nil || config.Sender == nil {
		return nil, &Error{Code: "invalid_drainer_config"}
	}
	if config.MaxAttempts == 0 {
		config.MaxAttempts = defaultDrainAttempts
	}
	if config.BaseBackoff == 0 {
		config.BaseBackoff = defaultDrainBase
	}
	if config.MaxBackoff == 0 {
		config.MaxBackoff = defaultDrainMaxBackoff
		if config.BaseBackoff > config.MaxBackoff {
			config.MaxBackoff = config.BaseBackoff
		}
	}
	if config.MaxAttempts < 0 ||
		config.BaseBackoff < 0 ||
		config.MaxBackoff < 0 ||
		config.MaxBackoff < config.BaseBackoff {
		return nil, &Error{Code: "invalid_drainer_config"}
	}
	if config.Clock == nil {
		config.Clock = realDrainClock{}
	}
	if config.Jitter == nil {
		config.Jitter = equalJitter
	}
	return &Drainer{
		queue:       config.Queue,
		sender:      config.Sender,
		clock:       config.Clock,
		maxAttempts: config.MaxAttempts,
		baseBackoff: config.BaseBackoff,
		maxBackoff:  config.MaxBackoff,
		jitter:      config.Jitter,
	}, nil
}

func (d *Drainer) Drain(ctx context.Context, maxItems int) (DrainReport, error) {
	if maxItems < 0 {
		return DrainReport{}, &Error{Code: "invalid_arguments"}
	}
	var report DrainReport
	processed := 0
	for maxItems == 0 || processed < maxItems {
		item, ok, err := d.queue.Next(ctx)
		if err != nil {
			return report, normalizeDrainError(err)
		}
		if !ok {
			break
		}
		for attempt := 1; ; attempt++ {
			report.Attempts++
			duplicate, sendErr := d.sendOnce(ctx, item)
			if sendErr == nil {
				processed++
				if duplicate {
					report.Duplicates++
				} else {
					report.Accepted++
				}
				break
			}
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			if !isRetryableSendError(sendErr) || attempt >= d.maxAttempts {
				return report, normalizeDrainError(sendErr)
			}
			delay := d.retryDelay(attempt)
			if err := d.clock.Sleep(ctx, delay); err != nil {
				if ctx.Err() != nil {
					return report, ctx.Err()
				}
				return report, normalizeDrainError(err)
			}
		}
	}
	stats, err := d.queue.Stats(ctx)
	if err != nil {
		return report, normalizeDrainError(err)
	}
	report.Pending = stats.Pending
	return report, nil
}

func (d *Drainer) sendOnce(
	ctx context.Context,
	item uploadqueue.Item,
) (bool, error) {
	ack, err := d.sender.Send(ctx, item.Encoded)
	if err != nil {
		return false, err
	}
	if err := validateMatchingAck(item.Batch, ack); err != nil {
		return false, err
	}
	deleted, err := d.queue.Acknowledge(ctx, ack)
	if err != nil {
		return false, &Error{Code: "queue_persistence_failed"}
	}
	if !deleted {
		return true, nil
	}
	return ack.Status == protocol.AckStatusDuplicate, nil
}

func validateMatchingAck(batch protocol.Batch, ack protocol.Ack) error {
	if _, err := protocol.EncodeAck(ack); err != nil {
		return &Error{Code: "invalid_ack"}
	}
	if ack.InstanceID != batch.InstanceID ||
		ack.CaptureGeneration != batch.CaptureGeneration ||
		ack.Sequence != batch.Sequence {
		return &Error{Code: "invalid_ack"}
	}
	return nil
}

func (d *Drainer) retryDelay(failures int) time.Duration {
	limit := d.baseBackoff
	for step := 1; step < failures; step++ {
		if limit >= d.maxBackoff/2 {
			limit = d.maxBackoff
			break
		}
		limit *= 2
	}
	if limit > d.maxBackoff {
		limit = d.maxBackoff
	}
	delay := d.jitter(limit)
	if delay < 0 {
		return 0
	}
	if delay > limit {
		return limit
	}
	return delay
}

func isRetryableSendError(err error) bool {
	switch ErrorCode(err) {
	case "request_failed",
		"request_timeout",
		"rate_limited",
		"internal_error",
		"invalid_response",
		"invalid_ack",
		"queue_persistence_failed":
		return true
	default:
		return false
	}
}

func normalizeDrainError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var agentError *Error
	if errors.As(err, &agentError) {
		return agentError
	}
	var protocolError *protocol.Error
	if errors.As(err, &protocolError) {
		return &Error{Code: protocolError.Code}
	}
	switch {
	case errors.Is(err, uploadqueue.ErrQueueBlocked):
		return &Error{Code: "queue_blocked"}
	case errors.Is(err, uploadqueue.ErrInvalidBatch),
		errors.Is(err, uploadqueue.ErrInvalidOptions):
		return &Error{Code: "invalid_queue_item"}
	default:
		return &Error{Code: "queue_persistence_failed"}
	}
}

func equalJitter(limit time.Duration) time.Duration {
	if limit <= 1 {
		return limit
	}
	half := limit / 2
	span := limit - half
	return half + time.Duration(rand.Float64()*float64(span))
}

type realDrainClock struct{}

func (realDrainClock) Sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
