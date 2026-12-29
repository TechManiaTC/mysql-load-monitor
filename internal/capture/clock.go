package capture

import (
	"context"
	"time"
)

const (
	MonotonicUnavailableNS int64 = -1
	nanosecondsPerSecond         = int64(time.Second)
)

type SystemClock struct{}

func NewSystemClock() *SystemClock {
	return &SystemClock{}
}

func (c *SystemClock) Now() (time.Time, int64) {
	return time.Now().UTC(), systemMonotonicNS()
}

func (c *SystemClock) Wait(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
