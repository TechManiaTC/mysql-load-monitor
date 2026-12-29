package notify

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"mysql-load-monitor/internal/store"
)

const (
	DefaultInterval       = 10 * time.Second
	DefaultRequestTimeout = 10 * time.Second
	DefaultBatchLimit     = 100
	DefaultBaseBackoff    = 2 * time.Second
	DefaultMaxBackoff     = 30 * time.Minute
	outboxWriteTimeout    = 5 * time.Second
)

type Outbox interface {
	ClaimNotification(
		ctx context.Context,
		now time.Time,
		lease time.Duration,
	) (store.NotificationJob, bool, error)
	CompleteNotification(
		ctx context.Context,
		eventID string,
		kind string,
		attempt int,
		at time.Time,
	) error
	FailNotification(
		ctx context.Context,
		eventID string,
		kind string,
		attempt int,
		at time.Time,
		nextAttemptAt time.Time,
		errorCode string,
	) error
	NotificationOutboxStatus(
		ctx context.Context,
		now time.Time,
	) (store.NotificationOutboxStatus, error)
}

type RunnerConfig struct {
	Enabled              bool
	WebhookConfigured    bool
	SignSecretConfigured bool
	PanelOrigin          string
	Interval             time.Duration
	RequestTimeout       time.Duration
	LeaseDuration        time.Duration
	BatchLimit           int
	BaseBackoff          time.Duration
	MaxBackoff           time.Duration
	Now                  func() time.Time
	Rand                 func() float64
	Ticker               func(time.Duration) (<-chan time.Time, func())
}

type Runner struct {
	outbox      Outbox
	provider    Provider
	config      RunnerConfig
	panelOrigin string
}

type RunReport struct {
	Status        string                         `json:"status"`
	Processed     int                            `json:"processed"`
	Sent          int                            `json:"sent"`
	Failed        int                            `json:"failed"`
	LastErrorCode string                         `json:"last_error_code,omitempty"`
	Outbox        store.NotificationOutboxStatus `json:"outbox"`
}

type Status struct {
	Status                string                         `json:"status"`
	Enabled               bool                           `json:"enabled"`
	WebhookConfigured     bool                           `json:"webhook_configured"`
	SignSecretConfigured  bool                           `json:"sign_secret_configured"`
	PanelOriginConfigured bool                           `json:"panel_origin_configured"`
	Interval              string                         `json:"interval,omitempty"`
	Outbox                store.NotificationOutboxStatus `json:"outbox"`
}

func NewRunner(
	outbox Outbox,
	provider Provider,
	config RunnerConfig,
) (*Runner, error) {
	if outbox == nil {
		return nil, errors.New("notify: outbox is required")
	}
	if config.Interval <= 0 {
		config.Interval = DefaultInterval
	}
	if config.RequestTimeout <= 0 {
		config.RequestTimeout = DefaultRequestTimeout
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = 2 * config.RequestTimeout
		if config.LeaseDuration < 30*time.Second {
			config.LeaseDuration = 30 * time.Second
		}
	}
	if config.BatchLimit <= 0 {
		config.BatchLimit = DefaultBatchLimit
	}
	if config.BaseBackoff <= 0 {
		config.BaseBackoff = DefaultBaseBackoff
	}
	if config.MaxBackoff <= 0 {
		config.MaxBackoff = DefaultMaxBackoff
	}
	if config.MaxBackoff < config.BaseBackoff {
		config.MaxBackoff = config.BaseBackoff
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Rand == nil {
		config.Rand = rand.Float64
	}
	if config.Ticker == nil {
		config.Ticker = func(duration time.Duration) (<-chan time.Time, func()) {
			ticker := time.NewTicker(duration)
			return ticker.C, ticker.Stop
		}
	}
	panelOrigin := ""
	if config.PanelOrigin != "" {
		normalized, err := normalizePanelOrigin(config.PanelOrigin)
		if err != nil {
			return nil, err
		}
		panelOrigin = normalized
	}
	if config.Enabled && (provider == nil || panelOrigin == "") {
		return nil, errors.New("notify: enabled configuration incomplete")
	}
	return &Runner{
		outbox:      outbox,
		provider:    provider,
		config:      config,
		panelOrigin: panelOrigin,
	}, nil
}

func (r *Runner) RunOnce(ctx context.Context) (RunReport, error) {
	if !r.config.Enabled {
		outboxStatus, err := r.outbox.NotificationOutboxStatus(
			ctx,
			r.config.Now().UTC(),
		)
		if err != nil {
			return RunReport{Status: "disabled"}, err
		}
		return RunReport{Status: "disabled", Outbox: outboxStatus}, nil
	}
	if err := ctx.Err(); err != nil {
		return RunReport{}, err
	}
	report := RunReport{Status: "ok"}
	for report.Processed < r.config.BatchLimit {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		claimedAt := r.config.Now().UTC()
		job, ok, err := r.outbox.ClaimNotification(
			ctx,
			claimedAt,
			r.config.LeaseDuration,
		)
		if errors.Is(err, store.ErrNotificationClaimLost) {
			continue
		}
		if err != nil {
			return report, err
		}
		if !ok {
			break
		}
		report.Processed++
		message, messageErr := buildMessage(job, r.panelOrigin)
		if messageErr != nil {
			failedAt := r.config.Now().UTC()
			code := "invalid_message"
			persistCtx, cancelPersist := context.WithTimeout(
				context.WithoutCancel(ctx),
				outboxWriteTimeout,
			)
			err := r.outbox.FailNotification(
				persistCtx,
				job.EventID,
				job.Kind,
				job.Attempt,
				failedAt,
				failedAt.Add(r.retryDelay(job.Attempt, 0)),
				code,
			)
			cancelPersist()
			if err != nil && !errors.Is(err, store.ErrNotificationClaimLost) {
				return report, err
			}
			report.Failed++
			report.LastErrorCode = code
			continue
		}
		sendContext, cancel := context.WithTimeout(
			ctx,
			r.config.RequestTimeout,
		)
		sendErr := r.provider.Send(sendContext, message)
		cancel()
		if sendErr == nil {
			persistCtx, cancelPersist := context.WithTimeout(
				context.WithoutCancel(ctx),
				outboxWriteTimeout,
			)
			err := r.outbox.CompleteNotification(
				persistCtx,
				job.EventID,
				job.Kind,
				job.Attempt,
				r.config.Now().UTC(),
			)
			cancelPersist()
			if err != nil && !errors.Is(err, store.ErrNotificationClaimLost) {
				return report, err
			}
			if !errors.Is(err, store.ErrNotificationClaimLost) {
				report.Sent++
			}
			continue
		}
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		failedAt := r.config.Now().UTC()
		errorCode := ErrorCode(sendErr)
		delay := r.retryDelay(job.Attempt, RetryAfter(sendErr))
		persistCtx, cancelPersist := context.WithTimeout(
			context.WithoutCancel(ctx),
			outboxWriteTimeout,
		)
		err = r.outbox.FailNotification(
			persistCtx,
			job.EventID,
			job.Kind,
			job.Attempt,
			failedAt,
			failedAt.Add(delay),
			errorCode,
		)
		cancelPersist()
		if errors.Is(err, store.ErrNotificationClaimLost) {
			continue
		}
		if err != nil {
			return report, err
		}
		report.Failed++
		report.LastErrorCode = errorCode
	}
	if report.Failed > 0 {
		report.Status = "partial"
	}
	outboxStatus, err := r.outbox.NotificationOutboxStatus(
		ctx,
		r.config.Now().UTC(),
	)
	if err != nil {
		return report, err
	}
	report.Outbox = outboxStatus
	return report, nil
}

func (r *Runner) RunLoop(ctx context.Context) error {
	if !r.config.Enabled {
		<-ctx.Done()
		return nil
	}
	ticks, stop := r.config.Ticker(r.config.Interval)
	defer stop()
	run := func() error {
		if _, err := r.RunOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		return nil
	}
	if err := run(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-ticks:
			if !ok {
				return nil
			}
			if err := run(); err != nil {
				return err
			}
		}
	}
}

func (r *Runner) Status(ctx context.Context) (Status, error) {
	outboxStatus, err := r.outbox.NotificationOutboxStatus(
		ctx,
		r.config.Now().UTC(),
	)
	if err != nil {
		return Status{}, err
	}
	statusName := "disabled"
	if r.config.Enabled {
		statusName = "enabled"
	}
	status := Status{
		Status:                statusName,
		Enabled:               r.config.Enabled,
		WebhookConfigured:     r.config.WebhookConfigured,
		SignSecretConfigured:  r.config.SignSecretConfigured,
		PanelOriginConfigured: r.panelOrigin != "",
		Outbox:                outboxStatus,
	}
	if r.config.Enabled {
		status.Interval = r.config.Interval.String()
	}
	return status, nil
}

func (r *Runner) retryDelay(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		if retryAfter > maxRetryAfter {
			return maxRetryAfter
		}
		return retryAfter
	}
	if attempt <= 0 {
		attempt = 1
	}
	delay := r.config.BaseBackoff
	for index := 1; index < attempt; index++ {
		if delay >= r.config.MaxBackoff/2 {
			delay = r.config.MaxBackoff
			break
		}
		delay *= 2
	}
	if delay > r.config.MaxBackoff {
		delay = r.config.MaxBackoff
	}
	random := r.config.Rand()
	if random < 0 {
		random = 0
	}
	if random >= 1 {
		random = 1 - 1e-12
	}
	jittered := time.Duration(float64(delay) * (0.8 + 0.4*random))
	if jittered < 0 {
		return delay
	}
	if jittered > r.config.MaxBackoff {
		return r.config.MaxBackoff
	}
	return jittered
}
