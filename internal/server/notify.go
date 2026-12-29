package server

import (
	"errors"
	"time"

	"mysql-load-monitor/internal/notify"
)

var errInvalidNotificationConfig = errors.New("invalid notification configuration")

func notificationDuration(
	getenv func(string) string,
	key string,
	fallback time.Duration,
) (time.Duration, bool) {
	raw := getenv(key)
	if raw == "" {
		return fallback, true
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return fallback, false
	}
	return value, true
}

func buildNotificationRuntime(
	getenv func(string) string,
	interval time.Duration,
	timeout time.Duration,
) (notify.Provider, notify.RunnerConfig, error) {
	if interval <= 0 || timeout <= 0 {
		return nil, notify.RunnerConfig{}, errInvalidNotificationConfig
	}
	panelOrigin := getenv("LOADMON_PANEL_ORIGIN")
	if panelOrigin != "" {
		normalized, err := notify.ValidatePanelOrigin(panelOrigin)
		if err != nil {
			return nil, notify.RunnerConfig{}, errInvalidNotificationConfig
		}
		panelOrigin = normalized
	}
	webhook := getenv("LOADMON_FEISHU_WEBHOOK")
	secret := getenv("LOADMON_FEISHU_SIGN_SECRET")
	config := notify.RunnerConfig{
		Enabled:              false,
		WebhookConfigured:    false,
		SignSecretConfigured: false,
		PanelOrigin:          panelOrigin,
		Interval:             interval,
		RequestTimeout:       timeout,
	}
	if webhook == "" {
		return nil, config, nil
	}
	if panelOrigin == "" {
		return nil, notify.RunnerConfig{}, errInvalidNotificationConfig
	}
	provider, err := notify.NewFeishuProvider(notify.FeishuConfig{
		WebhookURL: webhook,
		SignSecret: secret,
		Timeout:    timeout,
	})
	if err != nil {
		return nil, notify.RunnerConfig{}, errInvalidNotificationConfig
	}
	config.Enabled = true
	config.WebhookConfigured = true
	config.SignSecretConfigured = secret != ""
	return provider, config, nil
}

func defaultNotificationRuntime(
	getenv func(string) string,
) (notify.Provider, notify.RunnerConfig, error) {
	interval, validInterval := notificationDuration(
		getenv,
		"LOADMON_NOTIFY_INTERVAL",
		notify.DefaultInterval,
	)
	timeout, validTimeout := notificationDuration(
		getenv,
		"LOADMON_NOTIFY_TIMEOUT",
		notify.DefaultRequestTimeout,
	)
	if !validInterval || !validTimeout {
		return nil, notify.RunnerConfig{}, errInvalidNotificationConfig
	}
	return buildNotificationRuntime(getenv, interval, timeout)
}
