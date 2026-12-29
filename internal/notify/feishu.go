package notify

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const maxFeishuResponseBytes = 64 << 10

type FeishuConfig struct {
	WebhookURL string
	SignSecret string
	Timeout    time.Duration
	RootCAs    *x509.CertPool
	Now        func() time.Time
}

type FeishuProvider struct {
	webhook string
	secret  string
	client  *http.Client
	now     func() time.Time
}

func NewFeishuProvider(config FeishuConfig) (*FeishuProvider, error) {
	webhook := config.WebhookURL
	if webhook == "" ||
		strings.TrimSpace(webhook) != webhook ||
		strings.ContainsAny(webhook, "\r\n\t ") {
		return nil, errors.New("notify: invalid feishu webhook")
	}
	parsed, err := url.Parse(webhook)
	if err != nil ||
		!strings.EqualFold(parsed.Scheme, "https") ||
		parsed.Hostname() == "" ||
		parsed.User != nil ||
		parsed.Fragment != "" {
		return nil, errors.New("notify: invalid feishu webhook")
	}
	timeout := config.Timeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	now := config.Now
	if now == nil {
		now = time.Now
	}
	dialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          4,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    config.RootCAs,
		},
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &FeishuProvider{
		webhook: webhook,
		secret:  config.SignSecret,
		client:  client,
		now:     now,
	}, nil
}

func (p *FeishuProvider) Send(
	ctx context.Context,
	message Message,
) error {
	payload := map[string]any{
		"msg_type": "text",
		"content": map[string]string{
			"text": message.Text,
		},
	}
	if p.secret != "" {
		timestamp := strconv.FormatInt(p.now().Unix(), 10)
		payload["timestamp"] = timestamp
		payload["sign"] = feishuSignature(timestamp, p.secret)
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return &Error{Kind: FailureTransport}
	}
	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		p.webhook,
		strings.NewReader(string(encoded)),
	)
	if err != nil {
		return &Error{Kind: FailureTransport}
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := p.client.Do(request)
	if err != nil {
		if ctx.Err() == context.Canceled {
			return context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) || isTimeoutError(err) {
			return &Error{Kind: FailureTimeout}
		}
		return &Error{Kind: FailureTransport}
	}
	defer response.Body.Close()

	if response.StatusCode == http.StatusTooManyRequests {
		return &Error{
			Kind:       FailureRateLimited,
			HTTPStatus: response.StatusCode,
			RetryAfter: parseRetryAfter(
				response.Header.Get("Retry-After"),
				p.now(),
			),
		}
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		return &Error{
			Kind:       FailureRedirect,
			HTTPStatus: response.StatusCode,
		}
	}
	if response.StatusCode >= 500 {
		return &Error{
			Kind:       FailureServer,
			HTTPStatus: response.StatusCode,
		}
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &Error{
			Kind:       FailureHTTP,
			HTTPStatus: response.StatusCode,
		}
	}
	body, readErr := io.ReadAll(
		io.LimitReader(response.Body, maxFeishuResponseBytes+1),
	)
	if readErr != nil {
		if errors.Is(readErr, context.DeadlineExceeded) ||
			isTimeoutError(readErr) {
			return &Error{Kind: FailureTimeout}
		}
		return &Error{Kind: FailureInvalidResponse}
	}
	if len(body) > maxFeishuResponseBytes {
		return &Error{Kind: FailureInvalidResponse}
	}
	var result struct {
		Code       *int `json:"code"`
		StatusCode *int `json:"StatusCode"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return &Error{Kind: FailureInvalidResponse}
	}
	code := 0
	switch {
	case result.Code != nil:
		code = *result.Code
	case result.StatusCode != nil:
		code = *result.StatusCode
	default:
		return &Error{Kind: FailureInvalidResponse}
	}
	if code != 0 {
		return &Error{
			Kind:         FailureBusiness,
			BusinessCode: code,
		}
	}
	return nil
}

func feishuSignature(timestamp, secret string) string {
	mac := hmac.New(
		sha256.New,
		[]byte(timestamp+"\n"+secret),
	)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds >= int64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		return time.Duration(seconds) * time.Second
	}
	if allASCIIDigits(value) {
		return maxRetryAfter
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	delay := when.Sub(now.UTC())
	if delay <= 0 {
		return 0
	}
	if delay > maxRetryAfter {
		return maxRetryAfter
	}
	return delay
}

func allASCIIDigits(value string) bool {
	if value == "" {
		return false
	}
	for index := 0; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return false
		}
	}
	return true
}

func isTimeoutError(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}
