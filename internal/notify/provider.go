package notify

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	FailureRateLimited     = "rate_limited"
	FailureTimeout         = "timeout"
	FailureServer          = "server_error"
	FailureBusiness        = "business_error"
	FailureHTTP            = "http_error"
	FailureRedirect        = "redirect_rejected"
	FailureInvalidResponse = "invalid_response"
	FailureTransport       = "transport_error"
)

const maxRetryAfter = 30 * 24 * time.Hour

type Message struct {
	EventID string
	Kind    string
	Text    string
}

type Provider interface {
	Send(ctx context.Context, message Message) error
}

type Error struct {
	Kind         string
	HTTPStatus   int
	BusinessCode int
	RetryAfter   time.Duration
}

func (e *Error) Error() string {
	if e == nil {
		return "provider_error"
	}
	return e.Code()
}

func (e *Error) Code() string {
	if e == nil {
		return "provider_error"
	}
	switch e.Kind {
	case FailureRateLimited:
		return "rate_limited"
	case FailureTimeout:
		return "timeout"
	case FailureServer:
		return "server_error"
	case FailureBusiness:
		if e.BusinessCode > 0 {
			return fmt.Sprintf("feishu_business_%d", e.BusinessCode)
		}
		return "feishu_business_error"
	case FailureHTTP:
		if e.HTTPStatus > 0 {
			return fmt.Sprintf("http_%d", e.HTTPStatus)
		}
		return "http_error"
	case FailureRedirect:
		return "redirect_rejected"
	case FailureInvalidResponse:
		return "invalid_response"
	case FailureTransport:
		return "transport_error"
	default:
		return "provider_error"
	}
}

func ErrorCode(err error) string {
	var deliveryError *Error
	if errors.As(err, &deliveryError) {
		return safeNotificationCode(deliveryError.Code())
	}
	return "provider_error"
}

func RetryAfter(err error) time.Duration {
	var deliveryError *Error
	if errors.As(err, &deliveryError) && deliveryError.RetryAfter > 0 {
		return deliveryError.RetryAfter
	}
	return 0
}

func safeNotificationCode(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" || len(value) > 64 {
		return "provider_error"
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		allowed := (current >= 'a' && current <= 'z') ||
			(current >= '0' && current <= '9') ||
			current == '_' || current == '-' || current == ':'
		if !allowed {
			return "provider_error"
		}
	}
	return value
}
