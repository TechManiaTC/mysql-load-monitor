package privacy

import "strings"

const (
	digestTemplatePrefix = "mysql-digest:"
	activeTemplatePrefix = "active-event:"
	waitTemplatePrefix   = "wait-event:"
)

func StatementTemplate(digest, eventName string) string {
	if normalized, ok := normalizeDigest(digest); ok {
		return digestTemplatePrefix + normalized
	}
	if normalized, ok := normalizeEvent(eventName, "statement/"); ok {
		return activeTemplatePrefix + normalized
	}
	return activeTemplatePrefix + "unknown"
}

func WaitEventTemplate(eventName string) string {
	if normalized, ok := normalizeEvent(eventName, "wait/"); ok {
		return waitTemplatePrefix + normalized
	}
	return waitTemplatePrefix + "unknown"
}

func ValidTemplate(value string) bool {
	switch {
	case strings.HasPrefix(value, digestTemplatePrefix):
		_, ok := normalizeDigest(strings.TrimPrefix(value, digestTemplatePrefix))
		return ok && strings.ToLower(value) == value
	case strings.HasPrefix(value, activeTemplatePrefix):
		return validNormalizedToken(strings.TrimPrefix(value, activeTemplatePrefix))
	case strings.HasPrefix(value, waitTemplatePrefix):
		return validNormalizedToken(strings.TrimPrefix(value, waitTemplatePrefix))
	default:
		return false
	}
}

func normalizeDigest(value string) (string, bool) {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != 32 {
		return "", false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'f') || (r >= '0' && r <= '9') {
			continue
		}
		return "", false
	}
	return value, true
}

func normalizeEvent(value, requiredPrefix string) (string, bool) {
	value = strings.ToLower(strings.TrimSpace(value))
	if !strings.HasPrefix(value, requiredPrefix) {
		return "", false
	}
	var builder strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z',
			r >= '0' && r <= '9',
			r == '.', r == '_', r == '-':
			builder.WriteRune(r)
		case r == '/', r == ':':
			builder.WriteByte('_')
		default:
			return "", false
		}
	}
	normalized := builder.String()
	if !validNormalizedToken(normalized) {
		return "", false
	}
	return normalized, true
}

func validNormalizedToken(value string) bool {
	if value == "" || len(value) > 96 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}
