package privacy

import (
	"strings"

	"mysql-load-monitor/internal/model"
)

const maxSafeDigestTextBytes = 1024

func SanitizeDigestText(
	raw string,
	maxDigestLength uint64,
) (string, model.DigestTemplateStatus) {
	if strings.TrimSpace(raw) == "" {
		return "", model.DigestTemplateMissing
	}
	limit := uint64(maxSafeDigestTextBytes)
	if maxDigestLength > 0 && maxDigestLength < limit {
		limit = maxDigestLength
	}
	if strings.Contains(raw, "...") ||
		uint64(len(raw)) >= limit {
		return "", model.DigestTemplateTruncated
	}
	text := strings.TrimSpace(raw)
	if strings.Contains(text, "/*") ||
		strings.Contains(text, "*/") ||
		strings.Contains(text, "--") ||
		strings.Contains(text, "#") {
		return "", model.DigestTemplateUnsafe
	}
	if text == "" || !isASCIILetter(text[0]) {
		return "", model.DigestTemplateUnsafe
	}
	for index := 0; index < len(text); index++ {
		if !isSafeDigestTextByte(text[index]) {
			return "", model.DigestTemplateUnsafe
		}
	}
	return text, model.DigestTemplateAvailable
}

func isSafeDigestTextByte(value byte) bool {
	if isASCIILetter(value) || (value >= '0' && value <= '9') {
		return true
	}
	switch value {
	case ' ', '_', '?', '.', ',', '(', ')', '=', '<', '>', '!', '+', '-', '*', '/', '%', ':':
		return true
	default:
		return false
	}
}

func isASCIILetter(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z')
}

func NormalizeMySQLDigest(raw string) (string, bool) {
	if len(raw) != 32 {
		return "", false
	}
	output := make([]byte, len(raw))
	for index := 0; index < len(raw); index++ {
		value := raw[index]
		switch {
		case value >= '0' && value <= '9':
			output[index] = value
		case value >= 'a' && value <= 'f':
			output[index] = value
		case value >= 'A' && value <= 'F':
			output[index] = value + ('a' - 'A')
		default:
			return "", false
		}
	}
	return string(output), true
}

func ValidServerUUID(value string) bool {
	if value == "" || len(value) > 128 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func SafeDatabaseLabel(value string) (string, bool) {
	if value == "" || len(value) > 64 || strings.TrimSpace(value) != value {
		return "", false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '-' || r == '$' {
			continue
		}
		return "", false
	}
	return value, true
}
