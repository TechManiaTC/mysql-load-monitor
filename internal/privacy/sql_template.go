package privacy

import (
	"strings"

	"mysql-load-monitor/internal/model"
)

func NormalizeSQLText(
	raw string,
	maxSQLTextLength uint64,
) (string, model.DigestTemplateStatus) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", model.DigestTemplateMissing
	}
	if (maxSQLTextLength > 0 && uint64(len(raw)) > maxSQLTextLength) ||
		strings.HasSuffix(trimmed, "...") {
		return "", model.DigestTemplateTruncated
	}
	tokens, status := tokenizeSQLTemplate(raw)
	if status != model.DigestTemplateAvailable {
		return "", status
	}
	if len(tokens) == 0 {
		return "", model.DigestTemplateMissing
	}
	text := strings.Join(tokens, " ")
	if len(text) >= maxSafeDigestTextBytes {
		return "", model.DigestTemplateTruncated
	}
	if !isASCIILetter(text[0]) {
		return "", model.DigestTemplateUnsafe
	}
	return text, model.DigestTemplateAvailable
}

func tokenizeSQLTemplate(raw string) ([]string, model.DigestTemplateStatus) {
	tokens := make([]string, 0, 16)
	size := 0
	appendToken := func(token string) bool {
		added := len(token)
		if len(tokens) > 0 {
			added++
		}
		if size+added >= maxSafeDigestTextBytes {
			return false
		}
		tokens = append(tokens, token)
		size += added
		return true
	}

	for index := 0; index < len(raw); {
		value := raw[index]
		if isSQLSpace(value) {
			index++
			continue
		}
		if value == '#' {
			index = skipSQLLineComment(raw, index+1)
			continue
		}
		if value == '-' && index+1 < len(raw) && raw[index+1] == '-' &&
			(index+2 == len(raw) || raw[index+2] <= 0x20) {
			index = skipSQLLineComment(raw, index+2)
			continue
		}
		if value == '/' && index+1 < len(raw) && raw[index+1] == '*' {
			next, ok := skipSQLBlockComment(raw, index+2)
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			index = next
			continue
		}
		if value == '\'' || value == '"' {
			next, ok := consumeSQLString(raw, index, value)
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			if !appendToken("?") {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if (value == 'b' || value == 'B' || value == 'x' || value == 'X') &&
			index+1 < len(raw) && (raw[index+1] == '\'' || raw[index+1] == '"') {
			next, ok := consumeSQLString(raw, index+1, raw[index+1])
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			if !appendToken("?") {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if value == '`' {
			next, identifier, ok := consumeQuotedSQLIdentifier(raw, index)
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			if !appendToken(identifier) {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if value == '@' {
			next, ok := consumeSQLVariable(raw, index)
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			if !appendToken("?") {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if value == ':' && index+1 < len(raw) && isSQLVariablePart(raw[index+1]) {
			next := index + 2
			for next < len(raw) && isSQLVariablePart(raw[next]) {
				next++
			}
			if !appendToken("?") {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if isASCIIDigit(value) ||
			(value == '.' && index+1 < len(raw) && isASCIIDigit(raw[index+1])) {
			next, ok := consumeSQLNumber(raw, index)
			if !ok {
				return nil, model.DigestTemplateUnsafe
			}
			if !appendToken("?") {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if isSQLWordStart(value) {
			next := index + 1
			for next < len(raw) && isSQLWordPart(raw[next]) {
				next++
			}
			if next < len(raw) && raw[next] == '$' {
				return nil, model.DigestTemplateUnsafe
			}
			token := canonicalSQLWord(raw[index:next])
			if !appendToken(token) {
				return nil, model.DigestTemplateTruncated
			}
			index = next
			continue
		}
		if value == ';' {
			index++
			continue
		}
		if isSafeDigestTextByte(value) {
			if !appendToken(string(value)) {
				return nil, model.DigestTemplateTruncated
			}
			index++
			continue
		}
		return nil, model.DigestTemplateUnsafe
	}
	return tokens, model.DigestTemplateAvailable
}

func consumeSQLString(raw string, start int, quote byte) (int, bool) {
	for index := start + 1; index < len(raw); index++ {
		value := raw[index]
		if value == '\\' {
			if index+1 >= len(raw) {
				return 0, false
			}
			index++
			continue
		}
		if value != quote {
			continue
		}
		if index+1 < len(raw) && raw[index+1] == quote {
			index++
			continue
		}
		return index + 1, true
	}
	return 0, false
}

func consumeQuotedSQLIdentifier(raw string, start int) (int, string, bool) {
	for index := start + 1; index < len(raw); index++ {
		if raw[index] != '`' {
			continue
		}
		identifier := raw[start+1 : index]
		if !validSQLTemplateIdentifier(identifier) {
			return 0, "", false
		}
		return index + 1, identifier, true
	}
	return 0, "", false
}

func validSQLTemplateIdentifier(value string) bool {
	if value == "" || len(value) > 128 || !isSQLWordStart(value[0]) {
		return false
	}
	for index := 1; index < len(value); index++ {
		if !isSQLWordPart(value[index]) && value[index] != '-' {
			return false
		}
	}
	return true
}

func consumeSQLVariable(raw string, start int) (int, bool) {
	index := start + 1
	if index < len(raw) && raw[index] == '@' {
		index++
	}
	if index >= len(raw) || !isSQLVariableStart(raw[index]) {
		return 0, false
	}
	index++
	for index < len(raw) && isSQLVariablePart(raw[index]) {
		index++
	}
	return index, true
}

func consumeSQLNumber(raw string, start int) (int, bool) {
	index := start
	if raw[index] == '0' && index+1 < len(raw) &&
		(raw[index+1] == 'x' || raw[index+1] == 'X' ||
			raw[index+1] == 'b' || raw[index+1] == 'B') {
		base := raw[index+1]
		index += 2
		digits := index
		for index < len(raw) && isSQLBaseDigit(raw[index], base) {
			index++
		}
		if index == digits {
			return 0, false
		}
		return index, true
	}
	for index < len(raw) && isASCIIDigit(raw[index]) {
		index++
	}
	if index < len(raw) && raw[index] == '.' {
		index++
		for index < len(raw) && isASCIIDigit(raw[index]) {
			index++
		}
	}
	if index < len(raw) && (raw[index] == 'e' || raw[index] == 'E') {
		exponent := index + 1
		if exponent < len(raw) && (raw[exponent] == '+' || raw[exponent] == '-') {
			exponent++
		}
		digits := exponent
		for exponent < len(raw) && isASCIIDigit(raw[exponent]) {
			exponent++
		}
		if exponent > digits {
			index = exponent
		}
	}
	return index, true
}

func skipSQLLineComment(raw string, start int) int {
	index := start
	for index < len(raw) && raw[index] != '\n' && raw[index] != '\r' {
		index++
	}
	return index
}

func skipSQLBlockComment(raw string, start int) (int, bool) {
	for index := start; index+1 < len(raw); index++ {
		if raw[index] == '*' && raw[index+1] == '/' {
			return index + 2, true
		}
	}
	return 0, false
}

func canonicalSQLWord(value string) string {
	upper := strings.ToUpper(value)
	if _, ok := sqlTemplateKeywords[upper]; ok {
		return upper
	}
	return value
}

func isSQLSpace(value byte) bool {
	switch value {
	case ' ', '\t', '\n', '\r', '\f', '\v':
		return true
	default:
		return false
	}
}

func isASCIIDigit(value byte) bool {
	return value >= '0' && value <= '9'
}

func isSQLWordStart(value byte) bool {
	return isASCIILetter(value) || value == '_'
}

func isSQLWordPart(value byte) bool {
	return isSQLWordStart(value) || isASCIIDigit(value)
}

func isSQLVariableStart(value byte) bool {
	return isSQLWordStart(value) || isASCIIDigit(value)
}

func isSQLVariablePart(value byte) bool {
	return isSQLVariableStart(value) || value == '.' || value == '$'
}

func isSQLBaseDigit(value byte, base byte) bool {
	if base == 'b' || base == 'B' {
		return value == '0' || value == '1'
	}
	return isASCIIDigit(value) ||
		(value >= 'a' && value <= 'f') ||
		(value >= 'A' && value <= 'F')
}

var sqlTemplateKeywords = map[string]struct{}{
	"ADD": {}, "ALTER": {}, "AND": {}, "AS": {}, "ASC": {}, "BETWEEN": {},
	"BY": {}, "CASE": {}, "CREATE": {}, "CROSS": {}, "DELETE": {}, "DESC": {},
	"DISTINCT": {}, "DROP": {}, "ELSE": {}, "END": {}, "EXISTS": {}, "FOR": {},
	"FROM": {}, "FULL": {}, "GROUP": {}, "HAVING": {}, "IN": {}, "INDEX": {},
	"INNER": {}, "INSERT": {}, "INTO": {}, "IS": {}, "JOIN": {}, "KEY": {},
	"LEFT": {}, "LIKE": {}, "LIMIT": {}, "LOCK": {}, "NOT": {}, "NULL": {},
	"ON": {}, "OR": {}, "ORDER": {}, "OUTER": {}, "REPLACE": {}, "RIGHT": {},
	"SELECT": {}, "SET": {}, "SHOW": {}, "TABLE": {}, "THEN": {}, "UNION": {},
	"UPDATE": {}, "USING": {}, "VALUES": {}, "WHEN": {}, "WHERE": {},
}
