package measure

import "strings"

type sqlTokenKind uint8

const (
	sqlTokenWord sqlTokenKind = iota
	sqlTokenString
	sqlTokenNumber
	sqlTokenPlaceholder
	sqlTokenSymbol
)

type sqlToken struct {
	kind         sqlTokenKind
	value        string
	literal      string
	doubleQuoted bool
}

func lexCollectorSQL(statement string) ([]sqlToken, string) {
	if strings.TrimSpace(statement) == "" {
		return nil, AuditCodeEmpty
	}
	tokens := make([]sqlToken, 0, 32)
	for index := 0; index < len(statement); {
		value := statement[index]
		switch {
		case isSQLSpace(value):
			index++
		case value == '/':
			if index+1 >= len(statement) || statement[index+1] != '*' {
				tokens = append(tokens, sqlToken{kind: sqlTokenSymbol, value: "/"})
				index++
				continue
			}
			end := strings.Index(statement[index+2:], "*/")
			if end < 0 {
				return nil, AuditCodeInvalidStatement
			}
			comment := statement[index+2 : index+2+end]
			if comment != "loadmon_source_collector" {
				return nil, AuditCodeDynamicForbidden
			}
			index += end + 4
		case value == '-' && index+1 < len(statement) && statement[index+1] == '-':
			return nil, AuditCodeDynamicForbidden
		case value == '#':
			return nil, AuditCodeDynamicForbidden
		case value == '\'' || value == '"':
			next, literal, ok := scanSQLQuoted(statement, index, value)
			if !ok {
				return nil, AuditCodeInvalidStatement
			}
			tokens = append(tokens, sqlToken{
				kind:         sqlTokenString,
				value:        "string",
				literal:      literal,
				doubleQuoted: value == '"',
			})
			index = next
		case value == '`':
			next, ok := scanSQLBacktick(statement, index)
			if !ok {
				return nil, AuditCodeInvalidStatement
			}
			identifier := strings.ToLower(statement[index+1 : next-1])
			if identifier == "" {
				return nil, AuditCodeInvalidStatement
			}
			tokens = append(tokens, sqlToken{kind: sqlTokenWord, value: identifier})
			index = next
		case value == '@':
			start := index
			index++
			if index < len(statement) && statement[index] == '@' {
				index++
			}
			wordStart := index
			for index < len(statement) && isSQLWordPart(statement[index]) {
				index++
			}
			if wordStart == index {
				return nil, AuditCodeInvalidStatement
			}
			tokens = append(tokens, sqlToken{
				kind:  sqlTokenWord,
				value: strings.ToLower(statement[start:index]),
			})
		case isSQLWordStart(value):
			start := index
			index++
			for index < len(statement) && isSQLWordPart(statement[index]) {
				index++
			}
			tokens = append(tokens, sqlToken{
				kind:  sqlTokenWord,
				value: strings.ToLower(statement[start:index]),
			})
		case value >= '0' && value <= '9':
			index++
			for index < len(statement) &&
				(isSQLWordPart(statement[index]) || statement[index] == '.') {
				index++
			}
			tokens = append(tokens, sqlToken{kind: sqlTokenNumber, value: "0"})
		case value == '?':
			tokens = append(tokens, sqlToken{kind: sqlTokenPlaceholder, value: "?"})
			index++
		default:
			if value >= 0x80 || value < 0x20 {
				return nil, AuditCodeInvalidStatement
			}
			next := index + 1
			if next < len(statement) {
				pair := statement[index : index+2]
				switch pair {
				case "<=", ">=", "<>", "!=", ":=", "->", "&&", "||":
					tokens = append(tokens, sqlToken{kind: sqlTokenSymbol, value: pair})
					index += 2
					continue
				case "<=>":
					if index+3 <= len(statement) {
						tokens = append(tokens, sqlToken{kind: sqlTokenSymbol, value: "<=>"})
						index += 3
						continue
					}
				}
			}
			switch value {
			case '(', ')', ',', '.', '*', '+', '-', '/', '%', '=', '<', '>',
				'!', '|', '&', '^', '~', ';':
				tokens = append(tokens, sqlToken{kind: sqlTokenSymbol, value: string(value)})
				index++
			default:
				return nil, AuditCodeInvalidStatement
			}
		}
	}
	return tokens, ""
}

func scanSQLQuoted(statement string, start int, quote byte) (int, string, bool) {
	for index := start + 1; index < len(statement); index++ {
		value := statement[index]
		if value == 0 {
			return 0, "", false
		}
		if value == '\\' {
			index++
			if index >= len(statement) {
				return 0, "", false
			}
			continue
		}
		if value != quote {
			continue
		}
		if index+1 < len(statement) && statement[index+1] == quote {
			index++
			continue
		}
		return index + 1, statement[start+1 : index], true
	}
	return 0, "", false
}

func scanSQLBacktick(statement string, start int) (int, bool) {
	for index := start + 1; index < len(statement); index++ {
		if statement[index] != '`' {
			continue
		}
		if index+1 < len(statement) && statement[index+1] == '`' {
			index++
			continue
		}
		return index + 1, true
	}
	return 0, false
}

func isSQLSpace(value byte) bool {
	switch value {
	case ' ', '\t', '\r', '\n', '\f':
		return true
	default:
		return false
	}
}

func isSQLWordStart(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		value == '_'
}

func isSQLWordPart(value byte) bool {
	return isSQLWordStart(value) || (value >= '0' && value <= '9') || value == '$'
}

type auditEvidenceState uint8

const (
	auditEvidenceQuery auditEvidenceState = iota
	auditEvidenceSkipped
	auditEvidenceMissing
	auditEvidenceTruncated
	auditEvidenceMalformed
)

func extractAuditEvidenceSQL(
	source string,
	line string,
) (string, auditEvidenceState) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return "", auditEvidenceMissing
	}
	query := ""
	switch source {
	case AuditSourceGeneralLog:
		if looksLikeSQLStatement(trimmed) {
			query = trimmed
			break
		}
		lower := strings.ToLower(trimmed)
		if index := strings.Index(lower, " query "); index >= 0 {
			query = strings.TrimSpace(trimmed[index+len(" query "):])
		} else if isNonQueryGeneralLogLine(" " + lower + " ") {
			return "", auditEvidenceSkipped
		} else {
			return "", auditEvidenceMalformed
		}
	case AuditSourceProxy:
		lower := strings.ToLower(trimmed)
		index := strings.LastIndex(lower, " query=")
		if index < 0 {
			return "", auditEvidenceMalformed
		}
		start := index + len(" query=")
		if start > len(trimmed) {
			return "", auditEvidenceMalformed
		}
		query = strings.TrimSpace(trimmed[start:])
	case AuditSourcePerformanceSchema:
		if strings.HasSuffix(trimmed, "...") {
			return "", auditEvidenceTruncated
		}
		if !looksLikeSQLStatement(trimmed) {
			return "", auditEvidenceMalformed
		}
		query = trimmed
	default:
		if !looksLikeSQLStatement(trimmed) {
			return "", auditEvidenceMalformed
		}
		query = trimmed
	}
	if strings.HasSuffix(query, "...") {
		return "", auditEvidenceTruncated
	}
	if query == "" {
		return "", auditEvidenceMalformed
	}
	return query, auditEvidenceQuery
}

func looksLikeSQLStatement(value string) bool {
	tokens, code := lexCollectorSQL(value)
	if code != "" || len(tokens) == 0 || tokens[0].kind != sqlTokenWord {
		return false
	}
	switch tokens[0].value {
	case "select", "insert", "update", "delete", "replace", "truncate",
		"create", "drop", "alter", "grant", "revoke", "set", "call",
		"execute", "lock", "unlock", "rename", "flush", "reset",
		"start", "stop", "install", "uninstall", "load", "handler",
		"do", "prepare", "deallocate", "use", "show":
		return true
	default:
		return false
	}
}

func isNonQueryGeneralLogLine(paddedLower string) bool {
	for _, command := range []string{
		" connect ",
		" quit ",
		" init db ",
		" prepare ",
		" close stmt ",
		" reset stmt ",
		" shutdown ",
	} {
		if strings.Contains(paddedLower, command) {
			return true
		}
	}
	return false
}
