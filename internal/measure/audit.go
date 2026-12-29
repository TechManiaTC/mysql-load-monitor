package measure

import (
	"encoding/json"
	"sort"
	"strings"
)

const (
	AuditPass         = "pass"
	AuditFail         = "fail"
	AuditUndetermined = "undetermined"
)

const (
	AuditSourceCollector         = "collector"
	AuditSourceGeneralLog        = "general_log"
	AuditSourcePerformanceSchema = "performance_schema"
	AuditSourceProxy             = "proxy"
)

const (
	AuditCodeAllowed            = "read_only_allowed"
	AuditCodeEmpty              = "empty_statement"
	AuditCodeInvalidStatement   = "invalid_statement"
	AuditCodeWriteForbidden     = "write_forbidden"
	AuditCodeConfigForbidden    = "config_forbidden"
	AuditCodeRemoteForbidden    = "remote_execution_forbidden"
	AuditCodeDynamicForbidden   = "dynamic_query_forbidden"
	AuditCodeUnsafeLiteral      = "unsafe_literal"
	AuditCodeNonBatchForbidden  = "per_entity_query_forbidden"
	AuditCodeNoCommands         = "no_commands_observed"
	AuditCodeEvidenceMissing    = "evidence_missing"
	AuditCodeEvidenceTruncated  = "evidence_truncated"
	AuditCodeEvidenceError      = "evidence_error"
	AuditCodeEvidenceParseError = "evidence_parse_error"
	AuditCodeAuditFailed        = "audit_failed"
)

type CollectorCommandRule struct {
	Category string   `json:"category"`
	Prefix   string   `json:"prefix,omitempty"`
	Example  string   `json:"example"`
	Tables   []string `json:"tables,omitempty"`
}

type CommandAuditVerdict struct {
	ReadOnly bool   `json:"read_only"`
	Allowed  bool   `json:"allowed"`
	Code     string `json:"code"`
	Category string `json:"category,omitempty"`
}

type RawAuditLine struct {
	Source    string `json:"source"`
	Line      string `json:"line,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
	Error     bool   `json:"error,omitempty"`
}

type AuditScaleSample struct {
	Connections int      `json:"connections"`
	Templates   int      `json:"templates"`
	Statements  []string `json:"statements"`
}

type AuditScaleSummary struct {
	Connections int `json:"connections"`
	Templates   int `json:"templates"`
	QueryCount  int `json:"query_count"`
}

type QueryAuditInput struct {
	Connections           int                `json:"connections"`
	Templates             int                `json:"templates"`
	Statements            []string           `json:"statements"`
	Evidence              []RawAuditLine     `json:"-"`
	Scales                []AuditScaleSample `json:"scales,omitempty"`
	RequireServerEvidence bool               `json:"require_server_evidence,omitempty"`
}

type QueryAuditFinding struct {
	Code     string `json:"code"`
	Category string `json:"category,omitempty"`
	Count    int    `json:"count"`
}

type QueryAuditEvidenceSummary struct {
	Source    string `json:"source"`
	Allowed   int    `json:"allowed"`
	Rejected  int    `json:"rejected"`
	Skipped   int    `json:"skipped"`
	Missing   int    `json:"missing"`
	Truncated int    `json:"truncated"`
	Errors    int    `json:"errors"`
}

type QueryAuditRecord struct {
	SchemaVersion             string                      `json:"schema_version"`
	RuleVersion               string                      `json:"rule_version"`
	Status                    string                      `json:"status"`
	Connections               int                         `json:"connections"`
	Templates                 int                         `json:"templates"`
	QueryCount                int                         `json:"query_count"`
	ScaleComparisons          int                         `json:"scale_comparisons"`
	ScaleDependentGrowth      bool                        `json:"scale_dependent_growth"`
	Scales                    []AuditScaleSummary         `json:"scales,omitempty"`
	RequiredEvidenceSatisfied bool                        `json:"required_evidence_satisfied"`
	Findings                  []QueryAuditFinding         `json:"findings"`
	Evidence                  []QueryAuditEvidenceSummary `json:"evidence"`
	SensitiveTextRetained     bool                        `json:"sensitive_text_retained"`
}

var collectorWhitelist = []CollectorCommandRule{
	{
		Category: "capability",
		Example:  "SELECT VERSION(), @@server_uuid, @@performance_schema",
	},
	{
		Category: "global_status",
		Example:  "SHOW GLOBAL STATUS LIKE 'Uptime'",
	},
	{
		Category: "global_status",
		Example:  "SHOW GLOBAL STATUS LIKE 'Com_stmt_execute'",
	},
	{
		Category: "global_status",
		Example: `SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Uptime',
  'Threads_connected',
  'Threads_running',
  'Innodb_row_lock_current_waits',
  'Connection_errors_max_connections',
  'Innodb_data_read',
  'Innodb_data_reads',
  'Innodb_data_written',
  'Innodb_data_writes',
  'Innodb_log_waits',
  'Innodb_log_write_requests',
  'Innodb_log_writes',
  'Innodb_buffer_pool_wait_free',
  'Innodb_buffer_pool_read_requests',
  'Innodb_buffer_pool_reads',
  'Innodb_data_pending_reads',
  'Innodb_data_pending_writes',
  'Innodb_os_log_pending_fsyncs',
  'Innodb_os_log_pending_writes'
)`,
	},
	{
		Category: "threads_batch",
		Example:  "SELECT THREAD_ID, THREAD_OS_ID FROM performance_schema.threads",
		Tables:   []string{"performance_schema.threads"},
	},
	{
		Category: "digest_batch",
		Example:  "SELECT DIGEST, DIGEST_TEXT, COUNT_STAR, SUM_ROWS_EXAMINED FROM performance_schema.events_statements_summary_by_digest",
		Tables:   []string{"performance_schema.events_statements_summary_by_digest"},
	},
	{
		Category: "source_batch",
		Example:  "SELECT /*loadmon_source_collector*/ EVENT_NAME, TIMER_WAIT FROM performance_schema.events_statements_history",
		Tables:   []string{"performance_schema.events_statements_history"},
	},
	{
		Category: "lock_batch",
		Example:  "SELECT requesting_trx_id, blocking_trx_id FROM information_schema.INNODB_LOCK_WAITS",
		Tables:   []string{"information_schema.innodb_lock_waits"},
	},
}

func CollectorCommandWhitelist() []CollectorCommandRule {
	result := make([]CollectorCommandRule, len(collectorWhitelist))
	copy(result, collectorWhitelist)
	return result
}

func AuditCollectorCommand(statement string) CommandAuditVerdict {
	tokens, code := lexCollectorSQL(statement)
	if code != "" {
		if code == AuditCodeEmpty {
			return CommandAuditVerdict{Code: AuditCodeEmpty}
		}
		return CommandAuditVerdict{
			ReadOnly: hasReadOnlyCommandPrefix(statement),
			Allowed:  false,
			Code:     code,
		}
	}
	if len(tokens) == 0 {
		return CommandAuditVerdict{Code: AuditCodeEmpty}
	}
	if tokens[len(tokens)-1].value == ";" {
		tokens = tokens[:len(tokens)-1]
	}
	if len(tokens) == 0 {
		return CommandAuditVerdict{Code: AuditCodeEmpty}
	}
	for _, token := range tokens {
		if token.kind == sqlTokenSymbol && token.value == ";" {
			return CommandAuditVerdict{
				ReadOnly: false,
				Allowed:  false,
				Code:     AuditCodeInvalidStatement,
			}
		}
	}

	first := tokens[0]
	if first.kind != sqlTokenWord {
		return CommandAuditVerdict{Code: AuditCodeInvalidStatement}
	}
	switch first.value {
	case "select":
		return auditSelectTokens(tokens)
	case "show":
		return auditShowTokens(tokens)
	case "set":
		return CommandAuditVerdict{Code: AuditCodeConfigForbidden}
	case "call", "execute":
		return CommandAuditVerdict{Code: AuditCodeRemoteForbidden}
	case "insert", "update", "delete", "replace", "truncate", "create",
		"drop", "alter", "grant", "revoke", "lock", "unlock", "rename",
		"flush", "reset", "start", "stop", "install", "uninstall", "load",
		"handler", "do", "prepare", "deallocate", "use":
		return CommandAuditVerdict{Code: AuditCodeWriteForbidden}
	default:
		return CommandAuditVerdict{Code: AuditCodeInvalidStatement}
	}
}

func hasReadOnlyCommandPrefix(statement string) bool {
	trimmed := strings.TrimSpace(statement)
	if strings.HasPrefix(trimmed, "/*loadmon_source_collector*/") {
		trimmed = strings.TrimSpace(trimmed[len("/*loadmon_source_collector*/"):])
	}
	fields := strings.Fields(strings.ToUpper(trimmed))
	return len(fields) > 0 && (fields[0] == "SELECT" || fields[0] == "SHOW")
}

var fixedSignalGlobalStatusVariables = map[string]struct{}{
	"uptime":                            {},
	"threads_connected":                 {},
	"threads_running":                   {},
	"innodb_row_lock_current_waits":     {},
	"connection_errors_max_connections": {},
	"innodb_data_read":                  {},
	"innodb_data_reads":                 {},
	"innodb_data_written":               {},
	"innodb_data_writes":                {},
	"innodb_log_waits":                  {},
	"innodb_log_write_requests":         {},
	"innodb_log_writes":                 {},
	"innodb_buffer_pool_wait_free":      {},
	"innodb_buffer_pool_read_requests":  {},
	"innodb_buffer_pool_reads":          {},
	"innodb_data_pending_reads":         {},
	"innodb_data_pending_writes":        {},
	"innodb_os_log_pending_fsyncs":      {},
	"innodb_os_log_pending_writes":      {},
}

var legacyFixedSignalGlobalStatusVariables = map[string]struct{}{
	"uptime":                            {},
	"threads_connected":                 {},
	"threads_running":                   {},
	"innodb_row_lock_current_waits":     {},
	"connection_errors_max_connections": {},
}

var allowedCollectorFunctions = map[string]struct{}{
	"cast":            {},
	"coalesce":        {},
	"connection_id":   {},
	"count":           {},
	"greatest":        {},
	"max":             {},
	"now":             {},
	"substring_index": {},
	"sum":             {},
	"timestampdiff":   {},
	"unix_timestamp":  {},
	"user":            {},
	"version":         {},
}

type collectorTable struct {
	schema string
	table  string
}

var fixedCollectorTables = map[collectorTable]struct{}{
	{schema: "performance_schema", table: "threads"}:                             {},
	{schema: "performance_schema", table: "events_statements_current"}:           {},
	{schema: "performance_schema", table: "events_statements_history"}:           {},
	{schema: "performance_schema", table: "events_statements_history_long"}:      {},
	{schema: "performance_schema", table: "events_statements_summary_by_digest"}: {},
	{schema: "performance_schema", table: "global_status"}:                       {},
	{schema: "performance_schema", table: "events_waits_current"}:                {},
	{schema: "performance_schema", table: "setup_consumers"}:                     {},
	{schema: "performance_schema", table: "setup_instruments"}:                   {},
	{schema: "performance_schema", table: "metadata_locks"}:                      {},
	{schema: "information_schema", table: "schemata"}:                            {},
	{schema: "information_schema", table: "innodb_trx"}:                          {},
	{schema: "information_schema", table: "innodb_lock_waits"}:                   {},
	{schema: "information_schema", table: "processlist"}:                         {},
}

var sqlKeywordsBeforeParenthesis = map[string]struct{}{
	"all":      {},
	"and":      {},
	"any":      {},
	"as":       {},
	"by":       {},
	"case":     {},
	"distinct": {},
	"else":     {},
	"exists":   {},
	"from":     {},
	"having":   {},
	"in":       {},
	"join":     {},
	"not":      {},
	"on":       {},
	"or":       {},
	"select":   {},
	"some":     {},
	"then":     {},
	"using":    {},
	"when":     {},
	"where":    {},
}

var fromSourceClauseTerminators = map[string]struct{}{
	"for":       {},
	"group":     {},
	"having":    {},
	"into":      {},
	"limit":     {},
	"lock":      {},
	"order":     {},
	"procedure": {},
	"union":     {},
	"where":     {},
}

func auditShowTokens(tokens []sqlToken) CommandAuditVerdict {
	if len(tokens) >= 3 &&
		tokens[1].kind == sqlTokenWord &&
		tokens[1].value == "global" &&
		tokens[2].kind == sqlTokenWord &&
		tokens[2].value == "variables" {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  false,
			Code:     AuditCodeConfigForbidden,
		}
	}
	if len(tokens) < 3 ||
		tokens[1].kind != sqlTokenWord ||
		tokens[1].value != "global" ||
		tokens[2].kind != sqlTokenWord ||
		tokens[2].value != "status" {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  false,
			Code:     AuditCodeInvalidStatement,
		}
	}
	if len(tokens) == 5 &&
		tokens[3].kind == sqlTokenWord &&
		tokens[3].value == "like" &&
		tokens[4].kind == sqlTokenString &&
		(strings.EqualFold(tokens[4].literal, "uptime") ||
			strings.EqualFold(tokens[4].literal, "com_stmt_execute")) {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  true,
			Code:     AuditCodeAllowed,
			Category: "global_status",
		}
	}
	if fixedSignalGlobalStatusList(tokens[3:]) {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  true,
			Code:     AuditCodeAllowed,
			Category: "global_status",
		}
	}
	return CommandAuditVerdict{
		ReadOnly: true,
		Allowed:  false,
		Code:     AuditCodeDynamicForbidden,
	}
}

func fixedSignalGlobalStatusList(tokens []sqlToken) bool {
	if len(tokens) < 8 ||
		tokens[0].kind != sqlTokenWord ||
		tokens[0].value != "where" ||
		tokens[1].kind != sqlTokenWord ||
		tokens[1].value != "variable_name" ||
		tokens[2].kind != sqlTokenWord ||
		tokens[2].value != "in" ||
		tokens[3].kind != sqlTokenSymbol ||
		tokens[3].value != "(" ||
		tokens[len(tokens)-1].kind != sqlTokenSymbol ||
		tokens[len(tokens)-1].value != ")" {
		return false
	}
	body := tokens[4 : len(tokens)-1]
	return fixedSignalGlobalStatusMembers(body, fixedSignalGlobalStatusVariables) ||
		fixedSignalGlobalStatusMembers(body, legacyFixedSignalGlobalStatusVariables)
}

func fixedSignalGlobalStatusMembers(
	body []sqlToken,
	allowed map[string]struct{},
) bool {
	seen := make(map[string]struct{}, len(allowed))
	expectedTokens := len(allowed)*2 - 1
	if len(body) != expectedTokens {
		return false
	}
	for index, token := range body {
		if index%2 == 0 {
			if token.kind != sqlTokenString {
				return false
			}
			name := strings.ToLower(token.literal)
			if _, ok := allowed[name]; !ok {
				return false
			}
			if _, duplicate := seen[name]; duplicate {
				return false
			}
			seen[name] = struct{}{}
			continue
		}
		if token.kind != sqlTokenSymbol || token.value != "," {
			return false
		}
	}
	return len(seen) == len(allowed)
}

func auditSelectTokens(tokens []sqlToken) CommandAuditVerdict {
	words := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if token.kind == sqlTokenWord {
			words = append(words, token.value)
		}
	}
	for _, forbidden := range []string{
		"insert", "update", "delete", "replace", "truncate", "create",
		"drop", "alter", "grant", "revoke", "rename", "flush", "reset",
		"start", "stop", "install", "uninstall", "load", "handler", "do",
		"prepare", "deallocate", "use",
	} {
		if containsSQLWord(words, forbidden) {
			return rejectReadOnlyAudit(AuditCodeWriteForbidden)
		}
	}
	if containsSQLWord(words, "call") || containsSQLWord(words, "execute") {
		return CommandAuditVerdict{Code: AuditCodeRemoteForbidden}
	}
	for index, token := range tokens {
		if token.kind != sqlTokenWord {
			continue
		}
		if index+1 < len(tokens) &&
			tokens[index+1].kind == sqlTokenSymbol &&
			tokens[index+1].value == ":=" {
			return rejectReadOnlyAudit(AuditCodeDynamicForbidden)
		}
		switch token.value {
		case "sleep", "benchmark", "get_lock", "release_lock", "load_file":
			if index+1 < len(tokens) &&
				tokens[index+1].kind == sqlTokenSymbol &&
				tokens[index+1].value == "(" {
				return rejectReadOnlyAudit(AuditCodeUnsafeLiteral)
			}
		}
	}
	for index := 0; index+1 < len(tokens); index++ {
		if tokens[index].kind != sqlTokenWord {
			continue
		}
		if tokens[index].value == "into" &&
			tokens[index+1].kind == sqlTokenWord &&
			(tokens[index+1].value == "outfile" ||
				tokens[index+1].value == "dumpfile") {
			return rejectReadOnlyAudit(AuditCodeUnsafeLiteral)
		}
		if tokens[index].value == "into" {
			return CommandAuditVerdict{Code: AuditCodeDynamicForbidden}
		}
		if tokens[index].value == "for" &&
			tokens[index+1].kind == sqlTokenWord &&
			tokens[index+1].value == "update" {
			return CommandAuditVerdict{Code: AuditCodeWriteForbidden}
		}
	}
	for index := 0; index+2 < len(tokens); index++ {
		if tokens[index].kind == sqlTokenWord &&
			tokens[index].value == "lock" &&
			tokens[index+1].kind == sqlTokenWord &&
			tokens[index+1].value == "in" &&
			tokens[index+2].kind == sqlTokenWord &&
			tokens[index+2].value == "share" {
			return CommandAuditVerdict{Code: AuditCodeWriteForbidden}
		}
	}
	if code := validateSelectSourcesAndFunctions(tokens); code != "" {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  false,
			Code:     code,
		}
	}
	if code := validateCollectorTables(tokens); code != "" {
		return CommandAuditVerdict{
			ReadOnly: true,
			Allowed:  false,
			Code:     code,
		}
	}
	return CommandAuditVerdict{
		ReadOnly: true,
		Allowed:  true,
		Code:     AuditCodeAllowed,
		Category: collectorCategoryFor(tokens),
	}
}

func validateSelectSourcesAndFunctions(tokens []sqlToken) string {
	depth := 0
	fromActive := make(map[int]bool)
	for index, token := range tokens {
		if token.kind == sqlTokenSymbol {
			switch token.value {
			case "(":
				depth++
			case ")":
				if depth == 0 {
					return AuditCodeInvalidStatement
				}
				delete(fromActive, depth)
				depth--
			case ",":
				if fromActive[depth] {
					return AuditCodeDynamicForbidden
				}
			}
			continue
		}
		nextIsOpen := index+1 < len(tokens) &&
			tokens[index+1].kind == sqlTokenSymbol &&
			tokens[index+1].value == "("
		if token.kind == sqlTokenString {
			if token.doubleQuoted && nextIsOpen {
				return AuditCodeDynamicForbidden
			}
			continue
		}
		if token.kind != sqlTokenWord {
			continue
		}
		if nextIsOpen {
			if index > 0 &&
				tokens[index-1].kind == sqlTokenSymbol &&
				tokens[index-1].value == "." {
				return AuditCodeDynamicForbidden
			}
			if _, allowed := allowedCollectorFunctions[token.value]; !allowed {
				if _, keyword := sqlKeywordsBeforeParenthesis[token.value]; !keyword {
					return AuditCodeDynamicForbidden
				}
			}
		}
		switch token.value {
		case "straight_join":
			return AuditCodeDynamicForbidden
		case "from":
			if nextIsOpen {
				return AuditCodeDynamicForbidden
			}
			fromActive[depth] = true
		case "join":
			if nextIsOpen {
				return AuditCodeDynamicForbidden
			}
		default:
			if _, endsSource := fromSourceClauseTerminators[token.value]; endsSource {
				delete(fromActive, depth)
			}
		}
	}
	return ""
}

func rejectReadOnlyAudit(code string) CommandAuditVerdict {
	return CommandAuditVerdict{ReadOnly: true, Allowed: false, Code: code}
}

func containsSQLWord(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func validateCollectorTables(tokens []sqlToken) string {
	for index := 0; index < len(tokens); index++ {
		token := tokens[index]
		if token.kind != sqlTokenWord ||
			(token.value != "from" && token.value != "join") {
			continue
		}
		next := index + 1
		if next >= len(tokens) {
			return AuditCodeInvalidStatement
		}
		if tokens[next].kind == sqlTokenSymbol && tokens[next].value == "(" {
			return AuditCodeDynamicForbidden
		}
		if tokens[next].kind != sqlTokenWord {
			return AuditCodeDynamicForbidden
		}
		if tokens[next].value == "dual" {
			continue
		}
		if next+2 >= len(tokens) ||
			tokens[next+1].kind != sqlTokenSymbol ||
			tokens[next+1].value != "." ||
			tokens[next+2].kind != sqlTokenWord {
			return AuditCodeDynamicForbidden
		}
		schema := tokens[next].value
		table := tokens[next+2].value
		if _, allowed := fixedCollectorTables[collectorTable{
			schema: schema,
			table:  table,
		}]; !allowed {
			return AuditCodeDynamicForbidden
		}
		index = next + 2
	}
	return ""
}

func collectorCategoryFor(tokens []sqlToken) string {
	if len(tokens) >= 3 &&
		tokens[0].kind == sqlTokenWord &&
		tokens[0].value == "show" &&
		tokens[1].value == "global" &&
		tokens[2].value == "status" {
		return "global_status"
	}
	joined := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if token.kind == sqlTokenWord {
			joined = append(joined, token.value)
		}
	}
	text := " " + strings.Join(joined, " ") + " "
	switch {
	case strings.Contains(text, " threads "):
		return "threads_batch"
	case strings.Contains(text, " events_statements_summary_by_digest "):
		return "digest_batch"
	case strings.Contains(text, " events_statements_history"):
		return "source_batch"
	case strings.Contains(text, " innodb_lock_waits "):
		return "lock_batch"
	case strings.Contains(text, " global_status "):
		return "global_status"
	default:
		return "capability"
	}
}

func AuditQueryBatch(input QueryAuditInput) (QueryAuditRecord, error) {
	record := QueryAuditRecord{
		SchemaVersion:         SchemaVersion,
		RuleVersion:           RuleVersion,
		Status:                AuditPass,
		Connections:           nonNegative(input.Connections),
		Templates:             nonNegative(input.Templates),
		QueryCount:            len(input.Statements),
		Findings:              []QueryAuditFinding{},
		Evidence:              []QueryAuditEvidenceSummary{},
		Scales:                []AuditScaleSummary{},
		SensitiveTextRetained: false,
	}
	findings := newAuditFindingSet()
	if len(input.Scales) > 0 {
		record.QueryCount = len(input.Scales[0].Statements)
		record.Scales = make([]AuditScaleSummary, len(input.Scales))
		for index, scale := range input.Scales {
			record.Scales[index] = AuditScaleSummary{
				Connections: nonNegative(scale.Connections),
				Templates:   nonNegative(scale.Templates),
				QueryCount:  len(scale.Statements),
			}
		}
	}
	commandsObserved := 0
	if len(input.Scales) == 0 {
		count, rejected := auditStatementList(input.Statements, findings)
		commandsObserved += count
		if rejected {
			record.Status = AuditFail
		}
	} else {
		for _, scale := range input.Scales {
			count, rejected := auditStatementList(scale.Statements, findings)
			commandsObserved += count
			if rejected {
				record.Status = AuditFail
			}
		}
		record.ScaleComparisons = len(input.Scales) - 1
		record.ScaleDependentGrowth = detectScaleGrowth(input.Scales)
		if record.ScaleDependentGrowth {
			findings.add(AuditCodeNonBatchForbidden, "")
			record.Status = AuditFail
		}
	}

	evidenceSummaries := map[string]*QueryAuditEvidenceSummary{}
	evidenceHealthy := true
	hasServerEvidence := false
	for _, evidence := range input.Evidence {
		source := normalizedAuditSource(evidence.Source)
		summary := evidenceSummaries[source]
		if summary == nil {
			summary = &QueryAuditEvidenceSummary{Source: source}
			evidenceSummaries[source] = summary
		}
		if evidence.Error {
			summary.Errors++
			evidenceHealthy = false
			findings.add(AuditCodeEvidenceError, "")
			continue
		}
		if evidence.Truncated {
			summary.Truncated++
			evidenceHealthy = false
			findings.add(AuditCodeEvidenceTruncated, "")
			continue
		}
		query, state := extractAuditEvidenceSQL(source, evidence.Line)
		switch state {
		case auditEvidenceSkipped:
			summary.Skipped++
			continue
		case auditEvidenceTruncated:
			summary.Truncated++
			evidenceHealthy = false
			findings.add(AuditCodeEvidenceTruncated, "")
			continue
		case auditEvidenceMissing:
			summary.Missing++
			evidenceHealthy = false
			findings.add(AuditCodeEvidenceMissing, "")
			continue
		case auditEvidenceMalformed:
			summary.Errors++
			evidenceHealthy = false
			findings.add(AuditCodeEvidenceParseError, "")
			continue
		}
		if source == AuditSourceGeneralLog ||
			source == AuditSourcePerformanceSchema {
			hasServerEvidence = true
		}
		commandsObserved++
		verdict := AuditCollectorCommand(query)
		if verdict.Allowed && verdict.ReadOnly {
			summary.Allowed++
			continue
		}
		summary.Rejected++
		record.Status = AuditFail
		findings.add(verdict.Code, verdict.Category)
	}

	record.RequiredEvidenceSatisfied =
		!input.RequireServerEvidence || (hasServerEvidence && evidenceHealthy)
	if input.RequireServerEvidence && !hasServerEvidence {
		evidenceHealthy = false
		findings.add(AuditCodeEvidenceMissing, "")
	}

	if commandsObserved == 0 && record.Status != AuditFail {
		findings.add(AuditCodeNoCommands, "")
	}
	if record.Status != AuditFail &&
		(!evidenceHealthy || commandsObserved == 0) {
		record.Status = AuditUndetermined
	}

	record.Findings = findings.values()
	for _, summary := range evidenceSummaries {
		record.Evidence = append(record.Evidence, *summary)
	}
	sortEvidence(record.Evidence)
	return record, nil
}

func auditStatementList(
	statements []string,
	findings *auditFindingSet,
) (int, bool) {
	rejected := false
	for _, statement := range statements {
		verdict := AuditCollectorCommand(statement)
		if verdict.Allowed && verdict.ReadOnly {
			continue
		}
		rejected = true
		findings.add(verdict.Code, verdict.Category)
	}
	return len(statements), rejected
}

func detectScaleGrowth(scales []AuditScaleSample) bool {
	if len(scales) < 2 {
		return false
	}
	ordered := append([]AuditScaleSample(nil), scales...)
	sort.SliceStable(ordered, func(left, right int) bool {
		leftEntities := nonNegative(ordered[left].Connections) +
			nonNegative(ordered[left].Templates)
		rightEntities := nonNegative(ordered[right].Connections) +
			nonNegative(ordered[right].Templates)
		if leftEntities != rightEntities {
			return leftEntities < rightEntities
		}
		if ordered[left].Connections != ordered[right].Connections {
			return ordered[left].Connections < ordered[right].Connections
		}
		return ordered[left].Templates < ordered[right].Templates
	})
	base := len(ordered[0].Statements)
	for _, scale := range ordered[1:] {
		if len(scale.Statements) > base {
			return true
		}
	}
	return false
}

type auditFindingSet struct {
	items map[string]*QueryAuditFinding
}

func newAuditFindingSet() *auditFindingSet {
	return &auditFindingSet{items: make(map[string]*QueryAuditFinding)}
}

func (s *auditFindingSet) add(code, category string) {
	if code == "" {
		code = AuditCodeInvalidStatement
	}
	item := s.items[code]
	if item == nil {
		item = &QueryAuditFinding{Code: code, Category: category}
		s.items[code] = item
	}
	item.Count++
}

func (s *auditFindingSet) values() []QueryAuditFinding {
	result := make([]QueryAuditFinding, 0, len(s.items))
	for _, item := range s.items {
		result = append(result, *item)
	}
	sortFindings(result)
	return result
}

func EncodeAuditJSON(value QueryAuditRecord) (string, error) {
	clean := value
	clean.Findings = append([]QueryAuditFinding(nil), value.Findings...)
	clean.Evidence = append([]QueryAuditEvidenceSummary(nil), value.Evidence...)
	clean.Scales = append([]AuditScaleSummary(nil), value.Scales...)
	data, err := json.MarshalIndent(clean, "", "  ")
	if err != nil {
		return "", err
	}
	return string(data) + "\n", nil
}

func sortFindings(values []QueryAuditFinding) {
	sort.Slice(values, func(left, right int) bool {
		return values[left].Code < values[right].Code
	})
}

func sortEvidence(values []QueryAuditEvidenceSummary) {
	sort.Slice(values, func(left, right int) bool {
		return values[left].Source < values[right].Source
	})
}

func normalizedAuditSource(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case AuditSourceGeneralLog:
		return AuditSourceGeneralLog
	case AuditSourcePerformanceSchema:
		return AuditSourcePerformanceSchema
	case AuditSourceProxy:
		return AuditSourceProxy
	default:
		return AuditSourceCollector
	}
}

func nonNegative(value int) int {
	if value < 0 {
		return 0
	}
	return value
}
