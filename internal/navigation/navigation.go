package navigation

import (
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	DefaultPath = "/"
	LoginPath   = "/login"
)

var allowedQueryKeys = map[string]struct{}{
	"instance": {},
	"from":     {},
	"to":       {},
	"t":        {},
	"at":       {},
	"selected": {},
	"template": {},
	"cursor":   {},
	"view":     {},
	"q":        {},
	"status":   {},
}

var statusValues = map[string]struct{}{
	"all":           {},
	"abnormal":      {},
	"normal":        {},
	"offline":       {},
	"recovered":     {},
	"never_sampled": {},
}

type navigationContext struct {
	view     string
	event    string
	instance string
	from     string
	to       string
	at       string
	template string
	cursor   string
	sqlView  string
	query    string
	status   string
}

func EventPath(eventID, instanceID string) string {
	event := normalizeIdentifier(eventID)
	if event == "" {
		return ""
	}
	instance := ""
	if instanceID != "" {
		instance = normalizeIdentifier(instanceID)
		if instance == "" {
			return ""
		}
	}
	return navigationContext{
		view:     "diagnosis",
		event:    event,
		instance: instance,
	}.url()
}

func SafeReturnTo(raw string) string {
	context, ok := parseContext(raw, true)
	if !ok {
		return DefaultPath
	}
	return context.url()
}

func PreservePath(raw string) string {
	context, ok := parseContext(raw, false)
	if !ok {
		return DefaultPath
	}
	return context.url()
}

func LoginLocation(rawReturnTo string) string {
	safe := PreservePath(rawReturnTo)
	if safe == DefaultPath {
		return LoginPath
	}
	return LoginPath + "?returnTo=" + url.QueryEscape(safe)
}

func parseContext(raw string, strict bool) (navigationContext, bool) {
	pathname, search, ok := splitURL(raw)
	if !ok {
		return navigationContext{}, false
	}
	view, event, ok := parsePath(pathname)
	if !ok {
		return navigationContext{}, false
	}

	values, err := url.ParseQuery(search)
	if err != nil {
		return navigationContext{}, false
	}
	if strict {
		for key, list := range values {
			if _, allowed := allowedQueryKeys[key]; !allowed || len(list) != 1 {
				return navigationContext{}, false
			}
			if hasControl(list[0]) {
				return navigationContext{}, false
			}
		}
		if _, hasT := values["t"]; hasT {
			if _, hasAt := values["at"]; hasAt {
				return navigationContext{}, false
			}
		}
		if _, hasSelected := values["selected"]; hasSelected {
			if _, hasTemplate := values["template"]; hasTemplate {
				return navigationContext{}, false
			}
		}
	}

	context := navigationContext{view: view, event: event}
	one := func(key string) (string, bool, bool) {
		list, present := values[key]
		if !present {
			return "", false, true
		}
		if len(list) != 1 {
			return "", true, !strict
		}
		if hasControl(list[0]) {
			return "", true, !strict
		}
		return list[0], true, true
	}

	if rawInstance, present, valid := one("instance"); present {
		if !valid {
			return navigationContext{}, false
		}
		if instance := normalizeIdentifier(rawInstance); instance != "" {
			context.instance = instance
		} else if strict {
			return navigationContext{}, false
		}
	}

	rawFrom, hasFrom, validFrom := one("from")
	rawTo, hasTo, validTo := one("to")
	if !validFrom || !validTo {
		return navigationContext{}, false
	}
	from := ""
	to := ""
	if hasFrom {
		from = normalizeTimestamp(rawFrom)
		if from == "" && strict {
			return navigationContext{}, false
		}
	}
	if hasTo {
		to = normalizeTimestamp(rawTo)
		if to == "" && strict {
			return navigationContext{}, false
		}
	}
	if from != "" && to != "" {
		if from < to {
			context.from = from
			context.to = to
		} else if strict {
			return navigationContext{}, false
		}
	} else if from != "" && !hasTo {
		context.from = from
	} else if to != "" && !hasFrom {
		context.to = to
	}

	hasT := false
	if _, present := values["t"]; present {
		hasT = true
	}
	hasAt := false
	if _, present := values["at"]; present {
		hasAt = true
	}
	if hasT || hasAt {
		key := "t"
		if hasAt && !hasT {
			key = "at"
		}
		if hasT && hasAt {
			if strict {
				return navigationContext{}, false
			}
		} else if rawAt, _, valid := one(key); valid && rawAt != "" {
			context.at = normalizeTimestamp(rawAt)
			if context.at == "" && strict {
				return navigationContext{}, false
			}
		} else if strict {
			return navigationContext{}, false
		}
	}

	hasSelected := false
	if _, present := values["selected"]; present {
		hasSelected = true
	}
	hasTemplate := false
	if _, present := values["template"]; present {
		hasTemplate = true
	}
	if hasSelected || hasTemplate {
		key := "selected"
		if hasTemplate && !hasSelected {
			key = "template"
		}
		if hasSelected && hasTemplate {
			if strict {
				return navigationContext{}, false
			}
		} else if rawTemplate, _, valid := one(key); valid && rawTemplate != "" {
			context.template = normalizeTemplate(rawTemplate)
			if context.template == "" && strict {
				return navigationContext{}, false
			}
		} else if strict {
			return navigationContext{}, false
		}
	}

	if rawCursor, present, valid := one("cursor"); present {
		if !valid {
			return navigationContext{}, false
		}
		context.cursor = normalizeCursor(rawCursor)
		if context.cursor == "" && strict {
			return navigationContext{}, false
		}
	}
	if rawView, present, valid := one("view"); present {
		if !valid {
			return navigationContext{}, false
		}
		context.sqlView = normalizeSQLView(rawView)
		if context.sqlView == "" && strict {
			return navigationContext{}, false
		}
	}
	if rawQuery, present, valid := one("q"); present {
		if !valid {
			return navigationContext{}, false
		}
		context.query = normalizeQuery(rawQuery)
		if context.query == "" && strict {
			return navigationContext{}, false
		}
	}
	if rawStatus, present, valid := one("status"); present {
		if !valid {
			return navigationContext{}, false
		}
		context.status = normalizeStatus(rawStatus)
		if context.status == "" && strict {
			return navigationContext{}, false
		}
	}

	if view == "overview" {
		hasEventContext := context.from != "" ||
			context.to != "" ||
			context.at != "" ||
			context.template != "" ||
			context.cursor != "" ||
			context.sqlView != ""
		if hasEventContext && strict {
			return navigationContext{}, false
		}
		if hasEventContext {
			context.from = ""
			context.to = ""
			context.at = ""
			context.template = ""
			context.cursor = ""
			context.sqlView = ""
		}
	}
	return context, true
}

func (c navigationContext) url() string {
	pathname := DefaultPath
	switch c.view {
	case "diagnosis":
		if normalizeIdentifier(c.event) == "" {
			return DefaultPath
		}
		pathname = "/events/" + url.PathEscape(c.event)
	case "replay":
		if normalizeIdentifier(c.event) == "" {
			return DefaultPath
		}
		pathname = "/events/" + url.PathEscape(c.event) + "/replay"
	}

	params := make([]string, 0, 9)
	appendParam := func(key, value string) {
		if value != "" {
			params = append(params, key+"="+url.QueryEscape(value))
		}
	}
	appendParam("instance", c.instance)
	appendParam("from", c.from)
	appendParam("to", c.to)
	appendParam("t", c.at)
	appendParam("selected", c.template)
	appendParam("cursor", c.cursor)
	appendParam("view", c.sqlView)
	appendParam("q", c.query)
	appendParam("status", c.status)
	if len(params) == 0 {
		return pathname
	}
	return pathname + "?" + strings.Join(params, "&")
}

func splitURL(raw string) (string, string, bool) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", "", false
	}
	if !strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "//") {
		return "", "", false
	}
	if strings.ContainsAny(raw, "#\\") || hasControl(raw) {
		return "", "", false
	}
	pathname := raw
	search := ""
	if index := strings.IndexByte(raw, '?'); index >= 0 {
		pathname = raw[:index]
		search = raw[index+1:]
		if strings.Contains(search, "?") {
			return "", "", false
		}
	}
	return pathname, search, true
}

func parsePath(pathname string) (string, string, bool) {
	if pathname == "/" {
		return "overview", "", true
	}
	segments := strings.Split(strings.TrimPrefix(pathname, "/"), "/")
	if len(segments) < 2 || len(segments) > 3 || segments[0] != "events" {
		return "", "", false
	}
	rawEvent, err := url.PathUnescape(segments[1])
	if err != nil {
		return "", "", false
	}
	event := normalizeIdentifier(rawEvent)
	if event == "" {
		return "", "", false
	}
	if len(segments) == 2 {
		return "diagnosis", event, true
	}
	if segments[2] != "replay" {
		return "", "", false
	}
	return "replay", event, true
}

func normalizeIdentifier(value string) string {
	if value == "" || strings.TrimSpace(value) != value ||
		len(value) > 128 || strings.Contains(value, "..") {
		return ""
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		alphanumeric := (current >= 'a' && current <= 'z') ||
			(current >= 'A' && current <= 'Z') ||
			(current >= '0' && current <= '9')
		if index == 0 && !alphanumeric {
			return ""
		}
		if alphanumeric || current == '.' || current == '_' ||
			current == ':' || current == '-' {
			continue
		}
		return ""
	}
	return value
}

func normalizeTimestamp(value string) string {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.Year() < 2000 || parsed.Year() > 2100 {
		return ""
	}
	return parsed.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z07:00")
}

func normalizeTemplate(value string) string {
	raw := strings.TrimSpace(value)
	if raw == "" || hasControl(raw) {
		return ""
	}
	if strings.HasPrefix(raw, "mysql-digest:") {
		digest := strings.ToLower(strings.TrimPrefix(raw, "mysql-digest:"))
		if len(digest) == 32 && isLowerHex(digest) {
			return "mysql-digest:" + digest
		}
		return ""
	}
	for _, prefix := range []string{"active-event:", "wait-event:"} {
		if strings.HasPrefix(strings.ToLower(raw), prefix) {
			token := strings.ToLower(strings.TrimPrefix(strings.ToLower(raw), prefix))
			if validEventToken(token) {
				return prefix + token
			}
			return ""
		}
	}
	if strings.HasPrefix(raw, "sample:") {
		token := strings.TrimPrefix(raw, "sample:")
		if validSampleID(token) {
			return raw
		}
		return ""
	}
	parts := strings.Split(raw, "|")
	if len(parts) == 3 {
		scope := parts[0]
		database := parts[1]
		digest := strings.ToLower(parts[2])
		if (scope == "target_database" || scope == "other_database" || scope == "unknown") &&
			validDatabaseLabel(database) &&
			len(digest) == 32 && isLowerHex(digest) {
			return scope + "|" + database + "|" + digest
		}
	}
	return ""
}

func normalizeCursor(value string) string {
	raw := strings.TrimSpace(value)
	if raw == "" || len(raw) > 13 {
		return ""
	}
	var numeric uint64
	for index := 0; index < len(raw); index++ {
		current := raw[index]
		if current < '0' || current > '9' {
			return ""
		}
		numeric = numeric*10 + uint64(current-'0')
	}
	if numeric > 1_000_000_000_000 {
		return ""
	}
	return formatUint(numeric)
}

func normalizeQuery(value string) string {
	raw := strings.TrimSpace(value)
	if raw == "" || !utf8.ValidString(raw) || hasControl(raw) ||
		utf8.RuneCountInString(raw) > 128 {
		return ""
	}
	return raw
}

func normalizeStatus(value string) string {
	raw := strings.TrimSpace(value)
	if _, ok := statusValues[raw]; !ok {
		return ""
	}
	return raw
}

func normalizeSQLView(value string) string {
	raw := strings.TrimSpace(value)
	if raw != "current" && raw != "new" {
		return ""
	}
	return raw
}

func hasControl(value string) bool {
	for _, character := range value {
		if unicode.IsControl(character) {
			return true
		}
	}
	return false
}

func isLowerHex(value string) bool {
	for index := 0; index < len(value); index++ {
		current := value[index]
		if (current >= '0' && current <= '9') ||
			(current >= 'a' && current <= 'f') {
			continue
		}
		return false
	}
	return value != ""
}

func validEventToken(value string) bool {
	if value == "" || len(value) > 96 {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if (current >= 'a' && current <= 'z') ||
			(current >= '0' && current <= '9') ||
			current == '.' || current == '_' || current == '-' {
			continue
		}
		return false
	}
	return true
}

func validSampleID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	first := value[0]
	if !isAlphaNumeric(first) {
		return false
	}
	for index := 1; index < len(value); index++ {
		current := value[index]
		if isAlphaNumeric(current) || current == '.' || current == '_' ||
			current == ':' || current == '-' {
			continue
		}
		return false
	}
	return true
}

func validDatabaseLabel(value string) bool {
	if len(value) > 128 {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if isAlphaNumeric(current) || current == '_' || current == '-' {
			continue
		}
		return false
	}
	return true
}

func isAlphaNumeric(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		(value >= '0' && value <= '9')
}

func formatUint(value uint64) string {
	if value == 0 {
		return "0"
	}
	var buffer [20]byte
	index := len(buffer)
	for value > 0 {
		index--
		buffer[index] = byte('0' + value%10)
		value /= 10
	}
	return string(buffer[index:])
}
