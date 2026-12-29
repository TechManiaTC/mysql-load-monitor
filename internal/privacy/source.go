package privacy

import (
	"strings"

	"mysql-load-monitor/internal/model"
)

func ParseSource(sqlText string, maxSQLTextLength uint64) model.SourceIdentity {
	if maxSQLTextLength > 0 && uint64(len(sqlText)) > maxSQLTextLength {
		return unknownSource(model.SourceReasonTruncatedSQL)
	}
	if strings.HasSuffix(strings.TrimSpace(sqlText), "...") {
		return unknownSource(model.SourceReasonTruncatedSQL)
	}
	text := strings.TrimLeft(sqlText, " \t\r\n")
	if !strings.HasPrefix(text, "/*") {
		if strings.Contains(text, "/*") {
			return unknownSource(model.SourceReasonNonHeaderComment)
		}
		return unknownSource(model.SourceReasonNoComment)
	}
	closeIndex := strings.Index(text[2:], "*/")
	if closeIndex < 0 {
		return unknownSource(model.SourceReasonMalformedComment)
	}
	comment := text[2 : 2+closeIndex]
	if strings.Contains(comment, "/*") || strings.Contains(comment, "*/") {
		return unknownSource(model.SourceReasonMalformedComment)
	}
	body := strings.TrimLeft(text[2+closeIndex+2:], " \t\r\n")
	if strings.HasPrefix(body, "/*") || strings.Contains(body, "/*") ||
		strings.Contains(body, "*/") {
		return unknownSource(model.SourceReasonDuplicateComment)
	}
	if body == "" || !isASCIILetter(body[0]) {
		return unknownSource(model.SourceReasonMalformedComment)
	}
	fields, ok := parseHeaderFields(comment)
	if !ok {
		return unknownSource(model.SourceReasonMalformedComment)
	}
	for key := range fields {
		switch key {
		case "app", "src", "method", "route":
		default:
			return unknownSource(model.SourceReasonMalformedComment)
		}
	}
	src, hasSrc := fields["src"]
	if !hasSrc {
		return unknownSource(model.SourceReasonMalformedComment)
	}
	identity := model.SourceIdentity{}
	switch {
	case src == "http":
		method, hasMethod := fields["method"]
		route, hasRoute := fields["route"]
		if !hasMethod || !hasRoute || !validHTTPMethod(method) {
			return unknownSource(model.SourceReasonMalformedComment)
		}
		if routeReason := validateRoute(route); routeReason != model.SourceReasonNone {
			return unknownSource(routeReason)
		}
		if _, hasTask := fields["task"]; hasTask {
			return unknownSource(model.SourceReasonMalformedComment)
		}
		identity.Kind = model.SourceKindHTTP
		identity.Method = stringPointer(method)
		identity.Route = stringPointer(route)
	case strings.HasPrefix(src, "task:"):
		if _, hasMethod := fields["method"]; hasMethod {
			return unknownSource(model.SourceReasonMalformedComment)
		}
		if _, hasRoute := fields["route"]; hasRoute {
			return unknownSource(model.SourceReasonMalformedComment)
		}
		task := strings.TrimPrefix(src, "task:")
		if !validTaskName(task) {
			return unknownSource(model.SourceReasonUnsupported)
		}
		identity.Kind = model.SourceKindTask
		identity.Task = stringPointer(task)
	default:
		return unknownSource(model.SourceReasonUnsupported)
	}
	if app, ok := fields["app"]; ok {
		if !validSourceApp(app) {
			return unknownSource(model.SourceReasonUnsafeValue)
		}
		identity.App = stringPointer(app)
	}
	return identity
}

func validHTTPMethod(value string) bool {
	switch value {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE", "CONNECT":
		return true
	default:
		return false
	}
}

func validSourceApp(value string) bool {
	if value == "" || len(value) > 64 || !isASCIILetter(value[0]) {
		return false
	}
	last := value[len(value)-1]
	if !isASCIILetter(last) && (last < '0' || last > '9') {
		return false
	}
	for index := 1; index < len(value); index++ {
		current := value[index]
		if isASCIILetter(current) ||
			(current >= '0' && current <= '9') ||
			current == '.' || current == '_' || current == '-' {
			continue
		}
		return false
	}
	return !strings.Contains(value, "..")
}

func validateRoute(route string) model.SourceReason {
	if route == "" || len(route) > 256 || route[0] != '/' {
		return model.SourceReasonUnsafeValue
	}
	if route == "/" {
		return model.SourceReasonNone
	}
	if strings.HasSuffix(route, "/") {
		return model.SourceReasonUnsafeValue
	}
	for index := 0; index < len(route); index++ {
		value := route[index]
		if isASCIILetter(value) ||
			(value >= '0' && value <= '9') ||
			value == '/' || value == '{' || value == '}' ||
			value == '_' || value == '-' || value == '.' || value == '~' {
			continue
		}
		return model.SourceReasonUnsafeValue
	}
	segments := strings.Split(route[1:], "/")
	if len(segments) > 32 {
		return model.SourceReasonUnsafeValue
	}
	for _, segment := range segments {
		if segment == "" {
			return model.SourceReasonUnsafeValue
		}
		if strings.ContainsAny(segment, "{}") {
			if !validRoutePlaceholder(segment) {
				return model.SourceReasonUnsafeValue
			}
			continue
		}
		if reason := validateStaticRouteSegment(segment); reason != model.SourceReasonNone {
			return reason
		}
	}
	return model.SourceReasonNone
}

func validRoutePlaceholder(segment string) bool {
	if len(segment) < 3 || len(segment) > 34 ||
		segment[0] != '{' || segment[len(segment)-1] != '}' {
		return false
	}
	name := segment[1 : len(segment)-1]
	if name == "" || !isIdentifierStart(name[0]) {
		return false
	}
	for index := 1; index < len(name); index++ {
		if !isASCIILetter(name[index]) &&
			(name[index] < '0' || name[index] > '9') &&
			name[index] != '_' {
			return false
		}
	}
	return true
}

func validateStaticRouteSegment(segment string) model.SourceReason {
	if segment == "" {
		return model.SourceReasonUnsafeValue
	}
	if _, ok := trustedRouteLiterals[segment]; ok {
		return model.SourceReasonNone
	}
	if isVersionSegment(segment) {
		return model.SourceReasonNone
	}
	return model.SourceReasonDynamicRoute
}

var trustedRouteLiterals = map[string]struct{}{
	"api":      {},
	"student":  {},
	"students": {},
	"teacher":  {},
	"teachers": {},
}

func isVersionSegment(segment string) bool {
	if len(segment) < 2 || len(segment) > 4 ||
		(segment[0] != 'v' && segment[0] != 'V') {
		return false
	}
	for index := 1; index < len(segment); index++ {
		if segment[index] < '0' || segment[index] > '9' {
			return false
		}
	}
	return true
}

func validTaskName(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	parts := strings.Split(value, ".")
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if part == "" || !isIdentifierStart(part[0]) {
			return false
		}
		for index := 1; index < len(part); index++ {
			if !isIdentifierPart(part[index]) {
				return false
			}
		}
	}
	return true
}

func isIdentifierStart(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		value == '_'
}

func isIdentifierPart(value byte) bool {
	return isIdentifierStart(value) || (value >= '0' && value <= '9') || value == '$'
}

func unknownSource(reason model.SourceReason) model.SourceIdentity {
	return model.SourceIdentity{
		Kind:   model.SourceKindUnknown,
		Reason: reason,
	}
}

func ValidSourceIdentity(value model.SourceIdentity) bool {
	switch value.Kind {
	case model.SourceKindHTTP:
		return value.Reason == model.SourceReasonNone &&
			value.Task == nil &&
			validOptionalApp(value.App) &&
			value.Method != nil && validHTTPMethod(*value.Method) &&
			value.Route != nil && validateRoute(*value.Route) == model.SourceReasonNone
	case model.SourceKindTask:
		return value.Reason == model.SourceReasonNone &&
			value.Method == nil &&
			value.Route == nil &&
			validOptionalApp(value.App) &&
			value.Task != nil && validTaskName(*value.Task)
	case model.SourceKindUnknown:
		return value.App == nil &&
			value.Method == nil &&
			value.Route == nil &&
			value.Task == nil &&
			validUnknownSourceReason(value.Reason)
	default:
		return false
	}
}

func validOptionalApp(value *string) bool {
	return value == nil || validSourceApp(*value)
}

func validUnknownSourceReason(value model.SourceReason) bool {
	switch value {
	case model.SourceReasonNoComment,
		model.SourceReasonNonHeaderComment,
		model.SourceReasonDuplicateComment,
		model.SourceReasonMalformedComment,
		model.SourceReasonUnsupported,
		model.SourceReasonTruncatedSQL,
		model.SourceReasonDynamicRoute,
		model.SourceReasonUnsafeValue,
		model.SourceReasonMissingSQLText,
		model.SourceReasonSourceConflict:
		return true
	default:
		return false
	}
}

func parseHeaderFields(comment string) (map[string]string, bool) {
	fields := make(map[string]string)
	index := 0
	for {
		index = skipHeaderSpace(comment, index)
		keyStart := index
		for index < len(comment) && isHeaderKeyByte(comment[index]) {
			index++
		}
		if keyStart == index {
			return nil, false
		}
		key := comment[keyStart:index]
		index = skipHeaderSpace(comment, index)
		if index >= len(comment) || comment[index] != '=' {
			return nil, false
		}
		index = skipHeaderSpace(comment, index+1)
		if index >= len(comment) || comment[index] != '\'' {
			return nil, false
		}
		index++
		valueStart := index
		for index < len(comment) && comment[index] != '\'' {
			if comment[index] == '\\' || comment[index] < 0x20 || comment[index] == 0x7f {
				return nil, false
			}
			index++
		}
		if index >= len(comment) {
			return nil, false
		}
		value := comment[valueStart:index]
		index++
		if _, duplicate := fields[key]; duplicate {
			return nil, false
		}
		fields[key] = value
		index = skipHeaderSpace(comment, index)
		if index == len(comment) {
			return fields, true
		}
		if comment[index] != ',' {
			return nil, false
		}
		index++
	}
}

func skipHeaderSpace(value string, index int) int {
	for index < len(value) {
		switch value[index] {
		case ' ', '\t', '\r', '\n':
			index++
		default:
			return index
		}
	}
	return index
}

func isHeaderKeyByte(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		(value >= '0' && value <= '9') ||
		value == '_' || value == '-'
}

func stringPointer(value string) *string {
	return &value
}
