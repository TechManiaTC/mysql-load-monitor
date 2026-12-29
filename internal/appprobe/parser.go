package appprobe

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
)

const (
	metricPool    = "hikaricp_connections_active"
	metricIdle    = "hikaricp_connections_idle"
	metricMax     = "hikaricp_connections_max"
	metricPending = "hikaricp_connections_pending"
	metricTimeout = "hikaricp_connections_timeout_total"
	metricAcqCnt  = "hikaricp_connections_acquire_seconds_count"
	metricAcqSum  = "hikaricp_connections_acquire_seconds_sum"
	metricUseCnt  = "hikaricp_connections_usage_seconds_count"
	metricUseSum  = "hikaricp_connections_usage_seconds_sum"
)

var hikariFields = map[string]string{
	metricPool:    "active",
	metricIdle:    "idle",
	metricMax:     "max",
	metricPending: "pending",
	metricTimeout: "timeout_total",
	metricAcqCnt:  "acquire_count",
	metricAcqSum:  "acquire_seconds",
	metricUseCnt:  "usage_count",
	metricUseSum:  "usage_seconds",
}

var tomcatFields = map[string]string{
	"tomcat_threads_busy":               "busy",
	"tomcat_threads_busy_threads":       "busy",
	"tomcat_threads_config_max":         "max",
	"tomcat_threads_config_max_threads": "max",
}

const (
	metricJVMStart = "process_start_time_seconds"
	metricJVMCPU   = "process_cpu_usage"
	metricJVMHeap  = "jvm_memory_used_bytes"
	metricGCCount  = "jvm_gc_pause_seconds_count"
	metricGCSum    = "jvm_gc_pause_seconds_sum"
	metricHTTPCnt  = "http_server_requests_seconds_count"
	metricHTTPSum  = "http_server_requests_seconds_sum"
)

type parsedSample struct {
	name  string
	value float64
	pool  string
	nameL string
	area  string
	uri   string
	stat  string

	hasPool bool
	hasName bool
	hasArea bool
	hasURI  bool
	hasStat bool
}

type parsedField struct {
	value     float64
	seen      int
	ambiguous bool
}

type parsedPool struct {
	fields map[string]*parsedField
}

type parsedTomcat struct {
	fields map[string]*parsedField
}

type parsedJVM struct {
	start     parsedField
	cpu       parsedField
	heapSum   float64
	heapCount int
	gcCount   float64
	gcSeen    int
	gcSeconds float64
	gcSumSeen int
}

type parsedHTTP struct {
	completed       float64
	completedSet    bool
	completedCount  int
	duration        float64
	durationSet     bool
	error5xx        float64
	error5xxSet     bool
	error5xxUnknown bool
	scopeUnknown    bool
	overflow        bool
}

type parsedMetrics struct {
	health bool
	pools  map[string]*parsedPool
	tomcat map[string]*parsedTomcat
	jvm    parsedJVM
	http   parsedHTTP
}

func parsePrometheusMetrics(
	body []byte,
	configuredBindings []PoolBinding,
) parsedMetrics {
	wantedPools := make(map[string]struct{}, len(configuredBindings))
	for _, binding := range configuredBindings {
		wantedPools[binding.MetricPool] = struct{}{}
	}
	result := parsedMetrics{
		pools:  make(map[string]*parsedPool),
		tomcat: make(map[string]*parsedTomcat),
	}
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 64<<10), MaxResponseBytes+1)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, rest, ok := splitMetricName(line)
		if !ok {
			continue
		}
		if name == "up" {
			if sample, ok := parseMetricSample(name, rest); ok && sample.value == 1 {
				result.health = true
			}
			continue
		}
		if !isWhitelistedMetric(name) {
			continue
		}
		sample, ok := parseMetricSample(name, rest)
		if !ok {
			continue
		}
		applySample(&result, sample, wantedPools)
	}
	return result
}

func isHealthyJSON(body []byte) bool {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	var payload struct {
		Status string `json:"status"`
	}
	if err := decoder.Decode(&payload); err != nil {
		return false
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return false
	}
	return payload.Status == "UP"
}

func isWhitelistedMetric(name string) bool {
	if _, ok := hikariFields[name]; ok {
		return true
	}
	if _, ok := tomcatFields[name]; ok {
		return true
	}
	switch name {
	case metricJVMStart,
		metricJVMCPU,
		metricJVMHeap,
		metricGCCount,
		metricGCSum,
		metricHTTPCnt,
		metricHTTPSum:
		return true
	default:
		return false
	}
}

func applySample(
	metrics *parsedMetrics,
	sample parsedSample,
	wantedPools map[string]struct{},
) {
	if field, ok := hikariFields[sample.name]; ok {
		if !sample.hasPool || sample.pool == "" {
			return
		}
		if _, wanted := wantedPools[sample.pool]; !wanted {
			return
		}
		pool := metrics.pools[sample.pool]
		if pool == nil {
			pool = &parsedPool{fields: make(map[string]*parsedField)}
			metrics.pools[sample.pool] = pool
		}
		recordParsedField(pool.fields, field, sample.value)
		return
	}
	if field, ok := tomcatFields[sample.name]; ok {
		connector := ""
		if sample.hasName {
			connector = sample.nameL
		}
		tomcat := metrics.tomcat[connector]
		if tomcat == nil {
			tomcat = &parsedTomcat{fields: make(map[string]*parsedField)}
			metrics.tomcat[connector] = tomcat
		}
		recordParsedField(tomcat.fields, field, sample.value)
		return
	}
	switch sample.name {
	case metricJVMStart:
		recordParsedFieldMap(&metrics.jvm.start, sample.value)
	case metricJVMCPU:
		recordParsedFieldMap(&metrics.jvm.cpu, sample.value)
	case metricJVMHeap:
		if sample.hasArea && sample.area == "heap" {
			metrics.jvm.heapSum += sample.value
			metrics.jvm.heapCount++
		}
	case metricGCCount:
		metrics.jvm.gcCount += sample.value
		metrics.jvm.gcSeen++
	case metricGCSum:
		metrics.jvm.gcSeconds += sample.value
		metrics.jvm.gcSumSeen++
	case metricHTTPCnt:
		if !sample.hasURI || sample.uri == "" {
			metrics.http.scopeUnknown = true
		} else if isManagementURI(sample.uri) {
			return
		}
		metrics.http.completed += sample.value
		metrics.http.completedSet = true
		metrics.http.completedCount++
		if !isHTTPStatus(sample.stat) {
			metrics.http.error5xxUnknown = true
		} else if is5xxStatus(sample.stat) {
			metrics.http.error5xx += sample.value
		}
	case metricHTTPSum:
		if !sample.hasURI || sample.uri == "" {
			metrics.http.scopeUnknown = true
		} else if isManagementURI(sample.uri) {
			return
		}
		metrics.http.duration += sample.value
		metrics.http.durationSet = true
	}
	if metrics.http.completedCount > 0 && !metrics.http.error5xxUnknown {
		metrics.http.error5xxSet = true
	} else {
		metrics.http.error5xxSet = false
	}
	if math.IsInf(metrics.http.completed, 0) ||
		math.IsInf(metrics.http.duration, 0) ||
		math.IsInf(metrics.http.error5xx, 0) {
		metrics.http.overflow = true
	}
}

func recordParsedField(fields map[string]*parsedField, name string, value float64) {
	field := fields[name]
	if field == nil {
		field = &parsedField{}
		fields[name] = field
	}
	recordParsedFieldMap(field, value)
}

func recordParsedFieldMap(field *parsedField, value float64) {
	field.seen++
	if field.seen == 1 {
		field.value = value
		return
	}
	field.ambiguous = true
}

func isManagementURI(uri string) bool {
	return uri == "/actuator" || strings.HasPrefix(uri, "/actuator/")
}

func is5xxStatus(status string) bool {
	return len(status) == 3 &&
		status[0] == '5' &&
		status[1] >= '0' && status[1] <= '9' &&
		status[2] >= '0' && status[2] <= '9'
}

func isHTTPStatus(status string) bool {
	return len(status) == 3 &&
		status[0] >= '1' && status[0] <= '5' &&
		status[1] >= '0' && status[1] <= '9' &&
		status[2] >= '0' && status[2] <= '9'
}

func splitMetricName(line string) (string, string, bool) {
	index := 0
	for index < len(line) && isMetricNameByte(line[index], index == 0) {
		index++
	}
	if index == 0 {
		return "", "", false
	}
	if index < len(line) && line[index] != '{' && line[index] != ' ' && line[index] != '\t' {
		return "", "", false
	}
	return line[:index], line[index:], true
}

func isMetricNameByte(value byte, first bool) bool {
	if (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		value == '_' || value == ':' {
		return true
	}
	return !first && value >= '0' && value <= '9'
}

func parseMetricSample(name, rest string) (parsedSample, bool) {
	sample := parsedSample{name: name}
	index := skipSpaces(rest, 0)
	if index < len(rest) && rest[index] == '{' {
		var ok bool
		sample, index, ok = parseLabels(rest, index+1, sample)
		if !ok {
			return parsedSample{}, false
		}
	}
	index = skipSpaces(rest, index)
	valueStart := index
	for index < len(rest) && rest[index] != ' ' && rest[index] != '\t' {
		index++
	}
	if valueStart == index {
		return parsedSample{}, false
	}
	value, err := strconv.ParseFloat(rest[valueStart:index], 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return parsedSample{}, false
	}
	sample.value = value
	return sample, true
}

func parseLabels(
	input string,
	index int,
	sample parsedSample,
) (parsedSample, int, bool) {
	var seen uint8
	for {
		index = skipSpaces(input, index)
		if index >= len(input) {
			return parsedSample{}, 0, false
		}
		if input[index] == '}' {
			return sample, index + 1, true
		}
		keyStart := index
		for index < len(input) && isLabelNameByte(input[index], index == keyStart) {
			index++
		}
		if keyStart == index {
			return parsedSample{}, 0, false
		}
		key := input[keyStart:index]
		index = skipSpaces(input, index)
		if index >= len(input) || input[index] != '=' {
			return parsedSample{}, 0, false
		}
		index = skipSpaces(input, index+1)
		if index >= len(input) || input[index] != '"' {
			return parsedSample{}, 0, false
		}
		bit, capture := labelCaptureBit(key)
		if bit != 0 && seen&bit != 0 {
			return parsedSample{}, 0, false
		}
		value, next, ok := parseLabelValue(input, index+1, capture)
		if !ok {
			return parsedSample{}, 0, false
		}
		index = next
		if bit != 0 {
			seen |= bit
			switch key {
			case "pool":
				sample.pool, sample.hasPool = value, true
			case "name":
				sample.nameL, sample.hasName = value, true
			case "area":
				sample.area, sample.hasArea = value, true
			case "uri":
				sample.uri, sample.hasURI = value, true
			case "status":
				sample.stat, sample.hasStat = value, true
			}
		}
		index = skipSpaces(input, index)
		if index >= len(input) {
			return parsedSample{}, 0, false
		}
		if input[index] == '}' {
			return sample, index + 1, true
		}
		if input[index] != ',' {
			return parsedSample{}, 0, false
		}
		index++
	}
}

func labelCaptureBit(key string) (uint8, bool) {
	switch key {
	case "pool":
		return 1 << 0, true
	case "name":
		return 1 << 1, true
	case "area":
		return 1 << 2, true
	case "uri":
		return 1 << 3, true
	case "status":
		return 1 << 4, true
	default:
		return 0, false
	}
}

func isLabelNameByte(value byte, first bool) bool {
	if (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z') ||
		value == '_' {
		return true
	}
	return !first && value >= '0' && value <= '9'
}

func parseLabelValue(input string, index int, capture bool) (string, int, bool) {
	var builder strings.Builder
	count := 0
	for index < len(input) {
		current := input[index]
		if current == '"' {
			if capture {
				return builder.String(), index + 1, true
			}
			return "", index + 1, true
		}
		if current == '\\' {
			index++
			if index >= len(input) {
				return "", 0, false
			}
			switch input[index] {
			case '\\', '"':
				current = input[index]
			case 'n':
				current = '\n'
			default:
				return "", 0, false
			}
		}
		count++
		if count > 512 {
			return "", 0, false
		}
		if capture {
			builder.WriteByte(current)
		}
		index++
	}
	return "", 0, false
}

func skipSpaces(input string, index int) int {
	for index < len(input) && (input[index] == ' ' || input[index] == '\t') {
		index++
	}
	return index
}
