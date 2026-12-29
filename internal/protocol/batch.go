package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	BatchSchemaVersion = "loadmon.batch.v1"
	BatchRuleVersion   = "loadmon-rules-v1"

	MaxWireBytes    = 64 << 10
	MaxDecodedBytes = 512 << 10

	QualityStatusOK       = "ok"
	QualityStatusPartial  = "partial"
	QualityStatusDegraded = "degraded"
	QualityStatusUnknown  = "unknown"

	CapabilityStatusAvailable   = "available"
	CapabilityStatusPartial     = "partial"
	CapabilityStatusUnavailable = "unavailable"
	CapabilityStatusUnknown     = "unknown"
)

type Quality struct {
	Status string   `json:"status"`
	Flags  []string `json:"flags"`
}

type CapabilitySummary struct {
	Status    string   `json:"status"`
	Available []string `json:"available"`
	Missing   []string `json:"missing"`
}

type Batch struct {
	SchemaVersion     string             `json:"schema_version"`
	RuleVersion       string             `json:"rule_version"`
	InstanceID        string             `json:"instance_id,omitempty"`
	CaptureGeneration string             `json:"capture_generation"`
	Sequence          int64              `json:"sequence"`
	CollectedAt       time.Time          `json:"collected_at"`
	MonotonicNS       int64              `json:"monotonic_ns"`
	Quality           Quality            `json:"quality"`
	CapabilitySummary CapabilitySummary  `json:"capability_summary"`
	CapabilityDetails []CapabilityDetail `json:"capability_details,omitempty"`
	BudgetState       *BudgetState       `json:"budget_state,omitempty"`
	Observations      *Observations      `json:"observations,omitempty"`
}

type Error struct {
	Code string
}

func (e *Error) Error() string {
	return "protocol: " + e.Code
}

type batchWire struct {
	SchemaVersion     string             `json:"schema_version"`
	RuleVersion       string             `json:"rule_version"`
	InstanceID        string             `json:"instance_id,omitempty"`
	CaptureGeneration string             `json:"capture_generation"`
	Sequence          int64              `json:"sequence"`
	CollectedAt       string             `json:"collected_at"`
	MonotonicNS       int64              `json:"monotonic_ns"`
	Quality           Quality            `json:"quality"`
	CapabilitySummary CapabilitySummary  `json:"capability_summary"`
	CapabilityDetails []CapabilityDetail `json:"capability_details,omitempty"`
	BudgetState       *BudgetState       `json:"budget_state,omitempty"`
	Observations      *Observations      `json:"observations,omitempty"`
}

func EncodeBatch(batch Batch) ([]byte, error) {
	batch.Quality = normalizeQuality(batch.Quality)
	batch.CapabilitySummary = normalizeCapabilities(batch.CapabilitySummary)
	batch.CapabilityDetails = normalizeCapabilityDetails(batch.CapabilityDetails)
	batch.BudgetState = normalizeBudgetState(batch.BudgetState)
	if err := validateBatch(batch, time.Time{}); err != nil {
		return nil, err
	}
	wire := batchWire{
		SchemaVersion:     batch.SchemaVersion,
		RuleVersion:       batch.RuleVersion,
		InstanceID:        batch.InstanceID,
		CaptureGeneration: batch.CaptureGeneration,
		Sequence:          batch.Sequence,
		CollectedAt:       batch.CollectedAt.UTC().Format(time.RFC3339Nano),
		MonotonicNS:       batch.MonotonicNS,
		Quality:           batch.Quality,
		CapabilitySummary: batch.CapabilitySummary,
		CapabilityDetails: batch.CapabilityDetails,
		BudgetState:       batch.BudgetState,
		Observations:      batch.Observations,
	}
	encoded, err := json.Marshal(wire)
	if err != nil {
		return nil, &Error{Code: "invalid_json"}
	}
	if len(encoded) > MaxDecodedBytes {
		return nil, &Error{Code: "payload_too_large"}
	}
	return encoded, nil
}

func validateBatch(batch Batch, receivedAt time.Time) error {
	if batch.SchemaVersion != BatchSchemaVersion {
		return &Error{Code: "invalid_schema_version"}
	}
	if batch.RuleVersion != BatchRuleVersion {
		return &Error{Code: "invalid_rule_version"}
	}
	if batch.InstanceID != "" && !validIdentifier(batch.InstanceID, 128) {
		return &Error{Code: "invalid_instance_id"}
	}
	if !validIdentifier(batch.CaptureGeneration, 128) {
		return &Error{Code: "invalid_capture_generation"}
	}
	if batch.Sequence <= 0 {
		return &Error{Code: "invalid_sequence"}
	}
	collectedAt := batch.CollectedAt.UTC()
	if collectedAt.Year() < minCollectedYear {
		return &Error{Code: "invalid_collected_at"}
	}
	if !receivedAt.IsZero() && collectedAt.After(receivedAt.Add(maxFutureClockSkew)) {
		return &Error{Code: "invalid_collected_at"}
	}
	if batch.MonotonicNS < 0 {
		return &Error{Code: "invalid_monotonic_ns"}
	}
	if err := validateQuality(batch.Quality); err != nil {
		return err
	}
	if err := validateCapabilitySummary(batch.CapabilitySummary); err != nil {
		return err
	}
	if err := validateCapabilityDetails(batch.CapabilityDetails, false); err != nil {
		return err
	}
	if err := validateBudgetState(batch.BudgetState); err != nil {
		return err
	}
	if err := validateObservations(batch.Observations, receivedAt); err != nil {
		return err
	}
	return nil
}

func DecodeBatch(data []byte, receivedAt time.Time) (Batch, error) {
	if len(data) > MaxDecodedBytes {
		return Batch{}, &Error{Code: "payload_too_large"}
	}
	if err := scanJSON(data); err != nil {
		return Batch{}, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return Batch{}, &Error{Code: "invalid_json"}
	}
	allowed := map[string]struct{}{
		"schema_version":     {},
		"rule_version":       {},
		"instance_id":        {},
		"capture_generation": {},
		"sequence":           {},
		"collected_at":       {},
		"monotonic_ns":       {},
		"quality":            {},
		"capability_summary": {},
		"capability_details": {},
		"budget_state":       {},
		"observations":       {},
	}
	for field := range raw {
		if _, ok := allowed[field]; !ok {
			return Batch{}, &Error{Code: "unknown_field"}
		}
	}
	for _, field := range []string{
		"schema_version",
		"rule_version",
		"capture_generation",
		"sequence",
		"collected_at",
		"monotonic_ns",
		"quality",
		"capability_summary",
	} {
		if _, ok := raw[field]; !ok {
			return Batch{}, &Error{Code: "missing_field"}
		}
	}

	schemaVersion, err := decodeJSONString(raw["schema_version"], "invalid_schema_version")
	if err != nil {
		return Batch{}, err
	}
	ruleVersion, err := decodeJSONString(raw["rule_version"], "invalid_rule_version")
	if err != nil {
		return Batch{}, err
	}
	if schemaVersion != BatchSchemaVersion {
		return Batch{}, &Error{Code: "invalid_schema_version"}
	}
	if ruleVersion != BatchRuleVersion {
		return Batch{}, &Error{Code: "invalid_rule_version"}
	}

	var instanceID string
	if instanceRaw, present := raw["instance_id"]; present {
		instanceID, err = decodeJSONString(instanceRaw, "invalid_instance_id")
		if err != nil || !validIdentifier(instanceID, 128) {
			return Batch{}, &Error{Code: "invalid_instance_id"}
		}
	}

	captureGeneration, err := decodeJSONString(raw["capture_generation"], "invalid_capture_generation")
	if err != nil || !validIdentifier(captureGeneration, 128) {
		return Batch{}, &Error{Code: "invalid_capture_generation"}
	}

	sequence, err := decodeJSONInt64(raw["sequence"], "invalid_sequence")
	if err != nil || sequence <= 0 {
		return Batch{}, &Error{Code: "invalid_sequence"}
	}

	collectedAtText, err := decodeJSONString(raw["collected_at"], "invalid_collected_at")
	if err != nil {
		return Batch{}, &Error{Code: "invalid_collected_at"}
	}
	collectedAt, err := parseCollectedAt(collectedAtText, receivedAt)
	if err != nil {
		return Batch{}, err
	}

	monotonicNS, err := decodeJSONInt64(raw["monotonic_ns"], "invalid_monotonic_ns")
	if err != nil || monotonicNS < 0 {
		return Batch{}, &Error{Code: "invalid_monotonic_ns"}
	}

	quality, err := decodeQuality(raw["quality"])
	if err != nil {
		return Batch{}, err
	}
	capabilitySummary, err := decodeCapabilitySummary(raw["capability_summary"])
	if err != nil {
		return Batch{}, err
	}
	var capabilityDetails []CapabilityDetail
	if detailRaw, present := raw["capability_details"]; present {
		capabilityDetails, err = decodeCapabilityDetails(detailRaw)
		if err != nil {
			return Batch{}, err
		}
	}
	var budgetState *BudgetState
	if budgetRaw, present := raw["budget_state"]; present {
		budgetState, err = decodeBudgetState(budgetRaw)
		if err != nil {
			return Batch{}, err
		}
	}
	var observations *Observations
	if observationRaw, present := raw["observations"]; present {
		observations, err = decodeObservations(observationRaw)
		if err != nil {
			return Batch{}, err
		}
		if err := validateObservations(observations, receivedAt); err != nil {
			return Batch{}, err
		}
	}

	return Batch{
		SchemaVersion:     schemaVersion,
		RuleVersion:       ruleVersion,
		InstanceID:        instanceID,
		CaptureGeneration: captureGeneration,
		Sequence:          sequence,
		CollectedAt:       collectedAt,
		MonotonicNS:       monotonicNS,
		Quality:           normalizeQuality(quality),
		CapabilitySummary: normalizeCapabilities(capabilitySummary),
		CapabilityDetails: capabilityDetails,
		BudgetState:       budgetState,
		Observations:      observations,
	}, nil
}

const (
	maxFutureClockSkew = 5 * time.Minute
	minCollectedYear   = 2000
)

func parseCollectedAt(value string, receivedAt time.Time) (time.Time, error) {
	if len(value) < 20 || len(value) > 35 ||
		!strings.HasSuffix(value, "Z") ||
		!strings.Contains(value, "T") {
		return time.Time{}, &Error{Code: "invalid_collected_at"}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.UTC().Year() < minCollectedYear {
		return time.Time{}, &Error{Code: "invalid_collected_at"}
	}
	parsed = parsed.UTC()
	if !receivedAt.IsZero() && parsed.After(receivedAt.Add(maxFutureClockSkew)) {
		return time.Time{}, &Error{Code: "invalid_collected_at"}
	}
	return parsed, nil
}

func decodeJSONString(raw json.RawMessage, code string) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", &Error{Code: code}
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return "", &Error{Code: code}
	}
	return value, nil
}

func decodeJSONInt64(raw json.RawMessage, code string) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, &Error{Code: code}
	}
	if trimmed[0] != '-' && (trimmed[0] < '0' || trimmed[0] > '9') {
		return 0, &Error{Code: code}
	}
	text := string(trimmed)
	if strings.ContainsAny(text, ".eE+") {
		return 0, &Error{Code: code}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, &Error{Code: code}
	}
	return value, nil
}

func decodeStrictObject(raw json.RawMessage, allowed map[string]struct{}) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, &Error{Code: "invalid_type"}
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &object); err != nil {
		return nil, &Error{Code: "invalid_type"}
	}
	for field := range object {
		if _, ok := allowed[field]; !ok {
			return nil, &Error{Code: "unknown_field"}
		}
	}
	return object, nil
}

func decodeStringArray(raw json.RawMessage, code string) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, &Error{Code: code}
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, &Error{Code: code}
	}
	values := make([]string, 0, len(items))
	for _, item := range items {
		value, err := decodeJSONString(item, code)
		if err != nil {
			return nil, &Error{Code: code}
		}
		values = append(values, value)
	}
	return values, nil
}

func decodeQuality(raw json.RawMessage) (Quality, error) {
	object, err := decodeStrictObject(raw, map[string]struct{}{
		"status": {},
		"flags":  {},
	})
	if err != nil {
		return Quality{}, err
	}
	if _, ok := object["status"]; !ok {
		return Quality{}, &Error{Code: "missing_field"}
	}
	if _, ok := object["flags"]; !ok {
		return Quality{}, &Error{Code: "missing_field"}
	}
	status, err := decodeJSONString(object["status"], "invalid_quality")
	if err != nil {
		return Quality{}, err
	}
	flags, err := decodeStringArray(object["flags"], "invalid_quality")
	if err != nil {
		return Quality{}, err
	}
	quality := Quality{Status: status, Flags: flags}
	if err := validateQuality(quality); err != nil {
		return Quality{}, err
	}
	return quality, nil
}

func decodeCapabilitySummary(raw json.RawMessage) (CapabilitySummary, error) {
	object, err := decodeStrictObject(raw, map[string]struct{}{
		"status":    {},
		"available": {},
		"missing":   {},
	})
	if err != nil {
		return CapabilitySummary{}, err
	}
	for _, field := range []string{"status", "available", "missing"} {
		if _, ok := object[field]; !ok {
			return CapabilitySummary{}, &Error{Code: "missing_field"}
		}
	}
	status, err := decodeJSONString(object["status"], "invalid_capability_summary")
	if err != nil {
		return CapabilitySummary{}, err
	}
	available, err := decodeStringArray(object["available"], "invalid_capability_summary")
	if err != nil {
		return CapabilitySummary{}, err
	}
	missing, err := decodeStringArray(object["missing"], "invalid_capability_summary")
	if err != nil {
		return CapabilitySummary{}, err
	}
	summary := CapabilitySummary{
		Status:    status,
		Available: available,
		Missing:   missing,
	}
	if err := validateCapabilitySummary(summary); err != nil {
		return CapabilitySummary{}, err
	}
	return summary, nil
}

var allowedQualityStatuses = map[string]struct{}{
	QualityStatusOK:       {},
	QualityStatusPartial:  {},
	QualityStatusDegraded: {},
	QualityStatusUnknown:  {},
}

var allowedQualityFlags = map[string]struct{}{
	"sampling_gap":              {},
	"capability_degraded":       {},
	"budget_downshifted":        {},
	"budget_stopped":            {},
	"application_disabled":      {},
	"application_degraded":      {},
	"queue_pressure":            {},
	"clock_uncertain":           {},
	"observation_truncated":     {},
	"server_generation_changed": {},
	"collection_failed":         {},
	"database_disconnected":     {},
}

var allowedCapabilityStatuses = map[string]struct{}{
	CapabilityStatusAvailable:   {},
	CapabilityStatusPartial:     {},
	CapabilityStatusUnavailable: {},
	CapabilityStatusUnknown:     {},
}

var allowedCapabilities = map[string]struct{}{
	"target_binding":    {},
	"statement_summary": {},
	"statement_history": {},
	"statement_timing":  {},
	"thread_mapping":    {},
	"lock_visibility":   {},
	"process_cpu":       {},
	"activity":          {},
	"application_probe": {},
	"local_queue":       {},
}

func validateQuality(quality Quality) error {
	if _, ok := allowedQualityStatuses[quality.Status]; !ok || len(quality.Flags) > 32 {
		return &Error{Code: "invalid_quality"}
	}
	seen := make(map[string]struct{}, len(quality.Flags))
	for _, flag := range quality.Flags {
		if _, ok := allowedQualityFlags[flag]; !ok {
			return &Error{Code: "invalid_quality"}
		}
		if _, duplicate := seen[flag]; duplicate {
			return &Error{Code: "invalid_quality"}
		}
		seen[flag] = struct{}{}
	}
	return nil
}

func validateCapabilitySummary(summary CapabilitySummary) error {
	if _, ok := allowedCapabilityStatuses[summary.Status]; !ok ||
		len(summary.Available) > 16 ||
		len(summary.Missing) > 16 {
		return &Error{Code: "invalid_capability_summary"}
	}
	available := make(map[string]struct{}, len(summary.Available))
	for _, name := range summary.Available {
		if _, ok := allowedCapabilities[name]; !ok {
			return &Error{Code: "invalid_capability_summary"}
		}
		if _, duplicate := available[name]; duplicate {
			return &Error{Code: "invalid_capability_summary"}
		}
		available[name] = struct{}{}
	}
	missing := make(map[string]struct{}, len(summary.Missing))
	for _, name := range summary.Missing {
		if _, ok := allowedCapabilities[name]; !ok {
			return &Error{Code: "invalid_capability_summary"}
		}
		if _, duplicate := missing[name]; duplicate {
			return &Error{Code: "invalid_capability_summary"}
		}
		if _, overlap := available[name]; overlap {
			return &Error{Code: "invalid_capability_summary"}
		}
		missing[name] = struct{}{}
	}
	return nil
}

func validIdentifier(value string, maxLength int) bool {
	if value == "" || len(value) > maxLength || strings.Contains(value, "..") {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		alphanumeric := (current >= 'a' && current <= 'z') ||
			(current >= 'A' && current <= 'Z') ||
			(current >= '0' && current <= '9')
		if alphanumeric {
			continue
		}
		if index == 0 || index == len(value)-1 {
			return false
		}
		if current != '.' && current != '_' && current != ':' && current != '-' {
			return false
		}
	}
	return true
}

func scanJSON(data []byte) error {
	if !utf8.Valid(data) {
		return &Error{Code: "invalid_json"}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := scanJSONValue(decoder, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return &Error{Code: "trailing_data"}
		}
		return &Error{Code: "invalid_json"}
	}
	return nil
}

func scanJSONValue(decoder *json.Decoder, depth int) error {
	if depth > 16 {
		return &Error{Code: "invalid_json"}
	}
	token, err := decoder.Token()
	if err != nil {
		return &Error{Code: "invalid_json"}
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return &Error{Code: "invalid_json"}
			}
			key, ok := keyToken.(string)
			if !ok {
				return &Error{Code: "invalid_json"}
			}
			if _, duplicate := seen[key]; duplicate {
				return &Error{Code: "duplicate_field"}
			}
			seen[key] = struct{}{}
			if err := scanJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return &Error{Code: "invalid_json"}
		}
	case '[':
		for decoder.More() {
			if err := scanJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return &Error{Code: "invalid_json"}
		}
	default:
		return &Error{Code: "invalid_json"}
	}
	return nil
}

func normalizeQuality(quality Quality) Quality {
	if quality.Flags == nil {
		quality.Flags = []string{}
	}
	return quality
}

func normalizeCapabilities(summary CapabilitySummary) CapabilitySummary {
	if summary.Available == nil {
		summary.Available = []string{}
	}
	if summary.Missing == nil {
		summary.Missing = []string{}
	}
	return summary
}
