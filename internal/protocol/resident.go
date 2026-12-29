package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

const (
	CapabilityStatusDisabled         = "disabled"
	CapabilityStatusPermissionDenied = "permission_denied"
	CapabilityStatusTimeout          = "timeout"
)

const (
	CapabilityImpactNone                          = "none"
	CapabilityImpactTargetVersionUnsupported      = "target_version_unsupported"
	CapabilityImpactTargetDatabaseUnavailable     = "target_database_unavailable"
	CapabilityImpactServerGenerationUnconfirmed   = "server_generation_unconfirmed"
	CapabilityImpactSummaryUnavailable            = "statement_summary_unavailable"
	CapabilityImpactSummaryPermissionDenied       = "statement_summary_permission_denied"
	CapabilityImpactSummaryTimeout                = "statement_summary_timeout"
	CapabilityImpactSummaryDisabled               = "statement_summary_disabled"
	CapabilityImpactSummaryUnconfirmed            = "statement_summary_unconfirmed"
	CapabilityImpactHistoryUnavailable            = "statement_history_unavailable"
	CapabilityImpactHistoryPermissionDenied       = "statement_history_permission_denied"
	CapabilityImpactHistoryTimeout                = "statement_history_timeout"
	CapabilityImpactHistoryDisabled               = "statement_history_disabled"
	CapabilityImpactHistoryIncomplete             = "statement_history_incomplete"
	CapabilityImpactTimingUnavailable             = "statement_timing_unavailable"
	CapabilityImpactTimingPermissionDenied        = "statement_timing_permission_denied"
	CapabilityImpactTimingTimeout                 = "statement_timing_timeout"
	CapabilityImpactTimingDisabled                = "statement_timing_disabled"
	CapabilityImpactTimingUnconfirmed             = "statement_timing_unconfirmed"
	CapabilityImpactThreadMappingUnavailable      = "thread_mapping_unavailable"
	CapabilityImpactThreadMappingPermissionDenied = "thread_mapping_permission_denied"
	CapabilityImpactThreadMappingTimeout          = "thread_mapping_timeout"
	CapabilityImpactThreadMappingDisabled         = "thread_mapping_disabled"
	CapabilityImpactThreadMappingIsolated         = "thread_mapping_pid_isolated"
	CapabilityImpactThreadMappingPlatform         = "thread_mapping_platform_unsupported"
	CapabilityImpactThreadMappingUnverifiable     = "thread_mapping_unverifiable"
	CapabilityImpactThreadMappingNoOSTID          = "thread_mapping_no_os_tid"
	CapabilityImpactThreadMappingNoVisibleTID     = "thread_mapping_no_visible_tid"
	CapabilityImpactThreadMappingPartial          = "thread_mapping_partial"
	CapabilityImpactThreadMappingPartialCoverage  = "thread_mapping_partial_coverage"
	CapabilityImpactLockUnavailable               = "lock_visibility_unavailable"
	CapabilityImpactLockPermissionDenied          = "lock_visibility_permission_denied"
	CapabilityImpactLockTimeout                   = "lock_visibility_timeout"
	CapabilityImpactLockPartial                   = "lock_visibility_partial"
)

const (
	BudgetStatusNormal      = "normal"
	BudgetStatusDownshifted = "downshifted"
	BudgetStatusStopped     = "stopped"

	BudgetTierNormal    = model.BaselineSamplingNormal
	BudgetTierElevated  = model.BaselineSamplingElevated
	BudgetTierSustained = model.BaselineSamplingSustained
	BudgetTierDegraded  = model.BaselineSamplingDegraded

	BudgetProtectionNormal      = model.BudgetProtectionNormal
	BudgetProtectionHistoryOff  = model.BudgetProtectionHistoryOff
	BudgetProtectionSummarySlow = model.BudgetProtectionSummarySlow
	BudgetProtectionStopped     = "stopped"

	BudgetReasonExhausted = "budget_exhausted"
)

const (
	MaxCapabilityDetails          = 16
	MaxCapabilityMissingPerItem   = 16
	MaxBudgetReasons              = 32
	MaxBudgetStoppedTasks         = 16
	MaxDigestObservationEntries   = 64
	MaxSourceObservations         = 64
	MaxSignalTransactions         = 64
	MaxSignalLockWaits            = 128
	MaxSignalMetadataLocks        = 32
	MaxSignalMetadataCounts       = 16
	MaxAttributionThreads         = 64
	MaxAttributionStatements      = 32
	MaxObservationDiagnosticItems = 64
)

type CapabilityDetail struct {
	Name    string   `json:"name"`
	Status  string   `json:"status"`
	Missing []string `json:"missing"`
	Impact  string   `json:"impact"`
}

type BudgetState struct {
	Status          string   `json:"status"`
	SamplingTier    string   `json:"sampling_tier"`
	ProtectionStage string   `json:"protection_stage"`
	Degraded        bool     `json:"degraded"`
	Stopped         bool     `json:"stopped"`
	StoppedTasks    []string `json:"stopped_tasks"`
	Reasons         []string `json:"reasons"`
	NextIntervalNS  int64    `json:"next_interval_ns"`
}

type Observations struct {
	ServerGeneration string                  `json:"server_generation,omitempty"`
	CPU              *model.CPUSample        `json:"cpu,omitempty"`
	Digest           *model.DigestSample     `json:"digest,omitempty"`
	Source           *model.SourceSample     `json:"source,omitempty"`
	Signal           *model.SignalSample     `json:"signal,omitempty"`
	Attribution      *model.AttributionRound `json:"attribution,omitempty"`
	Application      *AppObservation         `json:"application,omitempty"`
}

func normalizeCapabilityDetails(details []CapabilityDetail) []CapabilityDetail {
	if len(details) == 0 {
		return nil
	}
	output := make([]CapabilityDetail, len(details))
	for index, detail := range details {
		output[index] = detail
		if detail.Missing == nil {
			output[index].Missing = []string{}
		} else {
			output[index].Missing = append([]string{}, detail.Missing...)
		}
	}
	return output
}

func normalizeBudgetState(state *BudgetState) *BudgetState {
	if state == nil {
		return nil
	}
	output := *state
	if output.StoppedTasks == nil {
		output.StoppedTasks = []string{}
	} else {
		output.StoppedTasks = append([]string{}, output.StoppedTasks...)
	}
	if output.Reasons == nil {
		output.Reasons = []string{}
	} else {
		output.Reasons = append([]string{}, output.Reasons...)
	}
	return &output
}

func validateCapabilityDetails(details []CapabilityDetail, requiredNonEmpty bool) error {
	if len(details) == 0 {
		if requiredNonEmpty {
			return &Error{Code: "invalid_capability_details"}
		}
		return nil
	}
	if len(details) > MaxCapabilityDetails {
		return &Error{Code: "invalid_capability_details"}
	}
	seen := make(map[string]struct{}, len(details))
	for _, detail := range details {
		if _, ok := allowedCapabilities[detail.Name]; !ok {
			return &Error{Code: "invalid_capability_details"}
		}
		if _, duplicate := seen[detail.Name]; duplicate {
			return &Error{Code: "invalid_capability_details"}
		}
		seen[detail.Name] = struct{}{}
		if _, ok := allowedCapabilityDetailStatuses[detail.Status]; !ok {
			return &Error{Code: "invalid_capability_details"}
		}
		if _, ok := allowedCapabilityImpacts[detail.Impact]; !ok {
			return &Error{Code: "invalid_capability_details"}
		}
		if len(detail.Missing) > MaxCapabilityMissingPerItem {
			return &Error{Code: "invalid_capability_details"}
		}
		missingSeen := make(map[string]struct{}, len(detail.Missing))
		for _, missing := range detail.Missing {
			if _, ok := allowedCapabilityMissing[missing]; !ok {
				return &Error{Code: "invalid_capability_details"}
			}
			if _, duplicate := missingSeen[missing]; duplicate {
				return &Error{Code: "invalid_capability_details"}
			}
			missingSeen[missing] = struct{}{}
		}
	}
	return nil
}

func validateBudgetState(state *BudgetState) error {
	if state == nil {
		return nil
	}
	if _, ok := allowedBudgetStatuses[state.Status]; !ok {
		return &Error{Code: "invalid_budget_state"}
	}
	if _, ok := allowedBudgetTiers[state.SamplingTier]; !ok {
		return &Error{Code: "invalid_budget_state"}
	}
	if _, ok := allowedBudgetProtectionStages[state.ProtectionStage]; !ok {
		return &Error{Code: "invalid_budget_state"}
	}
	if state.NextIntervalNS < 0 ||
		len(state.Reasons) > MaxBudgetReasons ||
		len(state.StoppedTasks) > MaxBudgetStoppedTasks {
		return &Error{Code: "invalid_budget_state"}
	}
	if state.Status == BudgetStatusStopped && !state.Stopped {
		return &Error{Code: "invalid_budget_state"}
	}
	if state.Status == BudgetStatusNormal && (state.Degraded || state.Stopped) {
		return &Error{Code: "invalid_budget_state"}
	}
	if len(state.StoppedTasks) > 0 && !state.Stopped {
		return &Error{Code: "invalid_budget_state"}
	}
	if !uniqueAllowedStrings(state.Reasons, allowedBudgetReasons) {
		return &Error{Code: "invalid_budget_state"}
	}
	if !uniqueAllowedStrings(state.StoppedTasks, allowedBudgetStoppedTasks) {
		return &Error{Code: "invalid_budget_state"}
	}
	return nil
}

func validateObservations(observations *Observations, receivedAt time.Time) error {
	if observations == nil {
		return nil
	}
	if observations.ServerGeneration != "" &&
		!validIdentifier(observations.ServerGeneration, 160) {
		return &Error{Code: "invalid_observations"}
	}
	if observations.CPU == nil &&
		observations.Digest == nil &&
		observations.Source == nil &&
		observations.Signal == nil &&
		observations.Attribution == nil &&
		observations.Application == nil {
		return &Error{Code: "invalid_observations"}
	}
	if err := validateAppObservation(observations.Application, receivedAt); err != nil {
		return err
	}
	if !validObservationDiagnostics(observations) {
		return &Error{Code: "invalid_observations"}
	}
	if observations.Digest != nil &&
		len(observations.Digest.Entries) > MaxDigestObservationEntries {
		return &Error{Code: "invalid_observations"}
	}
	if observations.Source != nil &&
		len(observations.Source.Observations) > MaxSourceObservations {
		return &Error{Code: "invalid_observations"}
	}
	if observations.Signal != nil {
		signal := observations.Signal
		if len(signal.Transactions) > MaxSignalTransactions ||
			len(signal.RowLockWaits) > MaxSignalLockWaits ||
			len(signal.MetadataLocks) > MaxSignalMetadataLocks {
			return &Error{Code: "invalid_observations"}
		}
		for _, object := range signal.MetadataLocks {
			if len(object.Pending) > MaxSignalMetadataCounts ||
				len(object.Granted) > MaxSignalMetadataCounts {
				return &Error{Code: "invalid_observations"}
			}
		}
	}
	if observations.Attribution != nil {
		round := observations.Attribution
		if len(round.Pre.Threads) > MaxAttributionThreads ||
			len(round.Post.Threads) > MaxAttributionThreads ||
			len(round.Activity.Threads) > MaxAttributionThreads {
			return &Error{Code: "invalid_observations"}
		}
		for _, thread := range round.Activity.Threads {
			if len(thread.Statements) > MaxAttributionStatements ||
				len(thread.History) > MaxAttributionStatements {
				return &Error{Code: "invalid_observations"}
			}
		}
	}

	sampleTimes := make([]time.Time, 0, 5)
	if observations.CPU != nil {
		cpu := observations.CPU
		if err := record.ValidateCPU(model.CPUReplayRecord{
			SchemaVersion:       model.CPUSchemaVersion,
			RuleVersion:         model.CPURuleVersion,
			InstanceID:          "protocol-validation",
			CaptureGeneration:   "protocol-validation",
			RequestedIntervalNS: 1,
			Samples:             []model.CPUSample{*cpu},
		}); err != nil {
			return &Error{Code: "invalid_observations"}
		}
		sampleTimes = append(sampleTimes, cpu.CapturedAt)
	}
	if observations.Digest != nil {
		digest := observations.Digest
		if err := record.ValidateDigest(model.DigestReplayRecord{
			SchemaVersion:       model.DigestSchemaVersion,
			RuleVersion:         model.DigestRuleVersion,
			InstanceID:          "protocol-validation",
			CaptureGeneration:   "protocol-validation",
			TargetDatabase:      "protocol_validation",
			RequestedIntervalNS: 1,
			Samples:             []model.DigestSample{*digest},
		}); err != nil {
			return &Error{Code: "invalid_observations"}
		}
		sampleTimes = append(sampleTimes, digest.CapturedAt)
	}
	if observations.Source != nil {
		source := observations.Source
		if err := record.ValidateSource(model.SourceReplayRecord{
			SchemaVersion:       model.SourceSchemaVersion,
			RuleVersion:         model.SourceRuleVersion,
			InstanceID:          "protocol-validation",
			CaptureGeneration:   "protocol-validation",
			TargetDatabase:      "protocol_validation",
			RequestedIntervalNS: 1,
			Samples:             []model.SourceSample{*source},
		}); err != nil {
			return &Error{Code: "invalid_observations"}
		}
		sampleTimes = append(sampleTimes, source.CapturedAt)
	}
	if observations.Signal != nil {
		signal := observations.Signal
		if err := record.ValidateSignal(model.SignalReplayRecord{
			SchemaVersion:       model.SignalSchemaVersion,
			RuleVersion:         model.SignalRuleVersion,
			InstanceID:          "protocol-validation",
			CaptureGeneration:   "protocol-validation",
			RequestedIntervalNS: 1,
			Samples:             []model.SignalSample{*signal},
		}); err != nil {
			return &Error{Code: "invalid_observations"}
		}
		sampleTimes = append(sampleTimes, signal.CapturedAt)
	}
	if observations.Attribution != nil {
		round := observations.Attribution
		if err := record.ValidateAttribution(model.AttributionReplayRecord{
			SchemaVersion:       model.AttributionSchemaVersion,
			RuleVersion:         model.AttributionRuleVersion,
			InstanceID:          "protocol-validation",
			CaptureGeneration:   "protocol-validation",
			RequestedIntervalNS: 1,
			Rounds:              []model.AttributionRound{*round},
		}); err != nil {
			return &Error{Code: "invalid_observations"}
		}
		sampleTimes = append(sampleTimes,
			round.Pre.CapturedAt,
			round.Activity.CapturedAt,
			round.Post.CapturedAt,
		)
	}
	if observations.Application != nil {
		sampleTimes = append(sampleTimes, observations.Application.AttemptedAt)
	}
	for _, capturedAt := range sampleTimes {
		utc := capturedAt.UTC()
		if utc.Year() < minCollectedYear ||
			(!receivedAt.IsZero() && utc.After(receivedAt.Add(maxFutureClockSkew))) {
			return &Error{Code: "invalid_observations"}
		}
	}
	return nil
}

func validObservationDiagnostics(observations *Observations) bool {
	withinLimit := func(values []string) bool {
		return len(values) <= MaxObservationDiagnosticItems
	}
	if cpu := observations.CPU; cpu != nil {
		if !withinLimit(cpu.Quality.Flags) ||
			!withinLimit(cpu.Quality.Missing) ||
			!withinLimit(cpu.Capacity.Missing) {
			return false
		}
	}
	if digest := observations.Digest; digest != nil {
		if !withinLimit(digest.Quality.Flags) ||
			!withinLimit(digest.Quality.Missing) {
			return false
		}
	}
	if source := observations.Source; source != nil {
		if !withinLimit(source.Quality.Flags) ||
			!withinLimit(source.Quality.Missing) {
			return false
		}
	}
	if signal := observations.Signal; signal != nil {
		if !withinLimit(signal.Quality.Flags) ||
			!withinLimit(signal.Quality.Missing) {
			return false
		}
	}
	if round := observations.Attribution; round != nil {
		for _, snapshot := range []model.ThreadSnapshot{round.Pre, round.Post} {
			if !withinLimit(snapshot.Quality.Flags) ||
				!withinLimit(snapshot.Quality.Missing) {
				return false
			}
			for _, thread := range snapshot.Threads {
				if !withinLimit(thread.Missing) {
					return false
				}
			}
		}
		if !withinLimit(round.Activity.Quality.Flags) ||
			!withinLimit(round.Activity.Quality.Missing) {
			return false
		}
	}
	return true
}

func decodeCapabilityDetails(raw json.RawMessage) ([]CapabilityDetail, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, &Error{Code: "invalid_capability_details"}
	}
	var details []CapabilityDetail
	if err := decodeStrictTyped(trimmed, &details, "invalid_capability_details"); err != nil {
		return nil, err
	}
	if err := validateCapabilityDetails(details, true); err != nil {
		return nil, err
	}
	return normalizeCapabilityDetails(details), nil
}

func decodeBudgetState(raw json.RawMessage) (*BudgetState, error) {
	var state BudgetState
	if err := decodeStrictTyped(raw, &state, "invalid_budget_state"); err != nil {
		return nil, err
	}
	if err := validateBudgetState(&state); err != nil {
		return nil, err
	}
	return normalizeBudgetState(&state), nil
}

func decodeObservations(raw json.RawMessage) (*Observations, error) {
	var observations Observations
	if err := decodeStrictTyped(raw, &observations, "invalid_observations"); err != nil {
		return nil, err
	}
	if err := validateObservations(&observations, time.Time{}); err != nil {
		return nil, err
	}
	return &observations, nil
}

func decodeStrictTyped(raw json.RawMessage, target any, invalidCode string) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return &Error{Code: invalidCode}
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		if strings.Contains(err.Error(), "unknown field") {
			return &Error{Code: "unknown_field"}
		}
		return &Error{Code: invalidCode}
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return &Error{Code: invalidCode}
	}
	return nil
}

func uniqueAllowedStrings(values []string, allowed map[string]struct{}) bool {
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, ok := allowed[value]; !ok {
			return false
		}
		if _, duplicate := seen[value]; duplicate {
			return false
		}
		seen[value] = struct{}{}
	}
	return true
}

var allowedCapabilityDetailStatuses = map[string]struct{}{
	CapabilityStatusAvailable:        {},
	CapabilityStatusPartial:          {},
	CapabilityStatusDisabled:         {},
	CapabilityStatusPermissionDenied: {},
	CapabilityStatusTimeout:          {},
	CapabilityStatusUnavailable:      {},
	CapabilityStatusUnknown:          {},
}

var allowedCapabilityImpacts = map[string]struct{}{
	CapabilityImpactNone:                          {},
	CapabilityImpactTargetVersionUnsupported:      {},
	CapabilityImpactTargetDatabaseUnavailable:     {},
	CapabilityImpactServerGenerationUnconfirmed:   {},
	CapabilityImpactSummaryUnavailable:            {},
	CapabilityImpactSummaryPermissionDenied:       {},
	CapabilityImpactSummaryTimeout:                {},
	CapabilityImpactSummaryDisabled:               {},
	CapabilityImpactSummaryUnconfirmed:            {},
	CapabilityImpactHistoryUnavailable:            {},
	CapabilityImpactHistoryPermissionDenied:       {},
	CapabilityImpactHistoryTimeout:                {},
	CapabilityImpactHistoryDisabled:               {},
	CapabilityImpactHistoryIncomplete:             {},
	CapabilityImpactTimingUnavailable:             {},
	CapabilityImpactTimingPermissionDenied:        {},
	CapabilityImpactTimingTimeout:                 {},
	CapabilityImpactTimingDisabled:                {},
	CapabilityImpactTimingUnconfirmed:             {},
	CapabilityImpactThreadMappingUnavailable:      {},
	CapabilityImpactThreadMappingPermissionDenied: {},
	CapabilityImpactThreadMappingTimeout:          {},
	CapabilityImpactThreadMappingDisabled:         {},
	CapabilityImpactThreadMappingIsolated:         {},
	CapabilityImpactThreadMappingPlatform:         {},
	CapabilityImpactThreadMappingUnverifiable:     {},
	CapabilityImpactThreadMappingNoOSTID:          {},
	CapabilityImpactThreadMappingNoVisibleTID:     {},
	CapabilityImpactThreadMappingPartial:          {},
	CapabilityImpactThreadMappingPartialCoverage:  {},
	CapabilityImpactLockUnavailable:               {},
	CapabilityImpactLockPermissionDenied:          {},
	CapabilityImpactLockTimeout:                   {},
	CapabilityImpactLockPartial:                   {},
}

func capabilityMissingVariants(prefix string, suffixes ...string) map[string]struct{} {
	output := make(map[string]struct{}, len(suffixes))
	for _, suffix := range suffixes {
		output[prefix+suffix] = struct{}{}
	}
	return output
}

func mergeStringSets(sets ...map[string]struct{}) map[string]struct{} {
	output := make(map[string]struct{})
	for _, set := range sets {
		for value := range set {
			output[value] = struct{}{}
		}
	}
	return output
}

var allowedCapabilityMissing = mergeStringSets(
	map[string]struct{}{
		"unsupported server version":                                   {},
		"target database missing or invisible":                         {},
		"server generation unavailable":                                {},
		"performance_schema disabled":                                  {},
		"statements_digest consumer or statement instruments disabled": {},
		"no statement summary increment observed":                      {},
		"statement current and history consumers disabled":             {},
		"events_statements_current consumer disabled":                  {},
		"events_statements_history consumer disabled":                  {},
		"events_statements_history_long consumer disabled":             {},
		"no threads with statement instrumentation":                    {},
		"no threads with statement history enabled":                    {},
		"partial_thread_instrumentation":                               {},
		"partial_thread_history":                                       {},
		"partial_thread_visibility":                                    {},
		"no per-thread statement history records observed":             {},
		"no statement history long records observed":                   {},
		"statement timing instruments disabled":                        {},
		"no timed statement event observed":                            {},
		"no THREAD_OS_ID mapping observed":                             {},
		"PID namespace isolated from Agent":                            {},
		"PID namespace verification unsupported on non-Linux Agent":    {},
		"PID namespace unverifiable by Agent":                          {},
		"no mapped OS TIDs visible in Agent PID namespace":             {},
		"some threads lack THREAD_OS_ID":                               {},
		"some lock views unavailable":                                  {},
		"capability_reason_unavailable":                                {},
	},
	capabilityMissingVariants("statement summary probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement history consumer probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement history probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("current statements table ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement history table ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement history long table ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("thread instrumentation metadata ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement timing metadata probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("statement timing source probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("threads table probe ", "permission_denied", "timeout", "unavailable"),
	capabilityMissingVariants("lock views ", "permission_denied", "timeout", "unavailable"),
)

var allowedBudgetStatuses = map[string]struct{}{
	BudgetStatusNormal:      {},
	BudgetStatusDownshifted: {},
	BudgetStatusStopped:     {},
}

var allowedBudgetTiers = map[string]struct{}{
	BudgetTierNormal:    {},
	BudgetTierElevated:  {},
	BudgetTierSustained: {},
	BudgetTierDegraded:  {},
}

var allowedBudgetProtectionStages = map[string]struct{}{
	BudgetProtectionNormal:      {},
	BudgetProtectionHistoryOff:  {},
	BudgetProtectionSummarySlow: {},
	BudgetProtectionStopped:     {},
}

var allowedBudgetReasons = map[string]struct{}{
	model.BudgetReasonInFlight:         {},
	model.BudgetReasonAfterTimeout:     {},
	model.BudgetReasonTaskTimeout:      {},
	model.BudgetReasonTaskError:        {},
	model.BudgetReasonMetricsMissing:   {},
	model.BudgetReasonSlowPair:         {},
	model.BudgetReasonBudgetRecovered:  {},
	model.BudgetReasonTriggerEntered:   {},
	model.BudgetReasonTriggerCleared:   {},
	model.BudgetReasonDenseExpired:     {},
	model.BudgetReasonHistorySuspended: {},
	model.BudgetReasonSummarySlowed:    {},
	model.BudgetReasonActivitySlowed:   {},
	model.BudgetReasonLockSlowed:       {},
	BudgetReasonExhausted:              {},
}

var allowedBudgetStoppedTasks = map[string]struct{}{
	model.BudgetTaskProcess:  {},
	model.BudgetTaskActivity: {},
	model.BudgetTaskGlobal:   {},
	model.BudgetTaskDigest:   {},
	model.BudgetTaskHistory:  {},
	model.BudgetTaskLock:     {},
}
