package agent

import (
	"strings"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

func protocolCapabilityState(
	report model.CapabilityReport,
) (
	protocol.CapabilitySummary,
	[]protocol.CapabilityDetail,
	string,
) {
	details := make([]protocol.CapabilityDetail, 0, len(report.Capabilities))
	available := make([]string, 0, len(report.Capabilities))
	missing := make([]string, 0, len(report.Capabilities))
	availableCount := 0
	for _, item := range report.Capabilities {
		missingReasons := normalizeCapabilityMissing(item.Missing)
		details = append(details, protocol.CapabilityDetail{
			Name:    item.Name,
			Status:  string(item.Status),
			Missing: missingReasons,
			Impact:  capabilityImpactCode(item),
		})
		if item.Status == model.StatusAvailable {
			availableCount++
			available = append(available, item.Name)
		} else {
			missing = append(missing, item.Name)
		}
	}
	status := protocol.CapabilityStatusUnknown
	switch {
	case len(details) == 0:
	case availableCount == len(details):
		status = protocol.CapabilityStatusAvailable
	case availableCount > 0:
		status = protocol.CapabilityStatusPartial
	default:
		status = protocol.CapabilityStatusUnavailable
	}
	return protocol.CapabilitySummary{
			Status:    status,
			Available: available,
			Missing:   missing,
		},
		details,
		normalizeServerGeneration(report.Server.Generation)
}

func normalizeServerGeneration(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "unknown") {
		return ""
	}
	if index := strings.LastIndex(value, "@"); index > 0 && index < len(value)-1 {
		return value[:index] + ":" + value[index+1:]
	}
	return value
}

func normalizeCapabilityMissing(values []string) []string {
	output := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		normalized := strings.TrimSpace(value)
		switch {
		case strings.HasPrefix(normalized, "only ") &&
			strings.HasSuffix(normalized, " mapped OS TIDs visible in Agent PID namespace"):
			normalized = "partial_thread_visibility"
		case strings.HasPrefix(normalized, "only ") &&
			strings.HasSuffix(normalized, " threads have statement instrumentation"):
			normalized = "partial_thread_instrumentation"
		case strings.HasPrefix(normalized, "only ") &&
			strings.HasSuffix(normalized, " threads have statement history enabled"):
			normalized = "partial_thread_history"
		case !knownCapabilityMissing(normalized):
			normalized = "capability_reason_unavailable"
		}
		if _, duplicate := seen[normalized]; duplicate {
			continue
		}
		seen[normalized] = struct{}{}
		output = append(output, normalized)
	}
	return output
}

func knownCapabilityMissing(value string) bool {
	switch value {
	case "unsupported server version",
		"target database missing or invisible",
		"server generation unavailable",
		"performance_schema disabled",
		"statements_digest consumer or statement instruments disabled",
		"no statement summary increment observed",
		"statement current and history consumers disabled",
		"events_statements_current consumer disabled",
		"events_statements_history consumer disabled",
		"events_statements_history_long consumer disabled",
		"no threads with statement instrumentation",
		"no threads with statement history enabled",
		"partial_thread_instrumentation",
		"partial_thread_history",
		"partial_thread_visibility",
		"no per-thread statement history records observed",
		"no statement history long records observed",
		"statement timing instruments disabled",
		"no timed statement event observed",
		"no THREAD_OS_ID mapping observed",
		"PID namespace isolated from Agent",
		"PID namespace verification unsupported on non-Linux Agent",
		"PID namespace unverifiable by Agent",
		"no mapped OS TIDs visible in Agent PID namespace",
		"some threads lack THREAD_OS_ID",
		"some lock views unavailable",
		"capability_reason_unavailable":
		return true
	}
	for _, prefix := range []string{
		"statement summary probe ",
		"statement history consumer probe ",
		"statement history probe ",
		"current statements table ",
		"statement history table ",
		"statement history long table ",
		"thread instrumentation metadata ",
		"statement timing metadata probe ",
		"statement timing source probe ",
		"threads table probe ",
		"lock views ",
	} {
		if !strings.HasPrefix(value, prefix) {
			continue
		}
		suffix := strings.TrimPrefix(value, prefix)
		return suffix == "permission_denied" || suffix == "timeout" || suffix == "unavailable"
	}
	return false
}

func capabilityImpactCode(item model.Capability) string {
	if strings.EqualFold(item.ConclusionImpact, "none") {
		return protocol.CapabilityImpactNone
	}
	switch item.Name {
	case "target_binding":
		if strings.Contains(item.ConclusionImpact, "outside supported") {
			return protocol.CapabilityImpactTargetVersionUnsupported
		}
		if strings.Contains(item.ConclusionImpact, "not visible") {
			return protocol.CapabilityImpactTargetDatabaseUnavailable
		}
		return protocol.CapabilityImpactServerGenerationUnconfirmed
	case "statement_summary":
		if item.Status == model.StatusPartial {
			return protocol.CapabilityImpactSummaryUnconfirmed
		}
		return namedStatusImpact(
			item.Status,
			protocol.CapabilityImpactSummaryPermissionDenied,
			protocol.CapabilityImpactSummaryTimeout,
			protocol.CapabilityImpactSummaryDisabled,
			protocol.CapabilityImpactSummaryUnavailable,
		)
	case "statement_history":
		if item.Status == model.StatusPartial {
			return protocol.CapabilityImpactHistoryIncomplete
		}
		return namedStatusImpact(
			item.Status,
			protocol.CapabilityImpactHistoryPermissionDenied,
			protocol.CapabilityImpactHistoryTimeout,
			protocol.CapabilityImpactHistoryDisabled,
			protocol.CapabilityImpactHistoryUnavailable,
		)
	case "statement_timing":
		if item.Status == model.StatusPartial {
			return protocol.CapabilityImpactTimingUnconfirmed
		}
		return namedStatusImpact(
			item.Status,
			protocol.CapabilityImpactTimingPermissionDenied,
			protocol.CapabilityImpactTimingTimeout,
			protocol.CapabilityImpactTimingDisabled,
			protocol.CapabilityImpactTimingUnavailable,
		)
	case "thread_mapping":
		switch {
		case strings.Contains(item.ConclusionImpact, "isolated PID namespace"):
			return protocol.CapabilityImpactThreadMappingIsolated
		case strings.Contains(item.ConclusionImpact, "non-Linux"):
			return protocol.CapabilityImpactThreadMappingPlatform
		case strings.Contains(item.ConclusionImpact, "cannot be verified"):
			return protocol.CapabilityImpactThreadMappingUnverifiable
		case strings.Contains(item.ConclusionImpact, "No mapped MySQL OS TIDs"):
			return protocol.CapabilityImpactThreadMappingNoVisibleTID
		case strings.Contains(item.ConclusionImpact, "No MySQL threads map"):
			return protocol.CapabilityImpactThreadMappingNoOSTID
		case item.Status == model.StatusPartial:
			if strings.Contains(item.ConclusionImpact, "lack THREAD_OS_ID") {
				return protocol.CapabilityImpactThreadMappingPartial
			}
			return protocol.CapabilityImpactThreadMappingPartialCoverage
		default:
			return namedStatusImpact(
				item.Status,
				protocol.CapabilityImpactThreadMappingPermissionDenied,
				protocol.CapabilityImpactThreadMappingTimeout,
				protocol.CapabilityImpactThreadMappingDisabled,
				protocol.CapabilityImpactThreadMappingUnavailable,
			)
		}
	case "lock_visibility":
		if item.Status == model.StatusPartial {
			return protocol.CapabilityImpactLockPartial
		}
		return namedStatusImpact(
			item.Status,
			protocol.CapabilityImpactLockPermissionDenied,
			protocol.CapabilityImpactLockTimeout,
			protocol.CapabilityImpactLockUnavailable,
			protocol.CapabilityImpactLockUnavailable,
		)
	default:
		return protocol.CapabilityImpactServerGenerationUnconfirmed
	}
}

func namedStatusImpact(
	status model.CapabilityStatus,
	permissionDenied string,
	timeout string,
	disabled string,
	unavailable string,
) string {
	switch status {
	case model.StatusPermissionDenied:
		return permissionDenied
	case model.StatusTimeout:
		return timeout
	case model.StatusDisabled:
		return disabled
	default:
		return unavailable
	}
}
