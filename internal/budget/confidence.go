package budget

import "mysql-load-monitor/internal/model"

func EvidenceLimitsFor(
	samplingTier string,
	protectionStage string,
) model.BudgetEvidenceLimits {
	limits := model.BudgetEvidenceLimits{
		Process:    model.BudgetConfidenceHigh,
		Activity:   model.BudgetConfidenceHigh,
		Digest:     model.BudgetConfidenceHigh,
		Lock:       model.BudgetConfidenceHigh,
		SourceText: model.BudgetConfidenceHigh,
		Statement:  model.BudgetConfidenceHigh,
		Missing:    []string{},
		Reasons:    []string{},
	}
	if samplingTier == model.BaselineSamplingSustained {
		limits.Reasons = append(limits.Reasons, model.BudgetReasonDenseExpired)
	}
	switch protectionStage {
	case model.BudgetProtectionHistoryOff:
		limits.SourceText = model.BudgetConfidenceMedium
		limits.Statement = model.BudgetConfidenceMedium
		limits.Missing = append(limits.Missing, model.BudgetReasonHistorySuspended)
		limits.Reasons = append(limits.Reasons, model.BudgetReasonHistorySuspended)
	case model.BudgetProtectionSummarySlow:
		limits.Activity = model.BudgetConfidenceMedium
		limits.Digest = model.BudgetConfidenceMedium
		limits.Lock = model.BudgetConfidenceMedium
		limits.SourceText = model.BudgetConfidenceMedium
		limits.Statement = model.BudgetConfidenceMedium
		limits.Missing = append(limits.Missing, model.BudgetReasonHistorySuspended)
		limits.Reasons = append(
			limits.Reasons,
			model.BudgetReasonHistorySuspended,
			model.BudgetReasonSummarySlowed,
			model.BudgetReasonActivitySlowed,
			model.BudgetReasonLockSlowed,
		)
	}
	limits.Reasons = appendUniqueStrings(limits.Reasons, degradeReasonsForStage(protectionStage)...)
	return limits
}

func degradeReasonsForStage(stage string) []string {
	switch stage {
	case model.BudgetProtectionHistoryOff:
		return []string{model.BudgetReasonHistorySuspended}
	case model.BudgetProtectionSummarySlow:
		return []string{
			model.BudgetReasonHistorySuspended,
			model.BudgetReasonSummarySlowed,
			model.BudgetReasonActivitySlowed,
			model.BudgetReasonLockSlowed,
		}
	default:
		return []string{}
	}
}

func appendUniqueStrings(values []string, additions ...string) []string {
	seen := make(map[string]struct{}, len(values)+len(additions))
	for _, value := range values {
		seen[value] = struct{}{}
	}
	for _, value := range additions {
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		values = append(values, value)
	}
	return values
}

func CapConfidence(
	base model.BudgetConfidence,
	class model.BudgetEvidenceClass,
	limits model.BudgetEvidenceLimits,
	evidenceAvailable bool,
) model.BudgetConfidence {
	if !evidenceAvailable || base == model.BudgetConfidenceUnknown || !validConfidence(base) {
		return model.BudgetConfidenceUnknown
	}
	capValue := confidenceCap(limits, class)
	if !validConfidence(capValue) {
		return model.BudgetConfidenceUnknown
	}
	if confidenceRank(base) > confidenceRank(capValue) {
		return capValue
	}
	return base
}

func confidenceCap(
	limits model.BudgetEvidenceLimits,
	class model.BudgetEvidenceClass,
) model.BudgetConfidence {
	switch class {
	case model.BudgetEvidenceClassProcess:
		return limits.Process
	case model.BudgetEvidenceClassActivity:
		return limits.Activity
	case model.BudgetEvidenceClassDigest:
		return limits.Digest
	case model.BudgetEvidenceClassLock:
		return limits.Lock
	case model.BudgetEvidenceClassSourceText:
		return limits.SourceText
	case model.BudgetEvidenceClassStatement:
		return limits.Statement
	default:
		return ""
	}
}

func validConfidence(value model.BudgetConfidence) bool {
	switch value {
	case model.BudgetConfidenceHigh,
		model.BudgetConfidenceMedium,
		model.BudgetConfidenceLow,
		model.BudgetConfidenceUnknown:
		return true
	default:
		return false
	}
}

func confidenceRank(value model.BudgetConfidence) int {
	switch value {
	case model.BudgetConfidenceHigh:
		return 3
	case model.BudgetConfidenceMedium:
		return 2
	case model.BudgetConfidenceLow:
		return 1
	default:
		return 0
	}
}
