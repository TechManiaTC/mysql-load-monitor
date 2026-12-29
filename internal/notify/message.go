package notify

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/navigation"
	"mysql-load-monitor/internal/store"
)

var errInvalidMessage = errors.New("notify: invalid message")

func buildMessage(job store.NotificationJob, panelOrigin string) (Message, error) {
	if panelOrigin == "" ||
		!validNotificationKind(job.Kind) ||
		!validNotificationAlias(job.InstanceAlias) {
		return Message{}, errInvalidMessage
	}
	eventPath := navigation.EventPath(job.EventID, job.InstanceID)
	if eventPath == "" {
		return Message{}, errInvalidMessage
	}
	observedAt := job.ObservedAt
	if observedAt.IsZero() {
		switch job.Kind {
		case lifecycle.NotificationIntentStarted:
			observedAt = job.Event.ConfirmedAt
		case lifecycle.NotificationIntentRecovered:
			if job.Event.RecoveredAt != nil {
				observedAt = *job.Event.RecoveredAt
			}
		}
	}
	if observedAt.IsZero() {
		return Message{}, errInvalidMessage
	}
	heading := "事件开始"
	if job.Kind == lifecycle.NotificationIntentRecovered {
		heading = "事件恢复"
	}
	var text strings.Builder
	text.WriteString(heading)
	text.WriteByte('\n')
	text.WriteString("实例：")
	text.WriteString(strings.TrimSpace(job.InstanceAlias))
	text.WriteByte('\n')
	text.WriteString("时间：")
	text.WriteString(observedAt.UTC().Format(time.RFC3339Nano))
	text.WriteByte('\n')
	text.WriteString("症状：")
	text.WriteString(strings.Join(eventSymptomLabels(job.Event), "、"))
	text.WriteByte('\n')
	text.WriteString("当前置信度：")
	text.WriteString(confidenceLabel(eventConfidence(job.Event)))
	text.WriteByte('\n')
	text.WriteString("事件编号：")
	text.WriteString(job.EventID)
	text.WriteByte('\n')
	text.WriteString("现场：")
	text.WriteString(panelOrigin)
	text.WriteString(eventPath)
	return Message{
		EventID: job.EventID,
		Kind:    job.Kind,
		Text:    text.String(),
	}, nil
}

func normalizePanelOrigin(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return "", errors.New("notify: invalid panel origin")
	}
	for _, character := range raw {
		if unicode.IsControl(character) || unicode.IsSpace(character) {
			return "", errors.New("notify: invalid panel origin")
		}
	}
	parsed, err := url.Parse(raw)
	if err != nil ||
		!strings.EqualFold(parsed.Scheme, "https") ||
		parsed.Host == "" ||
		parsed.User != nil ||
		parsed.RawQuery != "" ||
		parsed.Fragment != "" ||
		(parsed.Path != "" && parsed.Path != "/") ||
		parsed.Opaque != "" {
		return "", errors.New("notify: invalid panel origin")
	}
	hostname := strings.ToLower(parsed.Hostname())
	if !validPanelHostname(hostname) {
		return "", errors.New("notify: invalid panel origin")
	}
	port := parsed.Port()
	if port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number <= 0 || number > 65535 {
			return "", errors.New("notify: invalid panel origin")
		}
	} else if strings.Contains(parsed.Host, ":") {
		return "", errors.New("notify: invalid panel origin")
	}
	return "https://" + strings.ToLower(parsed.Host), nil
}

func ValidatePanelOrigin(raw string) (string, error) {
	return normalizePanelOrigin(raw)
}

func validPanelHostname(host string) bool {
	if host == "" ||
		len(host) > 253 ||
		host == "localhost" ||
		strings.HasSuffix(host, ".localhost") ||
		net.ParseIP(host) != nil ||
		!strings.Contains(host, ".") {
		return false
	}
	labels := strings.Split(host, ".")
	if numericHostLabel(labels[len(labels)-1]) {
		return false
	}
	for _, label := range labels {
		if label == "" || len(label) > 63 ||
			label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for index := 0; index < len(label); index++ {
			current := label[index]
			if (current >= 'a' && current <= 'z') ||
				(current >= '0' && current <= '9') ||
				current == '-' {
				continue
			}
			return false
		}
	}
	return true
}

func numericHostLabel(label string) bool {
	if label == "" {
		return false
	}
	digits := label
	base := 10
	if strings.HasPrefix(label, "0x") {
		digits = label[2:]
		base = 16
	}
	if digits == "" {
		return false
	}
	for index := 0; index < len(digits); index++ {
		current := digits[index]
		if current >= '0' && current <= '9' {
			continue
		}
		if base == 16 && current >= 'a' && current <= 'f' {
			continue
		}
		return false
	}
	return true
}

func validNotificationAlias(value string) bool {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || len(trimmed) > 128 || !utf8.ValidString(trimmed) {
		return false
	}
	for _, character := range trimmed {
		if unicode.IsControl(character) {
			return false
		}
	}
	return true
}

func validNotificationKind(kind string) bool {
	return kind == lifecycle.NotificationIntentStarted ||
		kind == lifecycle.NotificationIntentRecovered
}

func eventSymptomLabels(event lifecycle.Event) []string {
	labels := []string{}
	seen := map[string]bool{}
	appendSymptom := func(kind string) {
		if seen[kind] {
			return
		}
		label, ok := symptomLabels[kind]
		if !ok {
			return
		}
		seen[kind] = true
		labels = append(labels, label)
	}
	appendSymptom(event.Symptom)
	for _, branch := range event.Branches {
		appendSymptom(branch.Kind)
	}
	if len(labels) == 0 {
		labels = append(labels, symptomLabels["unknown"])
	}
	return labels
}

func eventConfidence(event lifecycle.Event) string {
	groups := [][]model.DiagnosisAssessment{
		event.History.Roles.PressureSources,
		event.History.Roles.AffectedParties,
		event.History.Roles.Amplifiers,
		event.History.Roles.Unknown,
	}
	for _, group := range groups {
		best := ""
		bestRank := 0
		found := false
		for _, assessment := range group {
			rank := confidenceRank(assessment.Confidence)
			if rank >= 0 && (!found || rank > bestRank) {
				found = true
				bestRank = rank
				best = assessment.Confidence
			}
		}
		if found {
			return best
		}
	}
	return model.DiagnosisConfidenceUnknown
}

func confidenceRank(value string) int {
	switch value {
	case model.DiagnosisConfidenceHigh:
		return 3
	case model.DiagnosisConfidenceMedium:
		return 2
	case model.DiagnosisConfidenceLow:
		return 1
	case model.DiagnosisConfidenceUnknown:
		return 0
	default:
		return -1
	}
}

func confidenceLabel(value string) string {
	switch value {
	case model.DiagnosisConfidenceHigh:
		return "高"
	case model.DiagnosisConfidenceMedium:
		return "中"
	case model.DiagnosisConfidenceLow:
		return "低"
	default:
		return "未知"
	}
}

var symptomLabels = map[string]string{
	model.BaselineBranchCPU:        "CPU 持续异常",
	model.BaselineBranchLock:       "锁等待",
	model.BaselineBranchConnection: "连接压力",
	model.BaselineBranchIO:         "I/O 压力",
	model.BaselineBranchWorkload:   "工作量变化",
	model.BaselineBranchAppPool:    "应用取连接受阻",
	model.BaselineBranchAppThreads: "应用请求线程压力",
	"unknown":                      "未知症状",
}
