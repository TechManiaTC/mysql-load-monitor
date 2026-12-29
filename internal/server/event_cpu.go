package server

import (
	"errors"
	"net/http"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
)

const eventCPUSchemaVersion = "loadmon.event_cpu.v1"

var (
	errEventCPUFocusInstanceMismatch = errors.New(
		"event CPU focus instance mismatch",
	)
)

type eventCPUDocument struct {
	SchemaVersion string               `json:"schema_version"`
	GeneratedAt   string               `json:"generated_at"`
	Confirmed     bool                 `json:"confirmed"`
	EventID       string               `json:"event_id"`
	InstanceID    string               `json:"instance_id"`
	Current       lifecycle.CPUReading `json:"current"`
	History       lifecycle.CPUHistory `json:"history"`
	Focus         model.CPUFocus       `json:"focus"`
	Missing       []string             `json:"missing"`
}

func (s *Server) handleEventCPU(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{
			"error": "unauthenticated",
		})
		return
	}
	requestedInstance, err := eventInstanceFilterFromRequest(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid_query",
		})
		return
	}
	event, ok := s.loadScopedEvent(w, r, requestedInstance)
	if !ok {
		return
	}
	document, err := buildEventCPUDocument(
		event,
		s.config.Now().UTC(),
	)
	switch {
	case err == nil:
	case errors.Is(err, errEventCPUFocusInstanceMismatch):
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "event_not_found",
		})
		return
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "internal_error",
		})
		return
	}
	writeJSON(w, http.StatusOK, document)
}

func buildEventCPUDocument(
	event scopedEvent,
	generatedAt time.Time,
) (eventCPUDocument, error) {
	record := event.record
	instanceID := event.instanceID
	document := eventCPUDocument{
		SchemaVersion: eventCPUSchemaVersion,
		GeneratedAt:   generatedAt.UTC().Format(time.RFC3339Nano),
		Confirmed:     record.Confirmed && record.Event != nil,
		InstanceID:    instanceID,
		Current:       record.Current.CPU,
		History:       lifecycle.CPUHistory{},
		Focus:         emptyEventCPUFocus(instanceID, ""),
		Missing:       []string{},
	}
	if !document.Confirmed || record.Event == nil {
		if record.Observation != nil {
			document.EventID = record.Observation.ID
		}
		document.Missing = append(
			document.Missing,
			"event_not_confirmed",
			model.CPUFocusReasonUnavailable,
		)
		if document.Current.ObservedAt == nil {
			document.Missing = append(
				document.Missing,
				model.CPUFocusReasonCPUUnavailable,
			)
		}
		return document, nil
	}
	confirmedEvent := record.Event
	document.EventID = confirmedEvent.ID
	document.History = confirmedEvent.History.CPU
	if confirmedEvent.History.CPUFocus == nil {
		document.Focus = emptyEventCPUFocus(
			instanceID,
			confirmedEvent.CaptureGeneration,
		)
		document.Missing = append(
			document.Missing,
			model.CPUFocusReasonUnavailable,
		)
	} else {
		focus := *confirmedEvent.History.CPUFocus
		if focus.InstanceID != "" && focus.InstanceID != instanceID {
			return eventCPUDocument{}, errEventCPUFocusInstanceMismatch
		}
		document.Focus = focus
	}
	if document.Current.ObservedAt == nil {
		document.Missing = append(
			document.Missing,
			model.CPUFocusReasonCPUUnavailable,
		)
	}
	document.Missing = uniqueEventCPUStrings(document.Missing)
	return document, nil
}

func emptyEventCPUFocus(instanceID, captureGeneration string) model.CPUFocus {
	cpuStream := model.ReportStreamQuality{
		Stream:  model.ReportStreamCPU,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	attributionStream := model.ReportStreamQuality{
		Stream:  model.ReportStreamAttribution,
		State:   model.ReportStreamStateNotProvided,
		Status:  model.QualityUnavailable,
		Flags:   []string{},
		Missing: []string{},
	}
	return model.CPUFocus{
		SchemaVersion:     model.CPUFocusSchemaVersion,
		RuleVersion:       model.CPUFocusRuleVersion,
		InstanceID:        instanceID,
		CaptureGeneration: captureGeneration,
		Quality: model.CPUFocusQuality{
			Status:      model.QualityUnavailable,
			Flags:       []string{},
			Missing:     []string{model.CPUFocusReasonUnavailable},
			CPU:         cpuStream,
			Attribution: attributionStream,
		},
		CandidateGroups:   []model.CPUFocusCandidateGroup{},
		UnknownCandidates: []model.CPUFocusUnknownCandidate{},
	}
}

func uniqueEventCPUStrings(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}
