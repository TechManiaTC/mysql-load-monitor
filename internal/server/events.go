package server

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/store"
)

type eventsDocument struct {
	SchemaVersion string                        `json:"schema_version"`
	GeneratedAt   string                        `json:"generated_at"`
	Summary       eventsSummary                 `json:"summary"`
	Events        []lifecycle.EventSummary      `json:"events"`
	Observations  []lifecycle.ObservationRecord `json:"observations"`
}

type eventsSummary struct {
	Events       int `json:"events"`
	ActiveEvents int `json:"active_events"`
	Observations int `json:"observations"`
}

type eventDocument struct {
	SchemaVersion string                       `json:"schema_version"`
	GeneratedAt   string                       `json:"generated_at"`
	Confirmed     bool                         `json:"confirmed"`
	Event         *lifecycle.Event             `json:"event,omitempty"`
	Observation   *lifecycle.ObservationRecord `json:"observation,omitempty"`
	Current       lifecycle.CurrentState       `json:"current"`
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	filter, err := eventFilterFromRequest(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_query"})
		return
	}
	list, err := s.store.ListEvents(r.Context(), filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	writeJSON(w, http.StatusOK, eventsDocument{
		SchemaVersion: "loadmon.events.v1",
		GeneratedAt:   s.config.Now().UTC().Format(time.RFC3339Nano),
		Summary: eventsSummary{
			Events:       len(list.Events),
			ActiveEvents: list.ActiveEvents,
			Observations: len(list.Observations),
		},
		Events:       list.Events,
		Observations: list.Observations,
	})
}

func (s *Server) handleEvent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	requestedInstance, err := eventInstanceFilterFromRequest(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_query"})
		return
	}
	event, ok := s.loadScopedEvent(w, r, requestedInstance)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, eventDocument{
		SchemaVersion: "loadmon.event.v1",
		GeneratedAt:   s.config.Now().UTC().Format(time.RFC3339Nano),
		Confirmed:     event.record.Confirmed,
		Event:         event.record.Event,
		Observation:   event.record.Observation,
		Current:       event.record.Current,
	})
}

var allowedEventQueryKeys = map[string]struct{}{
	"instance_id": {},
}

func eventInstanceFilterFromRequest(r *http.Request) (string, error) {
	values := r.URL.Query()
	for key, list := range values {
		if _, ok := allowedEventQueryKeys[key]; !ok ||
			len(list) != 1 {
			return "", errors.New("invalid query key")
		}
	}
	instanceID := strings.TrimSpace(values.Get("instance_id"))
	if len(instanceID) > 256 {
		return "", errors.New("invalid instance")
	}
	return instanceID, nil
}

func eventFilterFromRequest(r *http.Request) (store.EventFilter, error) {
	query := r.URL.Query()
	filter := store.EventFilter{
		InstanceID: strings.TrimSpace(query.Get("instance_id")),
		State:      strings.TrimSpace(query.Get("state")),
	}
	if filter.State != "" &&
		filter.State != model.BaselineEventActive &&
		filter.State != model.BaselineEventRecovered {
		return store.EventFilter{}, errors.New("invalid state")
	}
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 {
			return store.EventFilter{}, errors.New("invalid limit")
		}
		filter.Limit = value
	}
	if raw := strings.TrimSpace(query.Get("offset")); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 {
			return store.EventFilter{}, errors.New("invalid offset")
		}
		filter.Offset = value
	}
	return filter, nil
}
