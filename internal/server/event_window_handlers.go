package server

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"mysql-load-monitor/internal/store"
)

func (s *Server) handleEventWindow(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" || len(id) > 256 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "event_not_found"})
		return
	}
	filter, err := eventWindowFilterFromRequest(r, id)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_query"})
		return
	}
	window, err := s.store.EventWindow(r.Context(), filter)
	switch {
	case err == nil:
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "event_not_found"})
		return
	case errors.Is(err, store.ErrEventNotConfirmed):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "event_not_confirmed"})
		return
	case errors.Is(err, store.ErrInstanceMismatch):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "instance_mismatch"})
		return
	case errors.Is(err, store.ErrWindowExpired):
		writeJSON(w, http.StatusGone, map[string]string{"error": "window_expired"})
		return
	case errors.Is(err, store.ErrInvalidEventWindowQuery):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_query"})
		return
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	window.GeneratedAt = s.config.Now().UTC()
	writeJSON(w, http.StatusOK, window)
}

func eventWindowFilterFromRequest(
	r *http.Request,
	eventID string,
) (store.EventWindowFilter, error) {
	query := r.URL.Query()
	filter := store.EventWindowFilter{
		EventID:    eventID,
		InstanceID: strings.TrimSpace(query.Get("instance_id")),
	}
	if len(filter.InstanceID) > 128 {
		return store.EventWindowFilter{}, errors.New("invalid instance")
	}
	if raw := strings.TrimSpace(query.Get("from")); raw != "" {
		value, parseErr := time.Parse(time.RFC3339Nano, raw)
		if parseErr != nil || value.Year() < 2000 {
			return store.EventWindowFilter{}, errors.New("invalid from")
		}
		value = value.UTC()
		filter.From = &value
	}
	if raw := strings.TrimSpace(query.Get("to")); raw != "" {
		value, parseErr := time.Parse(time.RFC3339Nano, raw)
		if parseErr != nil || value.Year() < 2000 {
			return store.EventWindowFilter{}, errors.New("invalid to")
		}
		value = value.UTC()
		filter.To = &value
	}
	if filter.From != nil && filter.To != nil &&
		!filter.From.Before(*filter.To) {
		return store.EventWindowFilter{}, errors.New("invalid time range")
	}
	if raw := strings.TrimSpace(query.Get("resolution")); raw != "" &&
		!strings.EqualFold(raw, "auto") {
		resolution, parseErr := parseWindowResolution(raw)
		if parseErr != nil {
			return store.EventWindowFilter{}, parseErr
		}
		filter.ResolutionNS = resolution
	}
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		value, parseErr := strconv.Atoi(raw)
		if parseErr != nil || value <= 0 {
			return store.EventWindowFilter{}, errors.New("invalid limit")
		}
		filter.Limit = value
	}
	if raw := strings.TrimSpace(query.Get("offset")); raw != "" {
		value, parseErr := strconv.Atoi(raw)
		if parseErr != nil || value < 0 {
			return store.EventWindowFilter{}, errors.New("invalid offset")
		}
		filter.Offset = value
	}
	return filter, nil
}

func parseWindowResolution(value string) (int64, error) {
	if parsed, err := time.ParseDuration(value); err == nil {
		if parsed <= 0 {
			return 0, errors.New("invalid resolution")
		}
		return int64(parsed), nil
	}
	nanoseconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || nanoseconds <= 0 {
		return 0, errors.New("invalid resolution")
	}
	return nanoseconds, nil
}
