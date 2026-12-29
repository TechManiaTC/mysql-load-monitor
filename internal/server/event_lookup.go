package server

import (
	"errors"
	"net/http"
	"strings"

	"mysql-load-monitor/internal/store"
)

type scopedEvent struct {
	record     store.EventRecord
	instanceID string
}

func (s *Server) loadScopedEvent(
	w http.ResponseWriter,
	r *http.Request,
	requestedInstance string,
) (scopedEvent, bool) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" || len(id) > 256 {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "event_not_found",
		})
		return scopedEvent{}, false
	}
	record, err := s.store.EventByID(r.Context(), id)
	switch {
	case err == nil:
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "event_not_found",
		})
		return scopedEvent{}, false
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "internal_error",
		})
		return scopedEvent{}, false
	}
	instanceID := eventRecordInstanceID(record)
	if instanceID == "" ||
		(requestedInstance != "" && requestedInstance != instanceID) {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "event_not_found",
		})
		return scopedEvent{}, false
	}
	return scopedEvent{
		record:     record,
		instanceID: instanceID,
	}, true
}

func eventRecordInstanceID(record store.EventRecord) string {
	if record.Event != nil {
		return record.Event.InstanceID
	}
	if record.Observation != nil {
		return record.Observation.InstanceID
	}
	return record.Current.InstanceID
}
