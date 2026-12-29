package server

import (
	"errors"
	"net/http"

	"mysql-load-monitor/internal/active"
	"mysql-load-monitor/internal/store"
)

func (s *Server) handleInstanceActive(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	data, err := s.store.LoadActiveData(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	observations := make([]active.Observation, 0, len(data.Observations))
	for _, item := range data.Observations {
		observations = append(observations, active.Observation{
			CaptureGeneration: item.CaptureGeneration,
			Sequence:          item.Sequence,
			CollectedAt:       item.CollectedAt,
			MonotonicNS:       item.MonotonicNS,
			ServerGeneration:  item.ServerGeneration,
			Observations:      item.Observations,
		})
	}
	writeJSON(w, http.StatusOK, active.Build(active.Query{
		Instance: active.Instance{
			InstanceID:     data.InstanceID,
			Alias:          data.Alias,
			InstanceNumber: data.InstanceNumber,
			TargetDatabase: data.TargetDatabase,
		},
		LatestCollectedAt: data.LatestCollectedAt,
		LatestQuality:     data.LatestQuality,
		Observations:      observations,
		Now:               s.config.Now(),
	}))
}

func (s *Server) handleInstanceRecent(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	data, err := s.store.LoadActiveData(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	observations := make([]active.Observation, 0, len(data.Observations))
	for _, item := range data.Observations {
		observations = append(observations, active.Observation{
			CaptureGeneration: item.CaptureGeneration,
			Sequence:          item.Sequence,
			CollectedAt:       item.CollectedAt,
			MonotonicNS:       item.MonotonicNS,
			ServerGeneration:  item.ServerGeneration,
			Observations:      item.Observations,
		})
	}
	writeJSON(w, http.StatusOK, active.BuildRecent(active.Query{
		Instance: active.Instance{
			InstanceID:     data.InstanceID,
			Alias:          data.Alias,
			InstanceNumber: data.InstanceNumber,
			TargetDatabase: data.TargetDatabase,
		},
		LatestCollectedAt: data.LatestCollectedAt,
		LatestQuality:     data.LatestQuality,
		Observations:      observations,
		Now:               s.config.Now(),
	}))
}
