package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/notify"
	overviewdomain "mysql-load-monitor/internal/overview"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/store"
)

type Config struct {
	DatabasePath         string
	SessionTTL           time.Duration
	Now                  func() time.Time
	CookieSecure         bool
	IngestRateLimit      int
	DiskFree             func(string) (uint64, error)
	MaintenanceInterval  time.Duration
	MaintenanceBatchSize int
	MaintenanceTicker    func(time.Duration) (<-chan time.Time, func())
	NotificationConfig   notify.RunnerConfig
	NotificationProvider notify.Provider
}

type Server struct {
	config             Config
	store              *store.Store
	dummyHash          []byte
	rateLimiter        *ingestRateLimiter
	notificationRunner *notify.Runner
}

func Open(config Config) (*Server, error) {
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.SessionTTL <= 0 {
		config.SessionTTL = 8 * time.Hour
	}
	if config.IngestRateLimit <= 0 {
		config.IngestRateLimit = 10
	}
	if config.MaintenanceInterval <= 0 {
		config.MaintenanceInterval = store.DefaultMaintenanceInterval
	}
	if config.MaintenanceBatchSize <= 0 {
		config.MaintenanceBatchSize = store.DefaultMaintenanceBatchSize
	}
	persistentStore, err := store.Open(store.Config{
		DatabasePath: config.DatabasePath,
		Now:          config.Now,
		DiskFree:     config.DiskFree,
	})
	if err != nil {
		return nil, err
	}
	notificationRunner, err := notify.NewRunner(
		persistentStore,
		config.NotificationProvider,
		config.NotificationConfig,
	)
	if err != nil {
		_ = persistentStore.Close()
		return nil, err
	}
	dummyHash, err := bcrypt.GenerateFromPassword([]byte("loadmon-invalid-user-placeholder"), bcrypt.DefaultCost)
	if err != nil {
		_ = persistentStore.Close()
		return nil, err
	}
	return &Server{
		config:             config,
		store:              persistentStore,
		dummyHash:          dummyHash,
		rateLimiter:        newIngestRateLimiter(config.IngestRateLimit),
		notificationRunner: notificationRunner,
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/session", s.handleLogin)
	mux.HandleFunc("GET /api/session", s.handleSession)
	mux.HandleFunc("DELETE /api/session", s.handleLogout)
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("GET /api/events/{id}", s.handleEvent)
	mux.HandleFunc("GET /api/events/{id}/cpu", s.handleEventCPU)
	mux.HandleFunc("GET /api/events/{id}/sql", s.handleEventSQL)
	mux.HandleFunc("GET /api/events/{id}/sources", s.handleEventSources)
	mux.HandleFunc("GET /api/events/{id}/window", s.handleEventWindow)
	mux.HandleFunc("GET /api/instances/{id}/active", s.handleInstanceActive)
	mux.HandleFunc("GET /api/instances/{id}/recent", s.handleInstanceRecent)
	mux.HandleFunc("POST /api/agent/heartbeat", s.handleAgentHeartbeat)
	mux.HandleFunc("GET /login", s.handleLoginPage)
	mux.HandleFunc("GET /assets/", s.handleAsset)
	mux.HandleFunc("GET /favicon.svg", s.handleFavicon)
	mux.HandleFunc("GET /events/{id}", s.handleProtectedEventPage)
	mux.HandleFunc("GET /events/{id}/replay", s.handleProtectedEventPage)
	mux.HandleFunc("GET /{$}", s.handleProtectedRoot)
	return withSecurityHeaders(mux)
}

func (s *Server) Close() error {
	if s.store == nil {
		return nil
	}
	return s.store.Close()
}

func (s *Server) RunNotifications(ctx context.Context) error {
	return s.notificationRunner.RunLoop(ctx)
}

func (s *Server) RunNotificationsOnce(ctx context.Context) (notify.RunReport, error) {
	return s.notificationRunner.RunOnce(ctx)
}

func (s *Server) NotificationStatus(ctx context.Context) (notify.Status, error) {
	return s.notificationRunner.Status(ctx)
}

type overviewDocument struct {
	SchemaVersion string                   `json:"schema_version"`
	GeneratedAt   string                   `json:"generated_at"`
	Summary       overviewSummary          `json:"summary"`
	Instances     []overviewInstance       `json:"instances"`
	Events        []lifecycle.EventSummary `json:"events"`
}

type overviewSummary struct {
	Instances             int `json:"instances"`
	ActiveEvents          int `json:"active_events"`
	AbnormalInstances     int `json:"abnormal_instances"`
	NormalInstances       int `json:"normal_instances"`
	OfflineInstances      int `json:"offline_instances"`
	StaleInstances        int `json:"stale_instances"`
	RecoveredInstances    int `json:"recovered_instances"`
	NeverSampledInstances int `json:"never_sampled_instances"`
}

type overviewInstance struct {
	InstanceID         string                             `json:"instance_id"`
	Alias              string                             `json:"alias"`
	InstanceNumber     string                             `json:"instance_number"`
	TargetDatabase     string                             `json:"target_database"`
	Status             string                             `json:"status"`
	StatusReason       string                             `json:"status_reason"`
	LastCollectedAt    *string                            `json:"last_collected_at"`
	LastObservationAt  *string                            `json:"last_observation_at"`
	LastReceivedAt     *string                            `json:"last_received_at"`
	CaptureGeneration  *string                            `json:"capture_generation"`
	Sequence           *int64                             `json:"sequence"`
	Quality            *protocol.Quality                  `json:"quality"`
	CapabilitySummary  *protocol.CapabilitySummary        `json:"capability_summary"`
	CapabilityDetails  []protocol.CapabilityDetail        `json:"capability_details"`
	BudgetState        *protocol.BudgetState              `json:"budget_state"`
	Current            *lifecycle.CurrentState            `json:"current,omitempty"`
	ActiveEvent        *lifecycle.EventSummary            `json:"active_event,omitempty"`
	RecentEvent        *lifecycle.EventSummary            `json:"recent_event,omitempty"`
	LastRecoveredEvent *lifecycle.EventSummary            `json:"last_recovered_event,omitempty"`
	Trend              overviewdomain.Trend               `json:"trend"`
	Gaps               []overviewdomain.Gap               `json:"gaps"`
	SamplingQuality    overviewdomain.SamplingQuality     `json:"sampling_quality"`
	ApplicationSummary *overviewdomain.ApplicationSummary `json:"application_summary,omitempty"`
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	now := s.config.Now().UTC()
	trendSince := now.Add(
		-time.Duration(overviewdomain.TrendWindowMinutes)*time.Minute - time.Minute,
	)
	snapshot, err := s.store.OverviewSnapshot(r.Context(), trendSince)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	storedInstances := snapshot.Instances
	storedBatches := snapshot.Batches
	batchesByInstance := make(map[string][]overviewdomain.Batch, len(storedInstances))
	for _, stored := range storedBatches {
		batchesByInstance[stored.InstanceID] = append(
			batchesByInstance[stored.InstanceID],
			overviewdomain.Batch{
				CaptureGeneration: stored.CaptureGeneration,
				Sequence:          stored.Sequence,
				CollectedAt:       stored.CollectedAt,
				MonotonicNS:       stored.MonotonicNS,
				Quality:           stored.Quality,
				Observations:      stored.Observations,
			},
		)
	}
	activeByInstance := make(map[string]lifecycle.EventSummary)
	recentByInstance := make(map[string]lifecycle.EventSummary)
	recoveredByInstance := make(map[string]lifecycle.EventSummary)
	for _, event := range snapshot.OverviewEvents {
		if event.State == model.BaselineEventActive {
			if existing, ok := activeByInstance[event.InstanceID]; !ok ||
				event.StartedAt.After(existing.StartedAt) ||
				(event.StartedAt.Equal(existing.StartedAt) &&
					event.ConfirmedAt.After(existing.ConfirmedAt)) {
				activeByInstance[event.InstanceID] = event
			}
		}
		if existing, ok := recentByInstance[event.InstanceID]; !ok ||
			event.StartedAt.After(existing.StartedAt) ||
			(event.StartedAt.Equal(existing.StartedAt) &&
				event.ConfirmedAt.After(existing.ConfirmedAt)) {
			recentByInstance[event.InstanceID] = event
		}
		if event.State == model.BaselineEventRecovered && event.RecoveredAt != nil {
			if existing, ok := recoveredByInstance[event.InstanceID]; !ok ||
				event.RecoveredAt.After(*existing.RecoveredAt) ||
				(event.RecoveredAt.Equal(*existing.RecoveredAt) &&
					event.StartedAt.After(existing.StartedAt)) {
				recoveredByInstance[event.InstanceID] = event
			}
		}
	}
	instances := make([]overviewInstance, 0, len(storedInstances))
	summary := overviewSummary{
		Instances:    len(storedInstances),
		ActiveEvents: snapshot.ActiveEvents,
	}
	for _, stored := range storedInstances {
		instance := overviewInstance{
			InstanceID:        stored.InstanceID,
			Alias:             stored.Alias,
			InstanceNumber:    stored.InstanceNumber,
			TargetDatabase:    stored.TargetDatabase,
			CapabilityDetails: []protocol.CapabilityDetail{},
		}
		if stored.Latest != nil {
			collectedAt := stored.Latest.CollectedAt.UTC().Format(time.RFC3339Nano)
			receivedAt := stored.Latest.ReceivedAt.UTC().Format(time.RFC3339Nano)
			generation := stored.Latest.CaptureGeneration
			sequence := stored.Latest.Sequence
			quality := stored.Latest.Quality
			capabilities := stored.Latest.CapabilitySummary
			instance.LastCollectedAt = &collectedAt
			instance.LastReceivedAt = &receivedAt
			instance.CaptureGeneration = &generation
			instance.Sequence = &sequence
			instance.Quality = &quality
			instance.CapabilitySummary = &capabilities
			if stored.Latest.LastObservationAt != nil {
				lastObservationAt := stored.Latest.LastObservationAt.UTC().Format(time.RFC3339Nano)
				instance.LastObservationAt = &lastObservationAt
			}
			if len(stored.Latest.CapabilityDetails) > 0 {
				instance.CapabilityDetails = append(
					[]protocol.CapabilityDetail{},
					stored.Latest.CapabilityDetails...,
				)
			}
			instance.BudgetState = stored.Latest.BudgetState
		}
		if current, ok := snapshot.CurrentStates[stored.InstanceID]; ok {
			copyValue := current
			instance.Current = &copyValue
		}
		if active, ok := activeByInstance[stored.InstanceID]; ok {
			copyValue := active
			instance.ActiveEvent = &copyValue
		}
		if recent, ok := recentByInstance[stored.InstanceID]; ok {
			copyValue := recent
			instance.RecentEvent = &copyValue
		}
		if recovered, ok := recoveredByInstance[stored.InstanceID]; ok {
			copyValue := recovered
			instance.LastRecoveredEvent = &copyValue
		}
		var latestCollectedAt, latestObservationAt *time.Time
		var latestQuality *protocol.Quality
		if stored.Latest != nil {
			collectedAt := stored.Latest.CollectedAt
			latestCollectedAt = &collectedAt
			latestQuality = &stored.Latest.Quality
			latestObservationAt = stored.Latest.LastObservationAt
		}
		analysis := overviewdomain.Analyze(overviewdomain.Input{
			Now:                 now,
			InstanceID:          stored.InstanceID,
			TargetDatabase:      stored.TargetDatabase,
			LatestCollectedAt:   latestCollectedAt,
			LatestObservationAt: latestObservationAt,
			LatestQuality:       latestQuality,
			Current:             instance.Current,
			ActiveEvent:         instance.ActiveEvent,
			LastRecoveredEvent:  instance.LastRecoveredEvent,
			Batches:             batchesByInstance[stored.InstanceID],
		})
		instance.Status = analysis.Status
		instance.StatusReason = analysis.StatusReason
		instance.Trend = analysis.Trend
		instance.Gaps = analysis.Gaps
		instance.SamplingQuality = analysis.SamplingQuality
		instance.ApplicationSummary = analysis.ApplicationSummary
		switch instance.Status {
		case overviewdomain.StatusAbnormal:
			summary.AbnormalInstances++
		case overviewdomain.StatusNormal:
			summary.NormalInstances++
		case overviewdomain.StatusOffline:
			summary.OfflineInstances++
		case overviewdomain.StatusStale:
			summary.StaleInstances++
		case overviewdomain.StatusRecovered:
			summary.RecoveredInstances++
		case overviewdomain.StatusNeverSampled:
			summary.NeverSampledInstances++
		}
		instances = append(instances, instance)
	}
	writeJSON(w, http.StatusOK, overviewDocument{
		SchemaVersion: "loadmon.overview.v1",
		GeneratedAt:   now.Format(time.RFC3339Nano),
		Summary:       summary,
		Instances:     instances,
		Events:        snapshot.Events,
	})
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type sessionDocument struct {
	Username  string `json:"username"`
	ExpiresAt string `json:"expires_at"`
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var request loginRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_request"})
		return
	}
	userID, ok := s.authenticateUser(r.Context(), request.Username, request.Password)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid_credentials"})
		return
	}
	if existing, err := r.Cookie(sessionCookieName); err == nil {
		_ = s.deleteSession(r.Context(), existing.Value)
	}
	token, expiresAt, err := s.createSession(r.Context(), userID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    token,
		Path:     "/",
		Expires:  expiresAt,
		MaxAge:   int(s.config.SessionTTL.Seconds()),
		HttpOnly: true,
		Secure:   s.config.CookieSecure,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, sessionDocument{
		Username:  strings.TrimSpace(request.Username),
		ExpiresAt: expiresAt.UTC().Format(time.RFC3339Nano),
	})
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	session, ok := s.authenticateRequest(r)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	writeJSON(w, http.StatusOK, sessionDocument{
		Username:  session.username,
		ExpiresAt: session.expiresAt.UTC().Format(time.RFC3339Nano),
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if cookie, err := r.Cookie(sessionCookieName); err == nil {
		_ = s.deleteSession(r.Context(), cookie.Value)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		Expires:  time.Unix(0, 0).UTC(),
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   s.config.CookieSecure,
		SameSite: http.SameSiteStrictMode,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) authenticateRequest(r *http.Request) (authenticatedSession, bool) {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return authenticatedSession{}, false
	}
	session, err := s.lookupSession(r.Context(), cookie.Value)
	if err != nil {
		return authenticatedSession{}, false
	}
	return session, true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("multiple JSON values")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; object-src 'none'")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Frame-Options", "DENY")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
		header.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}
