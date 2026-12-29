package appprobe

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/capture"
)

const (
	SchemaVersion    = "1"
	RuleVersion      = "app-probe-v1"
	DefaultInterval  = 10 * time.Second
	RequestTimeout   = 2 * time.Second
	MaxBackoff       = 60 * time.Second
	MaxResponseBytes = 2 << 20
	InterruptAfter   = 30 * time.Second
)

type Status string

const (
	StatusDisabled         Status = "disabled"
	StatusAvailable        Status = "available"
	StatusPartial          Status = "partial"
	StatusHealthOnly       Status = "health_only"
	StatusPermissionDenied Status = "permission_denied"
	StatusTimeout          Status = "timeout"
	StatusResponseTooLarge Status = "response_too_large"
	StatusRedirectBlocked  Status = "redirect_blocked"
	StatusUnavailable      Status = "unavailable"
)

type Freshness string

const (
	FreshnessNeverAvailable Freshness = "never_available"
	FreshnessCurrent        Freshness = "current"
	FreshnessStale          Freshness = "stale"
	FreshnessInterrupted    Freshness = "interrupted"
)

type Snapshot struct {
	SchemaVersion  string         `json:"schema_version"`
	RuleVersion    string         `json:"rule_version"`
	Application    string         `json:"application,omitempty"`
	TargetDatabase string         `json:"target_database,omitempty"`
	Enabled        bool           `json:"enabled"`
	Status         Status         `json:"status"`
	Freshness      Freshness      `json:"freshness"`
	AttemptedAt    time.Time      `json:"attempted_at"`
	MonotonicNS    int64          `json:"monotonic_ns"`
	LastSuccessAt  *time.Time     `json:"last_success_at,omitempty"`
	Groups         Groups         `json:"groups"`
	Pools          []PoolSummary  `json:"pools,omitempty"`
	Tomcat         *TomcatMetrics `json:"tomcat,omitempty"`
	JVM            *JVMMetrics    `json:"jvm,omitempty"`
	HTTP           *HTTPMetrics   `json:"http,omitempty"`
}

type Clock interface {
	Now() (time.Time, int64)
	Wait(context.Context, time.Duration) error
}

type Options struct {
	Clock          Clock
	HTTPClient     *http.Client
	Samples        int
	Enabled        func() bool
	IdleInterval   time.Duration
	OnAttemptStart func(AttemptStart)
	OnAttempt      func(Attempt)
}

type AttemptStart struct {
	StartedAt          time.Time
	StartedMonotonicNS int64
}

type Attempt struct {
	StartedAt          time.Time
	StartedMonotonicNS int64
	LatencyNS          int64
	ResponseBytes      int64
	Failed             bool
	Status             Status
}

func Run(
	ctx context.Context,
	config Config,
	options Options,
	emit func(Snapshot) error,
) error {
	if emit == nil {
		return ErrSinkRequired
	}
	if options.Samples < 0 {
		return ErrInvalidOptions
	}
	if options.IdleInterval <= 0 {
		options.IdleInterval = 50 * time.Millisecond
	}
	clock := options.Clock
	if clock == nil {
		clock = capture.NewSystemClock()
	}
	if !config.Enabled {
		attemptedAt, monotonicNS := clock.Now()
		disabled := GroupSummary{
			Status:    GroupDisabled,
			Freshness: FreshnessNeverAvailable,
		}
		return emit(Snapshot{
			SchemaVersion: SchemaVersion,
			RuleVersion:   RuleVersion,
			Enabled:       false,
			Status:        StatusDisabled,
			Freshness:     FreshnessNeverAvailable,
			AttemptedAt:   attemptedAt.UTC(),
			MonotonicNS:   monotonicNS,
			Groups: Groups{
				HikariCP: disabled,
				Tomcat:   disabled,
				JVM:      disabled,
				HTTP:     disabled,
			},
		})
	}
	if err := validateConfig(config); err != nil {
		return err
	}
	credential, err := loadCredential(config.Auth)
	if err != nil {
		return ErrInvalidConfig
	}
	client, err := secureHTTPClient(options.HTTPClient)
	if err != nil {
		return ErrInvalidConfig
	}
	delay := DefaultInterval
	state := probeState{}
	completed := 0
	for options.Samples == 0 || completed < options.Samples {
		if err := ctx.Err(); err != nil {
			return err
		}
		if options.Enabled != nil && !options.Enabled() {
			if err := clock.Wait(ctx, options.IdleInterval); err != nil {
				return err
			}
			continue
		}
		attemptedAt, monotonicNS := clock.Now()
		if options.OnAttemptStart != nil {
			options.OnAttemptStart(AttemptStart{
				StartedAt:          attemptedAt.UTC(),
				StartedMonotonicNS: monotonicNS,
			})
		}
		result := probeOnce(ctx, config, credential, client)
		_, finishedMonotonicNS := clock.Now()
		if err := ctx.Err(); err != nil {
			return err
		}
		if options.OnAttempt != nil {
			latencyNS := finishedMonotonicNS - monotonicNS
			if latencyNS < 0 {
				latencyNS = 0
			}
			options.OnAttempt(Attempt{
				StartedAt:          attemptedAt.UTC(),
				StartedMonotonicNS: monotonicNS,
				LatencyNS:          latencyNS,
				ResponseBytes:      result.responseBytes,
				Failed:             !result.response,
				Status:             result.status,
			})
		}
		snapshot, ok := buildSnapshot(config, result, &state, attemptedAt, monotonicNS)
		snapshot.SchemaVersion = SchemaVersion
		snapshot.RuleVersion = RuleVersion
		snapshot.Application = config.Application
		snapshot.TargetDatabase = config.TargetDatabase
		snapshot.Enabled = true
		snapshot.AttemptedAt = attemptedAt.UTC()
		snapshot.MonotonicNS = monotonicNS
		if ok {
			snapshot.Freshness = FreshnessCurrent
			delay = DefaultInterval
		} else {
			snapshot.Freshness = freshnessFor(
				state.lastSuccessAt,
				state.lastSuccessMonotonic,
				monotonicNS,
			)
			snapshot.LastSuccessAt = state.lastSuccessAt
			delay = min(delay*2, MaxBackoff)
		}
		if err := emit(snapshot); err != nil {
			return err
		}
		completed++
		if options.Samples > 0 && completed >= options.Samples {
			break
		}
		if err := clock.Wait(ctx, delay); err != nil {
			return err
		}
	}
	return nil
}

type availabilityTrack struct {
	lastSuccessAt        *time.Time
	lastSuccessMonotonic int64
}

type probeState struct {
	lastSuccessAt        *time.Time
	lastSuccessMonotonic int64
	hikari               availabilityTrack
	tomcat               availabilityTrack
	jvm                  availabilityTrack
	http                 availabilityTrack
}

type attemptResult struct {
	status        Status
	response      bool
	responseBytes int64
	parsed        parsedMetrics
}

type credential struct {
	kind     string
	token    string
	username string
	password string
}

func loadCredential(ref AuthRef) (credential, error) {
	switch ref.Type {
	case "bearer":
		token, err := readSecret(ref.TokenFile)
		if err != nil || strings.ContainsAny(token, " \t\r\n") {
			return credential{}, ErrInvalidConfig
		}
		return credential{kind: "bearer", token: token}, nil
	case "basic":
		username, err := readSecret(ref.UsernameFile)
		if err != nil || strings.ContainsAny(username, ":\r\n") {
			return credential{}, ErrInvalidConfig
		}
		password, err := readSecret(ref.PasswordFile)
		if err != nil {
			return credential{}, ErrInvalidConfig
		}
		return credential{
			kind:     "basic",
			username: username,
			password: password,
		}, nil
	default:
		return credential{}, ErrInvalidConfig
	}
}

func readSecret(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || len(data) > 4096 {
		return "", ErrInvalidConfig
	}
	value := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if value == "" {
		return "", ErrInvalidConfig
	}
	for index := 0; index < len(value); index++ {
		if value[index] == '\r' || value[index] == '\n' || value[index] == 0 {
			return "", ErrInvalidConfig
		}
	}
	return value, nil
}

func secureHTTPClient(base *http.Client) (*http.Client, error) {
	var transport *http.Transport
	if base != nil && base.Transport != nil {
		existing, ok := base.Transport.(*http.Transport)
		if !ok {
			return nil, ErrInvalidConfig
		}
		transport = existing.Clone()
	} else {
		existing, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, ErrInvalidConfig
		}
		transport = existing.Clone()
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if transport.TLSClientConfig != nil {
		tlsConfig = transport.TLSClientConfig.Clone()
		if tlsConfig.MinVersion < tls.VersionTLS12 {
			tlsConfig.MinVersion = tls.VersionTLS12
		}
	}
	tlsConfig.InsecureSkipVerify = false
	transport.TLSClientConfig = tlsConfig
	transport.Proxy = nil
	transport.DisableCompression = false
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

func probeOnce(
	ctx context.Context,
	config Config,
	auth credential,
	client *http.Client,
) attemptResult {
	requestCtx, cancel := context.WithTimeout(ctx, RequestTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, config.Endpoint, nil)
	if err != nil {
		return attemptResult{status: StatusUnavailable}
	}
	request.Header.Set("Accept", "text/plain, application/json")
	switch auth.kind {
	case "bearer":
		request.Header.Set("Authorization", "Bearer "+auth.token)
	case "basic":
		request.SetBasicAuth(auth.username, auth.password)
	}
	response, err := client.Do(request)
	if err != nil {
		return attemptResult{status: requestFailureStatus(requestCtx, err)}
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return attemptResult{status: StatusPermissionDenied}
	case http.StatusMultipleChoices,
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusNotModified,
		http.StatusUseProxy,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect:
		return attemptResult{status: StatusRedirectBlocked}
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return attemptResult{status: StatusUnavailable}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, MaxResponseBytes+1))
	if err != nil {
		return attemptResult{status: requestFailureStatus(requestCtx, err)}
	}
	if len(body) > MaxResponseBytes {
		return attemptResult{status: StatusResponseTooLarge}
	}
	if errors.Is(requestCtx.Err(), context.DeadlineExceeded) {
		return attemptResult{status: StatusTimeout}
	}
	parsed := parsePrometheusMetrics(body, targetPoolBindings(config))
	if isHealthyJSON(body) {
		parsed.health = true
	}
	if errors.Is(requestCtx.Err(), context.DeadlineExceeded) {
		return attemptResult{status: StatusTimeout}
	}
	return attemptResult{
		response:      true,
		responseBytes: int64(len(body)),
		parsed:        parsed,
	}
}

func requestFailureStatus(ctx context.Context, err error) Status {
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return StatusTimeout
	}
	return StatusUnavailable
}

func targetPoolBindings(config Config) []PoolBinding {
	bindings := make([]PoolBinding, 0, len(config.Pools))
	for _, binding := range config.Pools {
		if binding.TargetDatabase == config.TargetDatabase {
			bindings = append(bindings, binding)
		}
	}
	return bindings
}

func buildSnapshot(
	config Config,
	result attemptResult,
	state *probeState,
	attemptedAt time.Time,
	monotonicNS int64,
) (Snapshot, bool) {
	snapshot := Snapshot{}
	if !result.response {
		snapshot.Status = result.status
		snapshot.Groups = Groups{
			HikariCP: unavailableGroup(state.hikari, monotonicNS),
			Tomcat:   unavailableGroup(state.tomcat, monotonicNS),
			JVM:      unavailableGroup(state.jvm, monotonicNS),
			HTTP:     unavailableGroup(state.http, monotonicNS),
		}
		snapshot.LastSuccessAt = state.lastSuccessAt
		return snapshot, false
	}

	pools, hikariStatus := buildPools(config, result.parsed)
	tomcat, tomcatStatus := buildTomcat(config, result.parsed)
	jvm, jvmStatus := buildJVM(result.parsed)
	httpMetrics, httpStatus := buildHTTP(result.parsed)
	snapshot.Pools = pools
	if groupPresent(tomcatStatus) {
		snapshot.Tomcat = tomcat
	}
	if groupPresent(jvmStatus) {
		snapshot.JVM = jvm
	}
	if groupPresent(httpStatus) {
		snapshot.HTTP = httpMetrics
	}
	snapshot.Groups = Groups{
		HikariCP: currentGroup(hikariStatus, &state.hikari, attemptedAt, monotonicNS),
		Tomcat:   currentGroup(tomcatStatus, &state.tomcat, attemptedAt, monotonicNS),
		JVM:      currentGroup(jvmStatus, &state.jvm, attemptedAt, monotonicNS),
		HTTP:     currentGroup(httpStatus, &state.http, attemptedAt, monotonicNS),
	}
	present := 0
	allAvailable := true
	for _, group := range []GroupSummary{
		snapshot.Groups.HikariCP,
		snapshot.Groups.Tomcat,
		snapshot.Groups.JVM,
		snapshot.Groups.HTTP,
	} {
		if group.Status == GroupAvailable || group.Status == GroupPartial {
			present++
		}
		if group.Status != GroupAvailable {
			allAvailable = false
		}
	}
	switch {
	case allAvailable:
		snapshot.Status = StatusAvailable
	case present > 0:
		snapshot.Status = StatusPartial
	case result.parsed.health:
		snapshot.Status = StatusHealthOnly
	default:
		snapshot.Status = StatusUnavailable
		return snapshot, false
	}
	last := attemptedAt.UTC()
	state.lastSuccessAt = &last
	state.lastSuccessMonotonic = monotonicNS
	snapshot.LastSuccessAt = state.lastSuccessAt
	return snapshot, true
}

func currentGroup(
	status GroupStatus,
	track *availabilityTrack,
	attemptedAt time.Time,
	monotonicNS int64,
) GroupSummary {
	if status == GroupAvailable || status == GroupPartial {
		last := attemptedAt.UTC()
		track.lastSuccessAt = &last
		track.lastSuccessMonotonic = monotonicNS
		return GroupSummary{
			Status:        status,
			Freshness:     FreshnessCurrent,
			LastSuccessAt: track.lastSuccessAt,
		}
	}
	return GroupSummary{
		Status:        GroupMissing,
		Freshness:     freshnessFor(track.lastSuccessAt, track.lastSuccessMonotonic, monotonicNS),
		LastSuccessAt: track.lastSuccessAt,
	}
}

func unavailableGroup(track availabilityTrack, monotonicNS int64) GroupSummary {
	return GroupSummary{
		Status:        GroupUnavailable,
		Freshness:     freshnessFor(track.lastSuccessAt, track.lastSuccessMonotonic, monotonicNS),
		LastSuccessAt: track.lastSuccessAt,
	}
}

func groupPresent(status GroupStatus) bool {
	return status == GroupAvailable || status == GroupPartial
}

func buildPools(
	config Config,
	parsed parsedMetrics,
) ([]PoolSummary, GroupStatus) {
	summaries := make([]PoolSummary, 0, len(config.Pools))
	present := 0
	allAvailable := true
	for _, binding := range config.Pools {
		if binding.TargetDatabase != config.TargetDatabase {
			continue
		}
		summary := PoolSummary{
			Alias:          binding.Alias,
			TargetDatabase: binding.TargetDatabase,
			Mapping:        PoolUnmatched,
			Status:         GroupMissing,
		}
		pool := parsed.pools[binding.MetricPool]
		if pool != nil {
			ambiguous := false
			for _, field := range pool.fields {
				if field.ambiguous {
					ambiguous = true
					break
				}
			}
			if ambiguous {
				summary.Mapping = PoolAmbiguous
				summary.Status = GroupUnavailable
			} else {
				summary.Mapping = PoolMatched
				count := 0
				count += assignPoolValue(&summary.Active, pool.fields["active"])
				count += assignPoolValue(&summary.Idle, pool.fields["idle"])
				count += assignPoolValue(&summary.Max, pool.fields["max"])
				count += assignPoolValue(&summary.Pending, pool.fields["pending"])
				count += assignPoolValue(&summary.TimeoutTotal, pool.fields["timeout_total"])
				count += assignPoolValue(&summary.AcquireCount, pool.fields["acquire_count"])
				count += assignPoolValue(&summary.AcquireSeconds, pool.fields["acquire_seconds"])
				count += assignPoolValue(&summary.UsageCount, pool.fields["usage_count"])
				count += assignPoolValue(&summary.UsageSeconds, pool.fields["usage_seconds"])
				if count == 0 {
					summary.Mapping = PoolUnmatched
				} else if count == len(hikariFields) {
					summary.Status = GroupAvailable
				} else {
					summary.Status = GroupPartial
				}
			}
		}
		if groupPresent(summary.Status) {
			present++
		}
		if summary.Status != GroupAvailable {
			allAvailable = false
		}
		summaries = append(summaries, summary)
	}
	switch {
	case present == 0:
		return summaries, GroupMissing
	case allAvailable:
		return summaries, GroupAvailable
	default:
		return summaries, GroupPartial
	}
}

func assignPoolValue(target **float64, field *parsedField) int {
	if field == nil || field.ambiguous || field.seen != 1 {
		return 0
	}
	value := field.value
	*target = &value
	return 1
}

func buildTomcat(
	config Config,
	parsed parsedMetrics,
) (*TomcatMetrics, GroupStatus) {
	if config.BusinessConnector == "" {
		return nil, GroupMissing
	}
	connector := parsed.tomcat[config.BusinessConnector]
	if connector == nil {
		return nil, GroupMissing
	}
	for _, field := range connector.fields {
		if field.ambiguous {
			return nil, GroupMissing
		}
	}
	metrics := &TomcatMetrics{Scope: MetricScopeBusiness}
	count := 0
	if busy, ok := singleFieldValue(connector.fields["busy"]); ok {
		metrics.BusyThreads = &busy
		count++
	}
	if maximum, ok := singleFieldValue(connector.fields["max"]); ok {
		metrics.MaxThreads = &maximum
		count++
	}
	switch count {
	case 0:
		return nil, GroupMissing
	case 2:
		return metrics, GroupAvailable
	default:
		return metrics, GroupPartial
	}
}

func buildJVM(parsed parsedMetrics) (*JVMMetrics, GroupStatus) {
	metrics := &JVMMetrics{}
	count := 0
	if value, ok := singleFieldValue(&parsed.jvm.start); ok {
		metrics.StartTimeSeconds = &value
		count++
	}
	if value, ok := singleFieldValue(&parsed.jvm.cpu); ok {
		metrics.CPUUsage = &value
		count++
	}
	if parsed.jvm.heapCount > 0 && !math.IsInf(parsed.jvm.heapSum, 0) {
		value := parsed.jvm.heapSum
		metrics.HeapUsedBytes = &value
		count++
	}
	if parsed.jvm.gcSeen > 0 && !math.IsInf(parsed.jvm.gcCount, 0) {
		value := parsed.jvm.gcCount
		metrics.GCPauseCount = &value
		count++
	}
	if parsed.jvm.gcSumSeen > 0 && !math.IsInf(parsed.jvm.gcSeconds, 0) {
		value := parsed.jvm.gcSeconds
		metrics.GCPauseSeconds = &value
		count++
	}
	switch count {
	case 0:
		return nil, GroupMissing
	case 5:
		return metrics, GroupAvailable
	default:
		return metrics, GroupPartial
	}
}

func singleFieldValue(field *parsedField) (float64, bool) {
	if field == nil || field.seen != 1 || field.ambiguous {
		return 0, false
	}
	return field.value, true
}

func buildHTTP(parsed parsedMetrics) (*HTTPMetrics, GroupStatus) {
	if parsed.http.overflow {
		return nil, GroupMissing
	}
	scope := MetricScopeBusiness
	if parsed.http.scopeUnknown {
		scope = MetricScopeUnknown
	}
	metrics := &HTTPMetrics{Scope: scope}
	count := 0
	if parsed.http.completedSet {
		value := parsed.http.completed
		metrics.CompletedCount = &value
		count++
	}
	if parsed.http.durationSet {
		value := parsed.http.duration
		metrics.DurationSeconds = &value
		count++
	}
	if parsed.http.error5xxSet {
		value := parsed.http.error5xx
		metrics.Error5xxCount = &value
		count++
	}
	switch count {
	case 0:
		return nil, GroupMissing
	case 3:
		if scope != MetricScopeBusiness {
			return metrics, GroupPartial
		}
		return metrics, GroupAvailable
	default:
		return metrics, GroupPartial
	}
}

func freshnessFor(lastSuccessAt *time.Time, lastSuccessMonotonic, nowMonotonic int64) Freshness {
	if lastSuccessAt == nil {
		return FreshnessNeverAvailable
	}
	if nowMonotonic-lastSuccessMonotonic >= int64(InterruptAfter) {
		return FreshnessInterrupted
	}
	return FreshnessStale
}
