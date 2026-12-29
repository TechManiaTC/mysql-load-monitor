package protocol

import (
	"math"
	"strings"
	"time"
)

const (
	AppObservationSchemaVersion = "1"
	AppObservationRuleVersion   = "app-probe-v1"
	MaxAppPools                 = 16
)

const (
	AppStatusDisabled         = "disabled"
	AppStatusAvailable        = "available"
	AppStatusPartial          = "partial"
	AppStatusHealthOnly       = "health_only"
	AppStatusPermissionDenied = "permission_denied"
	AppStatusTimeout          = "timeout"
	AppStatusResponseTooLarge = "response_too_large"
	AppStatusRedirectBlocked  = "redirect_blocked"
	AppStatusUnavailable      = "unavailable"
)

const (
	AppGroupAvailable   = "available"
	AppGroupPartial     = "partial"
	AppGroupMissing     = "missing"
	AppGroupUnavailable = "unavailable"
	AppGroupDisabled    = "disabled"
)

const (
	AppFreshnessNeverAvailable = "never_available"
	AppFreshnessCurrent        = "current"
	AppFreshnessStale          = "stale"
	AppFreshnessInterrupted    = "interrupted"
)

const (
	AppPoolMappingMatched   = "matched"
	AppPoolMappingUnmatched = "unmatched"
	AppPoolMappingAmbiguous = "ambiguous"
)

const (
	AppMetricScopeBusiness = "business"
	AppMetricScopeUnknown  = "unknown"
)

const maxAppMetricValue = 1e15

type AppGroupSummary struct {
	Status        string     `json:"status"`
	Freshness     string     `json:"freshness"`
	LastSuccessAt *time.Time `json:"last_success_at,omitempty"`
}

type AppGroups struct {
	HikariCP AppGroupSummary `json:"hikaricp"`
	Tomcat   AppGroupSummary `json:"tomcat"`
	JVM      AppGroupSummary `json:"jvm"`
	HTTP     AppGroupSummary `json:"http"`
}

type AppPoolObservation struct {
	Alias          string   `json:"alias"`
	TargetDatabase string   `json:"target_database"`
	Mapping        string   `json:"mapping"`
	Status         string   `json:"status"`
	Active         *float64 `json:"active,omitempty"`
	Idle           *float64 `json:"idle,omitempty"`
	Max            *float64 `json:"max,omitempty"`
	Pending        *float64 `json:"pending,omitempty"`
	TimeoutTotal   *float64 `json:"timeout_total,omitempty"`
	AcquireCount   *float64 `json:"acquire_count,omitempty"`
	AcquireSeconds *float64 `json:"acquire_seconds,omitempty"`
	UsageCount     *float64 `json:"usage_count,omitempty"`
	UsageSeconds   *float64 `json:"usage_seconds,omitempty"`
}

type AppTomcatObservation struct {
	BusyThreads *float64 `json:"busy_threads,omitempty"`
	MaxThreads  *float64 `json:"max_threads,omitempty"`
	Scope       string   `json:"scope"`
}

type AppJVMObservation struct {
	StartTimeSeconds *float64 `json:"start_time_seconds,omitempty"`
	CPUUsage         *float64 `json:"cpu_usage,omitempty"`
	HeapUsedBytes    *float64 `json:"heap_used_bytes,omitempty"`
	GCPauseCount     *float64 `json:"gc_pause_count,omitempty"`
	GCPauseSeconds   *float64 `json:"gc_pause_seconds,omitempty"`
}

type AppHTTPObservation struct {
	CompletedCount  *float64 `json:"completed_count,omitempty"`
	DurationSeconds *float64 `json:"duration_seconds,omitempty"`
	Error5xxCount   *float64 `json:"error_5xx_count,omitempty"`
	Scope           string   `json:"scope"`
}

type AppObservation struct {
	SchemaVersion  string                `json:"schema_version"`
	RuleVersion    string                `json:"rule_version"`
	Application    string                `json:"application,omitempty"`
	TargetDatabase string                `json:"target_database,omitempty"`
	Enabled        bool                  `json:"enabled"`
	Status         string                `json:"status"`
	Freshness      string                `json:"freshness"`
	AttemptedAt    time.Time             `json:"attempted_at"`
	MonotonicNS    int64                 `json:"monotonic_ns"`
	LastSuccessAt  *time.Time            `json:"last_success_at,omitempty"`
	Generation     string                `json:"generation,omitempty"`
	Groups         AppGroups             `json:"groups"`
	Pools          []AppPoolObservation  `json:"pools,omitempty"`
	Tomcat         *AppTomcatObservation `json:"tomcat,omitempty"`
	JVM            *AppJVMObservation    `json:"jvm,omitempty"`
	HTTP           *AppHTTPObservation   `json:"http,omitempty"`
}

var allowedAppStatuses = map[string]struct{}{
	AppStatusDisabled:         {},
	AppStatusAvailable:        {},
	AppStatusPartial:          {},
	AppStatusHealthOnly:       {},
	AppStatusPermissionDenied: {},
	AppStatusTimeout:          {},
	AppStatusResponseTooLarge: {},
	AppStatusRedirectBlocked:  {},
	AppStatusUnavailable:      {},
}

var allowedAppGroupStatuses = map[string]struct{}{
	AppGroupAvailable:   {},
	AppGroupPartial:     {},
	AppGroupMissing:     {},
	AppGroupUnavailable: {},
	AppGroupDisabled:    {},
}

var allowedAppFreshness = map[string]struct{}{
	AppFreshnessNeverAvailable: {},
	AppFreshnessCurrent:        {},
	AppFreshnessStale:          {},
	AppFreshnessInterrupted:    {},
}

var allowedAppPoolMappings = map[string]struct{}{
	AppPoolMappingMatched:   {},
	AppPoolMappingUnmatched: {},
	AppPoolMappingAmbiguous: {},
}

var allowedAppMetricScopes = map[string]struct{}{
	AppMetricScopeBusiness: {},
	AppMetricScopeUnknown:  {},
}

func validateAppObservation(
	app *AppObservation,
	receivedAt time.Time,
) *Error {
	if app == nil {
		return nil
	}
	if app.SchemaVersion != AppObservationSchemaVersion ||
		app.RuleVersion != AppObservationRuleVersion {
		return &Error{Code: "invalid_observations"}
	}
	if _, ok := allowedAppStatuses[app.Status]; !ok {
		return &Error{Code: "invalid_observations"}
	}
	if _, ok := allowedAppFreshness[app.Freshness]; !ok {
		return &Error{Code: "invalid_observations"}
	}
	if app.MonotonicNS < 0 {
		return &Error{Code: "invalid_observations"}
	}
	if !validAppTime(app.AttemptedAt, receivedAt) {
		return &Error{Code: "invalid_observations"}
	}
	if app.LastSuccessAt != nil &&
		!validAppTime(*app.LastSuccessAt, receivedAt) {
		return &Error{Code: "invalid_observations"}
	}
	if app.Generation != "" && !validIdentifier(app.Generation, 128) {
		return &Error{Code: "invalid_observations"}
	}
	if err := validateAppGroup(app.Groups.HikariCP, receivedAt); err != nil {
		return err
	}
	if err := validateAppGroup(app.Groups.Tomcat, receivedAt); err != nil {
		return err
	}
	if err := validateAppGroup(app.Groups.JVM, receivedAt); err != nil {
		return err
	}
	if err := validateAppGroup(app.Groups.HTTP, receivedAt); err != nil {
		return err
	}
	if !app.Enabled || app.Status == AppStatusDisabled {
		if app.Enabled ||
			app.Status != AppStatusDisabled ||
			app.Freshness != AppFreshnessNeverAvailable ||
			app.LastSuccessAt != nil ||
			len(app.Pools) != 0 ||
			app.Tomcat != nil ||
			app.JVM != nil ||
			app.HTTP != nil ||
			app.Application != "" ||
			app.TargetDatabase != "" ||
			app.Generation != "" {
			return &Error{Code: "invalid_observations"}
		}
		for _, group := range []AppGroupSummary{
			app.Groups.HikariCP,
			app.Groups.Tomcat,
			app.Groups.JVM,
			app.Groups.HTTP,
		} {
			if group.Status != AppGroupDisabled ||
				group.Freshness != AppFreshnessNeverAvailable ||
				group.LastSuccessAt != nil {
				return &Error{Code: "invalid_observations"}
			}
		}
		return nil
	}
	if !validAppIdentifier(app.Application) ||
		!validAppIdentifier(app.TargetDatabase) {
		return &Error{Code: "invalid_observations"}
	}
	if app.Status == AppStatusAvailable ||
		app.Status == AppStatusPartial ||
		app.Status == AppStatusHealthOnly {
		if app.Freshness != AppFreshnessCurrent || app.LastSuccessAt == nil {
			return &Error{Code: "invalid_observations"}
		}
	} else if app.Freshness == AppFreshnessCurrent {
		return &Error{Code: "invalid_observations"}
	}
	if app.Freshness == AppFreshnessNeverAvailable {
		if app.LastSuccessAt != nil {
			return &Error{Code: "invalid_observations"}
		}
	} else if app.LastSuccessAt == nil {
		return &Error{Code: "invalid_observations"}
	}
	if app.Status != AppStatusAvailable &&
		app.Status != AppStatusPartial &&
		(app.Groups.HikariCP.Status == AppGroupAvailable ||
			app.Groups.HikariCP.Status == AppGroupPartial) {
		return &Error{Code: "invalid_observations"}
	}
	if app.Status != AppStatusAvailable &&
		app.Status != AppStatusPartial &&
		(app.Tomcat != nil || app.JVM != nil || app.HTTP != nil) {
		return &Error{Code: "invalid_observations"}
	}
	if len(app.Pools) > MaxAppPools {
		return &Error{Code: "invalid_observations"}
	}
	aliases := make(map[string]struct{}, len(app.Pools))
	hasAvailablePool := false
	for _, pool := range app.Pools {
		if !validAppIdentifier(pool.Alias) ||
			!validAppIdentifier(pool.TargetDatabase) ||
			pool.TargetDatabase != app.TargetDatabase {
			return &Error{Code: "invalid_observations"}
		}
		if _, duplicate := aliases[pool.Alias]; duplicate {
			return &Error{Code: "invalid_observations"}
		}
		aliases[pool.Alias] = struct{}{}
		if _, ok := allowedAppPoolMappings[pool.Mapping]; !ok {
			return &Error{Code: "invalid_observations"}
		}
		if _, ok := allowedAppGroupStatuses[pool.Status]; !ok ||
			pool.Status == AppGroupDisabled {
			return &Error{Code: "invalid_observations"}
		}
		values := []*float64{
			pool.Active,
			pool.Idle,
			pool.Max,
			pool.Pending,
			pool.TimeoutTotal,
			pool.AcquireCount,
			pool.AcquireSeconds,
			pool.UsageCount,
			pool.UsageSeconds,
		}
		present := 0
		for _, value := range values {
			if value == nil {
				continue
			}
			present++
			if math.IsNaN(*value) ||
				math.IsInf(*value, 0) ||
				*value < 0 ||
				*value > maxAppMetricValue {
				return &Error{Code: "invalid_observations"}
			}
		}
		switch pool.Mapping {
		case AppPoolMappingMatched:
			if pool.Status == AppGroupAvailable {
				if present != len(values) {
					return &Error{Code: "invalid_observations"}
				}
			} else if pool.Status == AppGroupPartial {
				if present == 0 || present == len(values) {
					return &Error{Code: "invalid_observations"}
				}
			} else {
				return &Error{Code: "invalid_observations"}
			}
			hasAvailablePool = true
		case AppPoolMappingUnmatched, AppPoolMappingAmbiguous:
			if present != 0 ||
				(pool.Status != AppGroupMissing &&
					pool.Status != AppGroupUnavailable) {
				return &Error{Code: "invalid_observations"}
			}
		}
	}
	hikariPresent := app.Groups.HikariCP.Status == AppGroupAvailable ||
		app.Groups.HikariCP.Status == AppGroupPartial
	if hikariPresent != hasAvailablePool {
		return &Error{Code: "invalid_observations"}
	}
	if err := validateAppMetricObservations(app); err != nil {
		return err
	}
	return nil
}

func validateAppMetricObservations(app *AppObservation) *Error {
	if app.Tomcat != nil {
		if app.Groups.Tomcat.Status != AppGroupAvailable &&
			app.Groups.Tomcat.Status != AppGroupPartial {
			return &Error{Code: "invalid_observations"}
		}
		if _, ok := allowedAppMetricScopes[app.Tomcat.Scope]; !ok {
			return &Error{Code: "invalid_observations"}
		}
		count := 0
		for _, value := range []*float64{
			app.Tomcat.BusyThreads,
			app.Tomcat.MaxThreads,
		} {
			if value == nil {
				continue
			}
			count++
			if !validAppMetric(*value) {
				return &Error{Code: "invalid_observations"}
			}
		}
		available := count == 2 && app.Tomcat.Scope == AppMetricScopeBusiness
		if (app.Groups.Tomcat.Status == AppGroupAvailable) != available ||
			count == 0 {
			return &Error{Code: "invalid_observations"}
		}
	}
	if app.JVM != nil {
		if app.Groups.JVM.Status != AppGroupAvailable &&
			app.Groups.JVM.Status != AppGroupPartial {
			return &Error{Code: "invalid_observations"}
		}
		count := 0
		for _, value := range []*float64{
			app.JVM.StartTimeSeconds,
			app.JVM.CPUUsage,
			app.JVM.HeapUsedBytes,
			app.JVM.GCPauseCount,
			app.JVM.GCPauseSeconds,
		} {
			if value == nil {
				continue
			}
			count++
			if !validAppMetric(*value) {
				return &Error{Code: "invalid_observations"}
			}
		}
		if count == 0 ||
			(app.Groups.JVM.Status == AppGroupAvailable && count != 5) ||
			(app.Groups.JVM.Status == AppGroupPartial && count == 5) {
			return &Error{Code: "invalid_observations"}
		}
	}
	if app.HTTP != nil {
		if app.Groups.HTTP.Status != AppGroupAvailable &&
			app.Groups.HTTP.Status != AppGroupPartial {
			return &Error{Code: "invalid_observations"}
		}
		if _, ok := allowedAppMetricScopes[app.HTTP.Scope]; !ok {
			return &Error{Code: "invalid_observations"}
		}
		count := 0
		for _, value := range []*float64{
			app.HTTP.CompletedCount,
			app.HTTP.DurationSeconds,
			app.HTTP.Error5xxCount,
		} {
			if value == nil {
				continue
			}
			count++
			if !validAppMetric(*value) {
				return &Error{Code: "invalid_observations"}
			}
		}
		if app.HTTP.CompletedCount != nil &&
			app.HTTP.Error5xxCount != nil &&
			*app.HTTP.Error5xxCount > *app.HTTP.CompletedCount+1e-9 {
			return &Error{Code: "invalid_observations"}
		}
		available := count == 3 && app.HTTP.Scope == AppMetricScopeBusiness
		if (app.Groups.HTTP.Status == AppGroupAvailable) != available ||
			count == 0 {
			return &Error{Code: "invalid_observations"}
		}
	}
	return nil
}

func validAppMetric(value float64) bool {
	return !math.IsNaN(value) &&
		!math.IsInf(value, 0) &&
		value >= 0 &&
		value <= maxAppMetricValue
}

func validateAppGroup(
	group AppGroupSummary,
	receivedAt time.Time,
) *Error {
	if _, ok := allowedAppGroupStatuses[group.Status]; !ok {
		return &Error{Code: "invalid_observations"}
	}
	if _, ok := allowedAppFreshness[group.Freshness]; !ok {
		return &Error{Code: "invalid_observations"}
	}
	if group.LastSuccessAt != nil &&
		!validAppTime(*group.LastSuccessAt, receivedAt) {
		return &Error{Code: "invalid_observations"}
	}
	if group.Status == AppGroupDisabled {
		if group.Freshness != AppFreshnessNeverAvailable ||
			group.LastSuccessAt != nil {
			return &Error{Code: "invalid_observations"}
		}
		return nil
	}
	if group.Status == AppGroupAvailable ||
		group.Status == AppGroupPartial {
		if group.Freshness != AppFreshnessCurrent ||
			group.LastSuccessAt == nil {
			return &Error{Code: "invalid_observations"}
		}
	} else if group.Freshness == AppFreshnessCurrent {
		return &Error{Code: "invalid_observations"}
	}
	if group.Freshness == AppFreshnessNeverAvailable {
		if group.LastSuccessAt != nil {
			return &Error{Code: "invalid_observations"}
		}
	} else if group.LastSuccessAt == nil {
		return &Error{Code: "invalid_observations"}
	}
	return nil
}

func validAppTime(value time.Time, receivedAt time.Time) bool {
	if value.IsZero() || value.UTC().Year() < minCollectedYear {
		return false
	}
	return receivedAt.IsZero() ||
		!value.UTC().After(receivedAt.UTC().Add(maxFutureClockSkew))
}

func validAppIdentifier(value string) bool {
	if value == "" || len(value) > 64 ||
		strings.Contains(value, "..") ||
		!isASCIILetter(value[0]) {
		return false
	}
	last := value[len(value)-1]
	if !isASCIILetter(last) && (last < '0' || last > '9') {
		return false
	}
	for index := 1; index < len(value); index++ {
		current := value[index]
		if isASCIILetter(current) ||
			(current >= '0' && current <= '9') ||
			current == '.' || current == '_' || current == '-' {
			continue
		}
		return false
	}
	return true
}

func isASCIILetter(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z')
}
