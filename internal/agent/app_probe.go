package agent

import (
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	"mysql-load-monitor/internal/appprobe"
	"mysql-load-monitor/internal/protocol"
)

const maxBufferedAppObservations = 8

type AppProbeOptions struct {
	Config         appprobe.Config
	Clock          appprobe.Clock
	HTTPClient     *http.Client
	Samples        int
	Enabled        func() bool
	IdleInterval   time.Duration
	OnAttemptStart func(appprobe.AttemptStart)
	OnAttempt      func(appprobe.Attempt)
}

type appProbeBuffer struct {
	mu       sync.Mutex
	values   []protocol.AppObservation
	overflow bool
}

func newAppProbeBuffer() *appProbeBuffer {
	return &appProbeBuffer{values: make([]protocol.AppObservation, 0, 2)}
}

func (b *appProbeBuffer) push(observation protocol.AppObservation) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.values) >= maxBufferedAppObservations {
		b.values = b.values[1:]
		b.overflow = true
	}
	b.values = append(b.values, observation)
}

func (b *appProbeBuffer) take() (*protocol.AppObservation, bool) {
	if b == nil {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	overflow := b.overflow
	b.overflow = false
	if len(b.values) == 0 {
		return nil, overflow
	}
	value := b.values[0]
	b.values = b.values[1:]
	return &value, overflow
}

func protocolApplicationObservation(
	snapshot appprobe.Snapshot,
) *protocol.AppObservation {
	if len(snapshot.Pools) > protocol.MaxAppPools {
		return nil
	}
	application := &protocol.AppObservation{
		SchemaVersion:  protocol.AppObservationSchemaVersion,
		RuleVersion:    protocol.AppObservationRuleVersion,
		Application:    snapshot.Application,
		TargetDatabase: snapshot.TargetDatabase,
		Enabled:        snapshot.Enabled,
		Status:         string(snapshot.Status),
		Freshness:      string(snapshot.Freshness),
		AttemptedAt:    snapshot.AttemptedAt.UTC(),
		MonotonicNS:    snapshot.MonotonicNS,
		LastSuccessAt:  cloneTime(snapshot.LastSuccessAt),
		Generation:     appProbeGeneration(snapshot),
		Groups: protocol.AppGroups{
			HikariCP: convertAppGroup(snapshot.Groups.HikariCP),
			Tomcat:   convertAppGroup(snapshot.Groups.Tomcat),
			JVM:      convertAppGroup(snapshot.Groups.JVM),
			HTTP:     convertAppGroup(snapshot.Groups.HTTP),
		},
		Pools: make([]protocol.AppPoolObservation, 0, len(snapshot.Pools)),
	}
	for _, pool := range snapshot.Pools {
		application.Pools = append(application.Pools, protocol.AppPoolObservation{
			Alias:          pool.Alias,
			TargetDatabase: pool.TargetDatabase,
			Mapping:        string(pool.Mapping),
			Status:         string(pool.Status),
			Active:         copyOptionalFloat(pool.Active),
			Idle:           copyOptionalFloat(pool.Idle),
			Max:            copyOptionalFloat(pool.Max),
			Pending:        copyOptionalFloat(pool.Pending),
			TimeoutTotal:   copyOptionalFloat(pool.TimeoutTotal),
			AcquireCount:   copyOptionalFloat(pool.AcquireCount),
			AcquireSeconds: copyOptionalFloat(pool.AcquireSeconds),
			UsageCount:     copyOptionalFloat(pool.UsageCount),
			UsageSeconds:   copyOptionalFloat(pool.UsageSeconds),
		})
	}
	if snapshot.Tomcat != nil {
		application.Tomcat = &protocol.AppTomcatObservation{
			BusyThreads: copyOptionalFloat(snapshot.Tomcat.BusyThreads),
			MaxThreads:  copyOptionalFloat(snapshot.Tomcat.MaxThreads),
			Scope:       snapshot.Tomcat.Scope,
		}
	}
	if snapshot.JVM != nil {
		application.JVM = &protocol.AppJVMObservation{
			StartTimeSeconds: copyOptionalFloat(snapshot.JVM.StartTimeSeconds),
			CPUUsage:         copyOptionalFloat(snapshot.JVM.CPUUsage),
			HeapUsedBytes:    copyOptionalFloat(snapshot.JVM.HeapUsedBytes),
			GCPauseCount:     copyOptionalFloat(snapshot.JVM.GCPauseCount),
			GCPauseSeconds:   copyOptionalFloat(snapshot.JVM.GCPauseSeconds),
		}
	}
	if snapshot.HTTP != nil {
		application.HTTP = &protocol.AppHTTPObservation{
			CompletedCount:  copyOptionalFloat(snapshot.HTTP.CompletedCount),
			DurationSeconds: copyOptionalFloat(snapshot.HTTP.DurationSeconds),
			Error5xxCount:   copyOptionalFloat(snapshot.HTTP.Error5xxCount),
			Scope:           snapshot.HTTP.Scope,
		}
	}
	return application
}

func convertAppGroup(
	group appprobe.GroupSummary,
) protocol.AppGroupSummary {
	return protocol.AppGroupSummary{
		Status:        string(group.Status),
		Freshness:     string(group.Freshness),
		LastSuccessAt: cloneTime(group.LastSuccessAt),
	}
}

func appProbeGeneration(snapshot appprobe.Snapshot) string {
	if snapshot.JVM == nil || snapshot.JVM.StartTimeSeconds == nil {
		return ""
	}
	seconds := *snapshot.JVM.StartTimeSeconds
	if math.IsNaN(seconds) ||
		math.IsInf(seconds, 0) ||
		seconds < 0 ||
		seconds > 1e12 {
		return ""
	}
	milliseconds := int64(math.Round(seconds * 1000))
	if milliseconds < 0 {
		return ""
	}
	return fmt.Sprintf("app-start-%d", milliseconds)
}

func copyOptionalFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copyValue := value.UTC()
	return &copyValue
}

func cloneApplicationObservation(
	value *protocol.AppObservation,
) *protocol.AppObservation {
	if value == nil {
		return nil
	}
	output := *value
	output.AttemptedAt = value.AttemptedAt.UTC()
	output.LastSuccessAt = cloneTime(value.LastSuccessAt)
	output.Groups.HikariCP = cloneAppGroup(value.Groups.HikariCP)
	output.Groups.Tomcat = cloneAppGroup(value.Groups.Tomcat)
	output.Groups.JVM = cloneAppGroup(value.Groups.JVM)
	output.Groups.HTTP = cloneAppGroup(value.Groups.HTTP)
	output.Pools = make([]protocol.AppPoolObservation, len(value.Pools))
	for index, pool := range value.Pools {
		output.Pools[index] = pool
		output.Pools[index].Active = copyOptionalFloat(pool.Active)
		output.Pools[index].Idle = copyOptionalFloat(pool.Idle)
		output.Pools[index].Max = copyOptionalFloat(pool.Max)
		output.Pools[index].Pending = copyOptionalFloat(pool.Pending)
		output.Pools[index].TimeoutTotal = copyOptionalFloat(pool.TimeoutTotal)
		output.Pools[index].AcquireCount = copyOptionalFloat(pool.AcquireCount)
		output.Pools[index].AcquireSeconds = copyOptionalFloat(pool.AcquireSeconds)
		output.Pools[index].UsageCount = copyOptionalFloat(pool.UsageCount)
		output.Pools[index].UsageSeconds = copyOptionalFloat(pool.UsageSeconds)
	}
	if value.Tomcat != nil {
		tomcat := *value.Tomcat
		tomcat.BusyThreads = copyOptionalFloat(value.Tomcat.BusyThreads)
		tomcat.MaxThreads = copyOptionalFloat(value.Tomcat.MaxThreads)
		output.Tomcat = &tomcat
	}
	if value.JVM != nil {
		jvm := *value.JVM
		jvm.StartTimeSeconds = copyOptionalFloat(value.JVM.StartTimeSeconds)
		jvm.CPUUsage = copyOptionalFloat(value.JVM.CPUUsage)
		jvm.HeapUsedBytes = copyOptionalFloat(value.JVM.HeapUsedBytes)
		jvm.GCPauseCount = copyOptionalFloat(value.JVM.GCPauseCount)
		jvm.GCPauseSeconds = copyOptionalFloat(value.JVM.GCPauseSeconds)
		output.JVM = &jvm
	}
	if value.HTTP != nil {
		httpMetrics := *value.HTTP
		httpMetrics.CompletedCount = copyOptionalFloat(value.HTTP.CompletedCount)
		httpMetrics.DurationSeconds = copyOptionalFloat(value.HTTP.DurationSeconds)
		httpMetrics.Error5xxCount = copyOptionalFloat(value.HTTP.Error5xxCount)
		output.HTTP = &httpMetrics
	}
	return &output
}

func cloneAppGroup(
	group protocol.AppGroupSummary,
) protocol.AppGroupSummary {
	group.LastSuccessAt = cloneTime(group.LastSuccessAt)
	return group
}
