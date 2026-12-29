package capability

import (
	"fmt"
	"strings"

	"mysql-load-monitor/internal/model"
)

func BuildReport(metadata model.CapabilityMetadata, snapshot model.ProbeSnapshot) model.CapabilityReport {
	generation := "unknown"
	if snapshot.Server.UUID != "" && snapshot.Server.DatabaseUnixTime > 0 {
		startedAt := snapshot.Server.DatabaseUnixTime - int64(snapshot.Server.UptimeSeconds)
		generation = fmt.Sprintf("%s@%d", snapshot.Server.UUID, startedAt)
	}
	report := model.CapabilityReport{
		SchemaVersion:  model.CapabilitySchemaVersion,
		RuleVersion:    model.CapabilityRuleVersion,
		InstanceID:     metadata.InstanceID,
		TargetDatabase: metadata.TargetDatabase,
		CapturedAt:     metadata.CapturedAt.UTC(),
		Server: model.ServerInfo{
			Version:                  snapshot.Server.Version,
			Generation:               generation,
			PerformanceSchemaEnabled: snapshot.Server.PerformanceSchemaEnabled,
		},
	}

	report.Capabilities = append(report.Capabilities,
		targetBindingCapability(snapshot),
		summaryCapability(snapshot),
		historyCapability(snapshot),
		timingCapability(snapshot),
		threadMappingCapability(snapshot),
		lockVisibilityCapability(snapshot),
	)
	return report
}

func targetBindingCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "target_binding",
		Status: model.StatusAvailable,
		Facts: []string{
			fmt.Sprintf("target_database_visible=%t", snapshot.TargetDatabaseExists),
			fmt.Sprintf("performance_schema_enabled=%t", snapshot.Server.PerformanceSchemaEnabled),
		},
		ConclusionImpact: "none",
	}
	if !strings.HasPrefix(snapshot.Server.Version, "5.7.") {
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "unsupported server version")
		item.ConclusionImpact = "Server version is outside supported MySQL 5.7; target-scoped conclusions are unavailable."
		return item
	}
	if !snapshot.TargetDatabaseExists {
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "target database missing or invisible")
		item.ConclusionImpact = "Target database is not visible or missing; target-scoped SQL conclusions are unavailable."
		return item
	}
	if snapshot.Server.UUID == "" || snapshot.Server.DatabaseUnixTime <= 0 {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, "server generation unavailable")
		item.ConclusionImpact = "Server generation is unconfirmed; repeat capability checks after reconnect or restart before comparing counters."
	}
	return item
}

func summaryCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "statement_summary",
		Status: model.StatusAvailable,
		Facts: []string{
			fmt.Sprintf("statements_digest_enabled=%t", snapshot.Consumers.StatementsDigestEnabled),
			fmt.Sprintf("statement_instruments_enabled=%d", snapshot.Instruments.StatementEnabled),
			fmt.Sprintf("statement_instruments_timed=%d", snapshot.Instruments.StatementTimed),
			fmt.Sprintf("summary_count_before=%d", snapshot.Summary.CountBefore),
			fmt.Sprintf("summary_count_after=%d", snapshot.Summary.CountAfter),
		},
		ConclusionImpact: "none",
	}
	if !snapshot.Server.PerformanceSchemaEnabled {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "performance_schema disabled")
		item.ConclusionImpact = "Statement summary monitoring is disabled; per-template increments are unavailable and short high-frequency SQL must not be ranked."
		return item
	}
	if status, failed := accessProblem(snapshot.Consumers.Access, snapshot.Instruments.Access, snapshot.Summary.Access); failed {
		item.Status = status
		item.Missing = append(item.Missing, "statement summary probe "+string(status))
		item.ConclusionImpact = summaryFailureImpact(status)
		return item
	}
	if !snapshot.Consumers.StatementsDigestEnabled || snapshot.Instruments.StatementEnabled == 0 {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "statements_digest consumer or statement instruments disabled")
		item.ConclusionImpact = "Statement summary monitoring is off or instruments are disabled; per-template increments are unavailable and short high-frequency SQL must not be ranked."
		return item
	}
	if snapshot.Summary.CountAfter <= snapshot.Summary.CountBefore {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, "no statement summary increment observed")
		item.ConclusionImpact = "Statement summary is readable but no new increment was observed; template-level evidence is unconfirmed and must not raise confidence."
	}
	return item
}

func historyCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "statement_history",
		Status: model.StatusAvailable,
		Facts: []string{
			fmt.Sprintf("current_consumer_enabled=%t", snapshot.Consumers.EventsStatementsCurrentEnabled),
			fmt.Sprintf("history_consumer_enabled=%t", snapshot.Consumers.EventsStatementsHistoryEnabled),
			fmt.Sprintf("history_long_consumer_enabled=%t", snapshot.Consumers.EventsStatementsHistoryLongEnabled),
			"current_statements_access=" + accessFact(snapshot.History.CurrentAccess),
			"history_table_access=" + accessFact(snapshot.History.HistoryAccess),
			"history_long_table_access=" + accessFact(snapshot.History.LongAccess),
			fmt.Sprintf("history_records=%d", snapshot.History.Records),
			fmt.Sprintf("history_long_records=%d", snapshot.History.LongRecords),
			fmt.Sprintf("threads_instrumented=%d", snapshot.Threads.Instrumented),
			fmt.Sprintf("threads_with_history=%d", snapshot.Threads.HistoryEnabled),
		},
		ConclusionImpact: "none",
	}
	if !snapshot.Server.PerformanceSchemaEnabled {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "performance_schema disabled")
		item.ConclusionImpact = "Statement history is disabled; completed statement context and source samples are unavailable."
		return item
	}
	if status, failed := accessProblem(snapshot.Consumers.Access); failed {
		item.Status = status
		item.Missing = append(item.Missing, "statement history consumer probe "+string(status))
		item.ConclusionImpact = historyFailureImpact(status)
		return item
	}

	allTablesUnreadable := snapshot.History.CurrentAccess != model.AccessOK &&
		snapshot.History.HistoryAccess != model.AccessOK &&
		snapshot.History.LongAccess != model.AccessOK
	if allTablesUnreadable {
		if status, failed := accessProblem(
			snapshot.History.CurrentAccess,
			snapshot.History.HistoryAccess,
			snapshot.History.LongAccess,
		); failed {
			item.Status = status
			item.Missing = append(item.Missing, "statement history probe "+string(status))
			item.ConclusionImpact = historyFailureImpact(status)
			return item
		}
	}

	if !snapshot.Consumers.EventsStatementsCurrentEnabled &&
		!snapshot.Consumers.EventsStatementsHistoryEnabled &&
		!snapshot.Consumers.EventsStatementsHistoryLongEnabled {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "statement current and history consumers disabled")
		item.ConclusionImpact = "Statement history is disabled; current statements, completed statement context, and source samples are unavailable."
		return item
	}

	var impactParts []string
	addImpact := func(part string) {
		for _, existing := range impactParts {
			if existing == part {
				return
			}
		}
		impactParts = append(impactParts, part)
	}

	currentDegraded := false
	completedHistoryDegraded := false
	if !snapshot.Consumers.EventsStatementsCurrentEnabled {
		currentDegraded = true
		item.Missing = append(item.Missing, "events_statements_current consumer disabled")
		addImpact("current active statements are unavailable")
	}
	if snapshot.History.CurrentAccess != model.AccessOK {
		currentDegraded = true
		item.Missing = append(item.Missing, "current statements table "+accessFact(snapshot.History.CurrentAccess))
		addImpact("current active statements are unavailable")
	}
	if !snapshot.Consumers.EventsStatementsHistoryEnabled {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "events_statements_history consumer disabled")
		addImpact("per-thread completed statement history is disabled")
	}
	if snapshot.History.HistoryAccess != model.AccessOK {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "statement history table "+accessFact(snapshot.History.HistoryAccess))
		addImpact("per-thread completed statement history is unavailable")
	}
	if !snapshot.Consumers.EventsStatementsHistoryLongEnabled {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "events_statements_history_long consumer disabled")
		addImpact("long completed statement history is disabled")
	}
	if snapshot.History.LongAccess != model.AccessOK {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "statement history long table "+accessFact(snapshot.History.LongAccess))
		addImpact("long completed statement history is unavailable")
	}

	threadDegraded := false
	if snapshot.Threads.Access != model.AccessOK {
		threadDegraded = true
		item.Missing = append(item.Missing, "thread instrumentation metadata "+accessFact(snapshot.Threads.Access))
		addImpact("thread instrumentation and history coverage cannot be confirmed")
	} else {
		instrumentationMissing, historyMissing := threadCoverageMissing(snapshot)
		if instrumentationMissing != "" {
			threadDegraded = true
			item.Missing = append(item.Missing, instrumentationMissing)
			addImpact("only part of MySQL threads have statement instrumentation for current or completed statement evidence")
		}
		if historyMissing != "" {
			threadDegraded = true
			item.Missing = append(item.Missing, historyMissing)
			addImpact("completed statement history coverage is incomplete across MySQL threads")
		}
		if snapshot.Threads.Total > 0 && snapshot.Threads.Instrumented == 0 {
			item.Status = model.StatusDisabled
			item.ConclusionImpact = "Statement history is disabled because no non-probe MySQL threads have statement instrumentation; current and completed statement history are unavailable."
			return item
		}
	}

	if snapshot.Consumers.EventsStatementsHistoryEnabled &&
		snapshot.History.HistoryAccess == model.AccessOK &&
		snapshot.History.Records == 0 {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "no per-thread statement history records observed")
		addImpact("per-thread completed statement history has no observed records")
	}
	if snapshot.Consumers.EventsStatementsHistoryLongEnabled &&
		snapshot.History.LongAccess == model.AccessOK &&
		snapshot.History.LongRecords == 0 {
		completedHistoryDegraded = true
		item.Missing = append(item.Missing, "no statement history long records observed")
		addImpact("long completed statement history has no observed records")
	}

	if currentDegraded || completedHistoryDegraded || threadDegraded {
		item.Status = model.StatusPartial
		item.ConclusionImpact = "Statement history coverage is incomplete; completed statement context and source attribution may be missing."
		if len(impactParts) > 0 {
			item.ConclusionImpact += " " + strings.Join(impactParts, "; ") + "."
		}
	}
	return item
}

func timingCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "statement_timing",
		Status: model.StatusAvailable,
		Facts: []string{
			fmt.Sprintf("timed_statement_instruments=%d", snapshot.Instruments.StatementTimed),
			fmt.Sprintf("timed_summary_rows=%d", snapshot.Summary.TimedRows),
			fmt.Sprintf("timed_history_records=%d", snapshot.History.TimedRecords),
			fmt.Sprintf("timed_history_long_records=%d", snapshot.History.LongTimedRecords),
		},
		ConclusionImpact: "none",
	}
	if !snapshot.Server.PerformanceSchemaEnabled {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "performance_schema disabled")
		item.ConclusionImpact = "Statement timing is disabled; event durations and average execution time must remain unknown."
		return item
	}
	if status, failed := accessProblem(snapshot.Consumers.Access, snapshot.Instruments.Access); failed {
		item.Status = status
		item.Missing = append(item.Missing, "statement timing metadata probe "+string(status))
		item.ConclusionImpact = timingFailureImpact(status)
		return item
	}
	if snapshot.Summary.Access != model.AccessOK &&
		snapshot.History.HistoryAccess != model.AccessOK &&
		snapshot.History.LongAccess != model.AccessOK {
		if status, failed := accessProblem(snapshot.Summary.Access, snapshot.History.HistoryAccess, snapshot.History.LongAccess); failed {
			item.Status = status
			item.Missing = append(item.Missing, "statement timing source probe "+string(status))
			item.ConclusionImpact = timingFailureImpact(status)
			return item
		}
	}
	if snapshot.Instruments.StatementTimed == 0 {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "statement timing instruments disabled")
		item.ConclusionImpact = "Statement timing is disabled; event durations and average execution time must remain unknown."
		return item
	}
	timingObserved := snapshot.Summary.TimedRows > 0 ||
		snapshot.History.TimedRecords > 0 ||
		snapshot.History.LongTimedRecords > 0
	if !timingObserved {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, "no timed statement event observed")
		item.ConclusionImpact = "Timing is configured but no timed event was observed; average execution time must remain unconfirmed."
	}
	return item
}

func threadMappingCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "thread_mapping",
		Status: model.StatusAvailable,
		Facts: []string{
			fmt.Sprintf("threads_total=%d", snapshot.Threads.Total),
			fmt.Sprintf("threads_with_os_id=%d", snapshot.Threads.Mapped),
			fmt.Sprintf("threads_with_os_id_visible=%d", snapshot.Threads.Visible),
			"pid_namespace=" + pidNamespaceFact(snapshot.Threads.PIDNamespace),
			fmt.Sprintf("threads_instrumented=%d", snapshot.Threads.Instrumented),
			fmt.Sprintf("threads_with_history=%d", snapshot.Threads.HistoryEnabled),
		},
		ConclusionImpact: "none",
	}
	if !snapshot.Server.PerformanceSchemaEnabled {
		item.Status = model.StatusDisabled
		item.Missing = append(item.Missing, "performance_schema disabled")
		item.ConclusionImpact = "Thread mapping is disabled with performance_schema; Linux thread CPU cannot be attributed to MySQL threads, so use process totals and SQL workload only, and never substitute connection IDs for TIDs."
		return item
	}
	if status, failed := accessProblem(snapshot.Threads.Access); failed {
		item.Status = status
		item.Missing = append(item.Missing, "threads table probe "+string(status))
		item.ConclusionImpact = threadFailureImpact(status)
		return item
	}
	if snapshot.Threads.Total == 0 || snapshot.Threads.Mapped == 0 {
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "no THREAD_OS_ID mapping observed")
		item.ConclusionImpact = "No MySQL threads map to OS TIDs; Linux thread CPU must stay unattributed and connection IDs must never replace TIDs."
		return item
	}
	switch snapshot.Threads.PIDNamespace {
	case model.PIDNamespaceSame:
	case model.PIDNamespaceIsolated:
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "PID namespace isolated from Agent")
		item.ConclusionImpact = "MySQL is in an isolated PID namespace from the Agent; MySQL OS TIDs are not visible in the Agent namespace, so thread CPU must stay unattributed and connection IDs must never replace TIDs."
		return item
	case model.PIDNamespaceUnsupported:
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "PID namespace verification unsupported on non-Linux Agent")
		item.ConclusionImpact = "Agent PID namespace verification is unsupported on this platform; shared namespace and MySQL OS TIDs cannot be verified, so thread CPU must stay unattributed and connection IDs must never replace TIDs."
		return item
	default:
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "PID namespace unverifiable by Agent")
		item.ConclusionImpact = "The shared PID namespace and MySQL OS TIDs cannot be verified by the Agent; thread CPU must stay unattributed and connection IDs must never replace TIDs."
		return item
	}
	if snapshot.Threads.Visible == 0 {
		item.Status = model.StatusUnavailable
		item.Missing = append(item.Missing, "no mapped OS TIDs visible in Agent PID namespace")
		item.ConclusionImpact = "No mapped MySQL OS TIDs are visible in the Agent PID namespace; thread CPU must stay unattributed and connection IDs must never replace TIDs."
		return item
	}
	if snapshot.Threads.Visible < snapshot.Threads.Mapped {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, fmt.Sprintf(
			"only %d of %d mapped OS TIDs visible in Agent PID namespace",
			snapshot.Threads.Visible,
			snapshot.Threads.Mapped,
		))
		item.ConclusionImpact = fmt.Sprintf(
			"Only %d of %d mapped MySQL OS TIDs are visible in the verified PID namespace; unverified threads must stay unattributed, and connection IDs must never replace TIDs.",
			snapshot.Threads.Visible,
			snapshot.Threads.Mapped,
		)
		return item
	}
	if snapshot.Threads.Mapped < snapshot.Threads.Total {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, "some threads lack THREAD_OS_ID")
		item.ConclusionImpact = "Some MySQL threads lack THREAD_OS_ID; unmapped threads must stay unattributed, and connection IDs must never replace TIDs."
	}
	instrumentationMissing, historyMissing := threadCoverageMissing(snapshot)
	if instrumentationMissing != "" || historyMissing != "" {
		item.Status = model.StatusPartial
		if instrumentationMissing != "" {
			item.Missing = append(item.Missing, instrumentationMissing)
		}
		if historyMissing != "" {
			item.Missing = append(item.Missing, historyMissing)
		}
		flagImpact := "Thread mapping is verified, but thread statement instrumentation or history coverage is incomplete; mapped CPU cannot be linked to complete current or completed SQL evidence."
		if item.ConclusionImpact == "none" {
			item.ConclusionImpact = flagImpact
		} else {
			item.ConclusionImpact += " " + flagImpact
		}
	}
	return item
}

func lockVisibilityCapability(snapshot model.ProbeSnapshot) model.Capability {
	item := model.Capability{
		Name:   "lock_visibility",
		Status: model.StatusAvailable,
		Facts: []string{
			"innodb_lock_waits=" + accessFact(snapshot.Locks.LockWaitsAccess),
			"innodb_trx=" + accessFact(snapshot.Locks.TrxAccess),
			"metadata_locks=" + accessFact(snapshot.Locks.MetadataLocksAccess),
		},
		ConclusionImpact: "none",
	}
	states := []model.AccessState{
		snapshot.Locks.LockWaitsAccess,
		snapshot.Locks.TrxAccess,
		snapshot.Locks.MetadataLocksAccess,
	}
	okCount := 0
	for _, state := range states {
		if state == model.AccessOK {
			okCount++
		}
	}
	if okCount == len(states) {
		return item
	}
	if okCount > 0 {
		item.Status = model.StatusPartial
		item.Missing = append(item.Missing, "some lock views unavailable")
		item.ConclusionImpact = "Lock visibility is incomplete; report only visible wait symptoms and keep lock evidence gaps without reducing CPU or template evidence."
		return item
	}
	if status, failed := accessProblem(states...); failed {
		item.Status = status
		item.Missing = append(item.Missing, "lock views "+string(status))
		item.ConclusionImpact = "Lock visibility is incomplete; report only visible wait symptoms and keep lock evidence gaps without reducing CPU or template evidence."
	}
	return item
}

func accessProblem(states ...model.AccessState) (model.CapabilityStatus, bool) {
	unavailable := false
	permissionDenied := false
	for _, state := range states {
		switch state {
		case model.AccessOK:
		case model.AccessTimeout:
			return model.StatusTimeout, true
		case model.AccessPermissionDenied:
			permissionDenied = true
		default:
			unavailable = true
		}
	}
	if permissionDenied {
		return model.StatusPermissionDenied, true
	}
	if unavailable {
		return model.StatusUnavailable, true
	}
	return "", false
}

func accessFact(state model.AccessState) string {
	if state == model.AccessUnavailable {
		return "unavailable"
	}
	return string(state)
}

func pidNamespaceFact(state model.PIDNamespaceState) string {
	if state == model.PIDNamespaceUnknown {
		return "unknown"
	}
	return string(state)
}

func threadCoverageMissing(snapshot model.ProbeSnapshot) (string, string) {
	if snapshot.Threads.Access != model.AccessOK {
		return "", ""
	}
	if snapshot.Threads.Total == 0 {
		return "no non-probe threads observed", ""
	}
	var instrumentationMissing string
	switch {
	case snapshot.Threads.Instrumented == 0:
		instrumentationMissing = "no threads with statement instrumentation"
	case snapshot.Threads.Instrumented < snapshot.Threads.Total:
		instrumentationMissing = fmt.Sprintf(
			"only %d of %d threads have statement instrumentation",
			snapshot.Threads.Instrumented,
			snapshot.Threads.Total,
		)
	}
	var historyMissing string
	switch {
	case snapshot.Threads.HistoryEnabled == 0:
		historyMissing = "no threads with statement history enabled"
	case snapshot.Threads.HistoryEnabled < snapshot.Threads.Total:
		historyMissing = fmt.Sprintf(
			"only %d of %d threads have statement history enabled",
			snapshot.Threads.HistoryEnabled,
			snapshot.Threads.Total,
		)
	}
	return instrumentationMissing, historyMissing
}

func summaryFailureImpact(status model.CapabilityStatus) string {
	switch status {
	case model.StatusTimeout:
		return "Statement summary probe timed out; per-template increments are unavailable and must not raise confidence."
	case model.StatusPermissionDenied:
		return "Statement summary tables are not readable; per-template increments are unavailable and short high-frequency SQL must not be ranked."
	default:
		return "Statement summary metadata is unavailable; per-template increments cannot be trusted and short high-frequency SQL must not be ranked."
	}
}

func historyFailureImpact(status model.CapabilityStatus) string {
	switch status {
	case model.StatusTimeout:
		return "Statement history probe timed out; completed statement context and source samples are unavailable."
	case model.StatusPermissionDenied:
		return "Statement history tables are not readable; completed statement context and source samples are unavailable."
	default:
		return "Statement history metadata is unavailable; completed statement context and source samples cannot be confirmed."
	}
}

func timingFailureImpact(status model.CapabilityStatus) string {
	switch status {
	case model.StatusTimeout:
		return "Statement timing probe timed out; event durations and average execution time must remain unknown."
	case model.StatusPermissionDenied:
		return "Timing metadata or event timing is unreadable; average execution time must remain unknown."
	default:
		return "Timing metadata or event timing is unavailable; average execution time must remain unknown."
	}
}

func threadFailureImpact(status model.CapabilityStatus) string {
	switch status {
	case model.StatusTimeout:
		return "Thread mapping probe timed out; Linux thread CPU cannot be attributed to MySQL threads, so use process totals and SQL workload only, and never substitute connection IDs for TIDs."
	case model.StatusPermissionDenied:
		return "Thread mapping is unreadable; Linux thread CPU cannot be attributed to MySQL threads, so use process totals and SQL workload only, and never substitute connection IDs for TIDs."
	default:
		return "Thread mapping is unavailable; Linux thread CPU cannot be attributed to MySQL threads, so use process totals and SQL workload only, and never substitute connection IDs for TIDs."
	}
}
