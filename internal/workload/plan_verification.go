package workload

import (
	"math"
	"strings"
)

func TruthPlanFailureReason(cfg Config, target Target, truth Truth) string {
	if cfg.Scenario != ScenarioIndexed {
		return "truth_scenario_unsupported"
	}
	if err := cfg.Validate(); err != nil {
		return "truth_config_invalid"
	}
	if err := target.Validate(); err != nil {
		return "truth_target_invalid"
	}
	target.Database = strings.TrimSpace(target.Database)

	switch {
	case truth.SchemaVersion != TruthSchemaVersion:
		return "truth_schema_version_mismatch"
	case truth.RuleVersion != TruthRuleVersion:
		return "truth_rule_version_mismatch"
	case truth.Target.Database != target.Database:
		return "truth_target_database_mismatch"
	case truth.Scenario != cfg.Scenario:
		return "truth_scenario_mismatch"
	case truth.Seed != cfg.Seed:
		return "truth_seed_mismatch"
	case truth.Rate != cfg.Rate:
		return "truth_rate_mismatch"
	case truth.AffectedRate != cfg.AffectedRate:
		return "truth_affected_rate_mismatch"
	case truth.Concurrency != cfg.Concurrency:
		return "truth_concurrency_mismatch"
	case truth.StartDelayNS != cfg.StartDelay.Nanoseconds():
		return "truth_start_delay_mismatch"
	case truth.PhaseOffsetNS != cfg.PhaseOffset.Nanoseconds():
		return "truth_phase_offset_mismatch"
	case truth.DurationNS != cfg.Duration.Nanoseconds():
		return "truth_duration_mismatch"
	case truth.Rows != cfg.Rows:
		return "truth_rows_mismatch"
	case truth.Table != cfg.Table:
		return "truth_table_mismatch"
	case truth.LongIterations != cfg.LongIterations:
		return "truth_long_iterations_mismatch"
	}

	plan := BuildPlan(cfg)
	if truth.PlanSHA256 != plan.PlanSHA256 {
		return "truth_plan_sha256_mismatch"
	}
	if truth.PlannedOperations != len(plan.Operations) {
		return "truth_planned_operations_mismatch"
	}

	expectedTemplates := workloadTemplates(cfg, target)
	expectedByID := make(map[TemplateID]templateDefinition, len(expectedTemplates))
	expectedPrimary := make([]TemplateID, 0, len(expectedTemplates))
	expectedAffected := make([]TemplateID, 0, len(expectedTemplates))
	for _, definition := range expectedTemplates {
		expectedByID[definition.id] = definition
		if definition.role == RolePrimary {
			expectedPrimary = append(expectedPrimary, definition.id)
		} else {
			expectedAffected = append(expectedAffected, definition.id)
		}
	}
	if len(truth.Templates) > len(expectedByID) {
		for _, template := range truth.Templates {
			if _, ok := expectedByID[template.TemplateID]; !ok {
				return "truth_template_unexpected"
			}
		}
	}
	seenTemplates := make(map[TemplateID]struct{}, len(truth.Templates))
	for _, template := range truth.Templates {
		expected, ok := expectedByID[template.TemplateID]
		if !ok {
			return "truth_template_unexpected"
		}
		if _, duplicate := seenTemplates[template.TemplateID]; duplicate {
			return "truth_template_unexpected"
		}
		seenTemplates[template.TemplateID] = struct{}{}
		if template.Role != expected.role {
			return "truth_template_role_mismatch"
		}
		if template.SQLTemplate != expected.sql {
			return "truth_template_sql_mismatch"
		}
	}
	for _, expected := range expectedTemplates {
		if _, ok := seenTemplates[expected.id]; !ok {
			return "truth_template_missing"
		}
	}
	if !equalTemplateIDs(truth.PrimaryTemplateIDs, expectedPrimary) {
		return "truth_primary_template_ids_mismatch"
	}
	if !equalTemplateIDs(truth.AffectedTemplateIDs, expectedAffected) {
		return "truth_affected_template_ids_mismatch"
	}

	if len(truth.Connections) != cfg.Concurrency {
		return "truth_connections_mismatch"
	}
	connectionBySlot := make(map[int]*ConnectionRecord, len(truth.Connections))
	seenConnectionIDs := make(map[int64]struct{}, len(truth.Connections))
	for index := range truth.Connections {
		connection := &truth.Connections[index]
		if connection.Slot < 1 || connection.Slot > cfg.Concurrency {
			return "truth_connection_slots_mismatch"
		}
		if _, duplicate := connectionBySlot[connection.Slot]; duplicate {
			return "truth_connection_slots_mismatch"
		}
		if connection.MySQLConnectionID <= 0 {
			return "truth_connection_ids_invalid"
		}
		if _, duplicate := seenConnectionIDs[connection.MySQLConnectionID]; duplicate {
			return "truth_connection_ids_invalid"
		}
		connectionBySlot[connection.Slot] = connection
		seenConnectionIDs[connection.MySQLConnectionID] = struct{}{}
		if !countsConserved(connection.Counts) {
			return "truth_connection_counts_invalid"
		}
	}

	expectedExecutionCount := cfg.Concurrency * len(expectedTemplates)
	if len(truth.Executions) != expectedExecutionCount {
		return "truth_executions_mismatch"
	}
	plannedByPair := make(map[executionKey]int, len(plan.Operations))
	for _, operation := range plan.Operations {
		plannedByPair[executionKey{
			slot:       operation.ConnectionSlot,
			templateID: operation.Template,
		}]++
	}
	seenExecutions := make(map[executionKey]struct{}, len(truth.Executions))
	slotTotals := make(map[int]Counts, cfg.Concurrency)
	templateTotals := make(map[TemplateID]Counts, len(expectedTemplates))
	var executionTotals Counts
	for index := range truth.Executions {
		execution := &truth.Executions[index]
		key := executionKey{
			slot:       execution.ConnectionSlot,
			templateID: execution.TemplateID,
		}
		connection, slotExists := connectionBySlot[execution.ConnectionSlot]
		expected, templateExists := expectedByID[execution.TemplateID]
		if !slotExists ||
			!templateExists ||
			connection.MySQLConnectionID != execution.MySQLConnectionID ||
			expected.role != execution.Role {
			return "truth_execution_identity_mismatch"
		}
		if _, duplicate := seenExecutions[key]; duplicate {
			return "truth_executions_mismatch"
		}
		seenExecutions[key] = struct{}{}
		if !countsConserved(execution.Counts) {
			return "truth_execution_counts_invalid"
		}
		if execution.Started > plannedByPair[key] {
			return "truth_execution_exceeds_plan"
		}
		slotTotals[key.slot] = addCounts(slotTotals[key.slot], execution.Counts)
		templateTotals[key.templateID] = addCounts(
			templateTotals[key.templateID],
			execution.Counts,
		)
		executionTotals = addCounts(executionTotals, execution.Counts)
	}
	if len(seenExecutions) != expectedExecutionCount {
		return "truth_executions_mismatch"
	}

	for slot := 1; slot <= cfg.Concurrency; slot++ {
		if slotTotals[slot] != connectionBySlot[slot].Counts {
			return "truth_connection_execution_totals_mismatch"
		}
	}
	for _, expected := range expectedTemplates {
		template := templateRecordByID(truth.Templates, expected.id)
		if template == nil || templateTotals[expected.id] != template.Counts {
			return "truth_template_execution_totals_mismatch"
		}
	}
	if truth.Actual != executionTotals {
		return "truth_actual_totals_mismatch"
	}
	if truth.Actual.Failed != 0 {
		return "truth_actual_failed"
	}
	if truth.StopReason != StopCompleted {
		return "truth_stop_reason_invalid"
	}
	if !truth.Cleanup.Attempted || !truth.Cleanup.Succeeded {
		return "truth_cleanup_incomplete"
	}
	if !validCleanupErrorClass(truth.Cleanup) {
		return "truth_cleanup_type_invalid"
	}

	planned := len(plan.Operations)
	allowedTail := int(math.Max(
		float64(cfg.Concurrency),
		math.Ceil(float64(planned)*0.01),
	))
	unstarted := planned - truth.Actual.Started
	if unstarted > allowedTail {
		return "truth_unstarted_out_of_bounds"
	}
	completedFloor := planned - allowedTail
	if completedFloor < 1 {
		completedFloor = 1
	}
	if truth.Actual.Completed < completedFloor {
		return "truth_completed_below_floor"
	}
	return ""
}

type executionKey struct {
	slot       int
	templateID TemplateID
}

func countsConserved(value Counts) bool {
	return value.Started >= 0 &&
		value.Completed >= 0 &&
		value.Canceled >= 0 &&
		value.Failed >= 0 &&
		value.Started == value.Completed+value.Canceled+value.Failed
}

func validCleanupErrorClass(record CleanupRecord) bool {
	return strings.TrimSpace(record.ErrorClass) == ""
}

func addCounts(left, right Counts) Counts {
	return Counts{
		Started:   left.Started + right.Started,
		Completed: left.Completed + right.Completed,
		Canceled:  left.Canceled + right.Canceled,
		Failed:    left.Failed + right.Failed,
	}
}

func templateRecordByID(values []TemplateRecord, id TemplateID) *TemplateRecord {
	for index := range values {
		if values[index].TemplateID == id {
			return &values[index]
		}
	}
	return nil
}

func equalTemplateIDs(left, right []TemplateID) bool {
	if len(left) != len(right) {
		return false
	}
	counts := make(map[TemplateID]int, len(left))
	for _, value := range left {
		counts[value]++
	}
	for _, value := range right {
		if counts[value] == 0 {
			return false
		}
		counts[value]--
	}
	return true
}
