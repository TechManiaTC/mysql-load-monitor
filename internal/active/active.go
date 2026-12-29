package active

import (
	"sort"
	"strconv"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
	"mysql-load-monitor/internal/protocol"
	recordpkg "mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

const (
	SchemaVersion = "loadmon.active.v1"
	StaleAfter    = 30 * time.Second

	reasonSourceNotObserved = "source_not_observed"
)

type State string

const (
	StateActive      State = "active"
	StateEmpty       State = "empty"
	StateStale       State = "stale"
	StateUnavailable State = "unavailable"
)

type Freshness string

const (
	FreshnessFresh       Freshness = "fresh"
	FreshnessStale       Freshness = "stale"
	FreshnessUnavailable Freshness = "unavailable"
)

type Instance struct {
	InstanceID     string `json:"instance_id"`
	Alias          string `json:"alias"`
	InstanceNumber string `json:"instance_number"`
	TargetDatabase string `json:"target_database"`
}

type Observation struct {
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	ServerGeneration  string
	Observations      *protocol.Observations
}

type Query struct {
	Instance          Instance
	LatestCollectedAt *time.Time
	LatestQuality     protocol.Quality
	Observations      []Observation
	Now               time.Time
}

type Document struct {
	SchemaVersion       string      `json:"schema_version"`
	GeneratedAt         time.Time   `json:"generated_at"`
	Instance            Instance    `json:"instance"`
	SnapshotAt          *time.Time  `json:"snapshot_at"`
	State               State       `json:"state"`
	Freshness           Freshness   `json:"freshness"`
	Disconnected        bool        `json:"disconnected"`
	StaleReason         string      `json:"stale_reason,omitempty"`
	ObservationComplete bool        `json:"observation_complete"`
	Statements          []Statement `json:"statements"`
}

type Statement struct {
	ExecutionID       string              `json:"execution_id"`
	ThreadID          uint64              `json:"thread_id"`
	EventID           uint64              `json:"event_id"`
	TemplateID        string              `json:"template_id"`
	Scope             model.SourceScope   `json:"scope"`
	ObservedElapsedNS *int64              `json:"observed_elapsed_ns"`
	ElapsedNS         *int64              `json:"elapsed_ns,omitempty"`
	SQLText           *string             `json:"sql_text,omitempty"`
	SQLStatus         string              `json:"sql_status"`
	WaitState         string              `json:"wait_state"`
	WaitEventTemplate string              `json:"wait_event_template,omitempty"`
	LockWaitNS        *uint64             `json:"lock_wait_ns,omitempty"`
	MappingStatus     model.MappingStatus `json:"mapping_status"`
	Sources           []Source            `json:"sources"`
}

type Source struct {
	Kind           model.SourceKind  `json:"kind"`
	Apps           []string          `json:"apps"`
	Method         *string           `json:"method,omitempty"`
	Route          *string           `json:"route,omitempty"`
	Task           *string           `json:"task,omitempty"`
	Scope          model.SourceScope `json:"scope"`
	UnknownReasons []string          `json:"unknown_reasons,omitempty"`
}

type attributionSnapshot struct {
	row   Observation
	round model.AttributionRound
}

func Build(query Query) Document {
	document := Document{
		SchemaVersion: SchemaVersion,
		GeneratedAt:   query.Now.UTC(),
		Instance:      query.Instance,
		State:         StateUnavailable,
		Freshness:     FreshnessUnavailable,
		Statements:    []Statement{},
	}
	document.Disconnected, document.StaleReason = connectionState(query)
	rounds := make([]attributionSnapshot, 0, len(query.Observations))
	for _, observation := range query.Observations {
		if observation.Observations == nil ||
			observation.Observations.Attribution == nil {
			continue
		}
		round := sanitizeAttributionRound(
			*observation.Observations.Attribution,
		)
		if !validAttributionRound(round) {
			continue
		}
		rounds = append(rounds, attributionSnapshot{
			row:   observation,
			round: round,
		})
	}
	if len(rounds) == 0 {
		return document
	}
	sort.SliceStable(rounds, func(i, j int) bool {
		left := rounds[i]
		right := rounds[j]
		if !left.round.Activity.CapturedAt.Equal(right.round.Activity.CapturedAt) {
			return left.round.Activity.CapturedAt.Before(
				right.round.Activity.CapturedAt,
			)
		}
		if !left.row.CollectedAt.Equal(right.row.CollectedAt) {
			return left.row.CollectedAt.Before(right.row.CollectedAt)
		}
		if left.row.CaptureGeneration != right.row.CaptureGeneration {
			return left.row.CaptureGeneration < right.row.CaptureGeneration
		}
		return left.row.Sequence < right.row.Sequence
	})

	latest := rounds[len(rounds)-1]
	snapshotAt := latest.round.Activity.CapturedAt.UTC()
	document.SnapshotAt = &snapshotAt
	document.ObservationComplete = diagnosis.AttributionActivityUsable(
		latest.round.Activity,
	)
	snapshotExpired := snapshotAge(query.Now, snapshotAt) >= StaleAfter
	if document.Disconnected || snapshotExpired {
		document.Freshness = FreshnessStale
		document.State = StateStale
		if document.StaleReason == "" {
			document.StaleReason = "snapshot_stale"
		}
	} else {
		document.Freshness = FreshnessFresh
	}
	if !document.ObservationComplete {
		if document.State != StateStale {
			document.State = StateUnavailable
		}
		return document
	}

	history := relevantAttributionHistory(rounds)
	report, err := replaySelectedAttribution(query, latest, history)
	if err != nil || len(report.Rounds) == 0 ||
		len(report.Rounds[len(report.Rounds)-1].ActiveExecutions) == 0 {
		if document.State != StateStale {
			document.State = StateEmpty
		}
		return document
	}
	latestReport := report.Rounds[len(report.Rounds)-1]
	executions := make(map[string]model.ExecutionAttributionReport, len(report.Executions))
	for _, execution := range report.Executions {
		executions[execution.ExecutionID] = execution
	}
	for _, active := range latestReport.ActiveExecutions {
		execution, ok := executions[active.ExecutionID]
		if !ok {
			continue
		}
		firstIndex := firstObservedRoundIndex(history, execution)
		sources := sourcesForExecution(
			query,
			history,
			firstIndex,
			active,
		)
		scope, sources := normalizeSources(sources)
		elapsedNS, sqlText, sqlStatus := executionEvidence(query, history, firstIndex, active, latest)
		statement := Statement{
			ExecutionID:       active.ExecutionID,
			ThreadID:          active.ThreadID,
			EventID:           active.EventID,
			TemplateID:        safeTemplate(execution.TemplateID),
			Scope:             scope,
			ObservedElapsedNS: cloneInt64(execution.ObservedElapsedNS),
			ElapsedNS:         elapsedNS,
			SQLText:           sqlText,
			SQLStatus:         sqlStatus,
			WaitState:         safeWaitState(execution.WaitState),
			WaitEventTemplate: safeWaitTemplate(
				execution.WaitState,
				execution.WaitEventTemplate,
			),
			LockWaitNS:    cloneUint64(execution.LockWaitNS),
			MappingStatus: execution.MappingStatus,
			Sources:       sources,
		}
		if statement.ObservedElapsedNS == nil {
			statement.ObservedElapsedNS = cloneInt64(active.ObservedElapsedNS)
		}
		document.Statements = append(document.Statements, statement)
	}
	if document.State != StateStale {
		if len(document.Statements) == 0 {
			document.State = StateEmpty
		} else {
			document.State = StateActive
		}
	}
	return document
}

func firstObservedRoundIndex(
	history []attributionSnapshot,
	execution model.ExecutionAttributionReport,
) int {
	for index, item := range history {
		if item.round.Activity.CapturedAt.Equal(execution.FirstObservedAt) &&
			roundHasActiveExecution(item.round, execution.ThreadID, execution.EventID) {
			return index
		}
	}
	return max(0, len(history)-1)
}

func roundHasActiveExecution(
	round model.AttributionRound,
	threadID uint64,
	eventID uint64,
) bool {
	for _, thread := range round.Activity.Threads {
		if thread.ThreadID != threadID {
			continue
		}
		for _, statement := range thread.Statements {
			if statement.EventID == eventID && statement.EndEventID == nil {
				return true
			}
		}
	}
	return false
}

func sourcesForExecution(
	query Query,
	history []attributionSnapshot,
	firstIndex int,
	activeExecution model.ActiveExecutionObservation,
) []Source {
	if len(history) == 0 {
		return nil
	}
	first := history[firstIndex]
	latest := history[len(history)-1]
	attributionGenerations := make([]observationGeneration, 0, len(history)-firstIndex)
	sameBatch := make(map[string]struct{})
	for _, item := range history[firstIndex:] {
		generation := parseObservationGeneration(item.row)
		if generation.present {
			attributionGenerations = append(attributionGenerations, generation)
		}
		sameBatch[batchKey(item.row)] = struct{}{}
	}
	samples := make([]model.SourceSample, 0)
	for _, row := range query.Observations {
		if row.Observations == nil || row.Observations.Source == nil {
			continue
		}
		if !rowWithinExecutionWindow(row, first.row, latest.row) {
			continue
		}
		sample := row.Observations.Source
		if !sourceMatchesExecution(
			row,
			sample,
			activeExecution.ThreadID,
			activeExecution.EventID,
			attributionGenerations,
			sameBatch,
		) {
			continue
		}
		filtered := make([]model.SourceObservation, 0, len(sample.Observations))
		for _, observation := range sample.Observations {
			if observation.ThreadID != activeExecution.ThreadID ||
				observation.EventID != activeExecution.EventID {
				continue
			}
			filtered = append(filtered, sanitizeSourceObservation(observation))
		}
		if len(filtered) == 0 {
			continue
		}
		sampleCopy := *sample
		sampleCopy.Sequence = 1
		sampleCopy.Observations = filtered
		if !validSourceSample(sampleCopy) {
			continue
		}
		sampleCopy.Sequence = uint64(len(samples) + 1)
		samples = append(samples, sampleCopy)
	}
	if len(samples) == 0 {
		return nil
	}
	report, err := replay.ReplaySource(model.SourceReplayRecord{
		SchemaVersion:       model.SourceSchemaVersion,
		RuleVersion:         model.SourceRuleVersion,
		InstanceID:          safeIdentifier(query.Instance.InstanceID, "instance"),
		CaptureGeneration:   safeIdentifier(latest.row.CaptureGeneration, "capture"),
		TargetDatabase:      safeIdentifier(query.Instance.TargetDatabase, "target"),
		RequestedIntervalNS: int64(time.Second),
		Samples:             samples,
	})
	if err != nil {
		return nil
	}
	output := make([]Source, 0)
	for _, template := range report.Templates {
		for _, group := range template.Sources {
			output = append(output, safeSourceGroup(group))
		}
	}
	return output
}

func rowWithinExecutionWindow(
	row Observation,
	first Observation,
	latest Observation,
) bool {
	if row.CollectedAt.Before(first.CollectedAt) ||
		row.CollectedAt.After(latest.CollectedAt) {
		return false
	}
	if row.CollectedAt.Equal(first.CollectedAt) &&
		row.CaptureGeneration == first.CaptureGeneration &&
		row.Sequence < first.Sequence {
		return false
	}
	if row.CollectedAt.Equal(latest.CollectedAt) &&
		row.CaptureGeneration == latest.CaptureGeneration &&
		row.Sequence > latest.Sequence {
		return false
	}
	return true
}

func sourceMatchesExecution(
	row Observation,
	sample *model.SourceSample,
	threadID uint64,
	eventID uint64,
	attributionGenerations []observationGeneration,
	sameBatch map[string]struct{},
) bool {
	matches := false
	for _, observation := range sample.Observations {
		if observation.ThreadID == threadID && observation.EventID == eventID {
			matches = true
			break
		}
	}
	if !matches {
		return false
	}
	rowGeneration := parseObservationGeneration(row)
	sampleGeneration := parseSourceSampleGeneration(sample)
	if len(attributionGenerations) == 0 {
		_, same := sameBatch[batchKey(row)]
		return same
	}
	for _, generation := range attributionGenerations {
		if rowGeneration.present &&
			!sameObservationGeneration(generation, rowGeneration) {
			continue
		}
		if sampleGeneration.present &&
			!sameObservationGeneration(generation, sampleGeneration) {
			continue
		}
		if !rowGeneration.present && !sampleGeneration.present {
			if _, same := sameBatch[batchKey(row)]; !same {
				continue
			}
		}
		return true
	}
	return false
}

func parseSourceSampleGeneration(
	sample *model.SourceSample,
) observationGeneration {
	if sample == nil || sample.ServerGeneration == nil {
		return observationGeneration{}
	}
	return observationGeneration{
		present:   true,
		uuid:      sample.ServerGeneration.UUID,
		startedAt: sample.ServerGeneration.StartedAtUnixSeconds,
	}
}

func batchKey(row Observation) string {
	if row.CaptureGeneration == "" {
		return ""
	}
	return row.CaptureGeneration + ":" + strconv.FormatInt(row.Sequence, 10)
}

func sanitizeSourceObservation(
	observation model.SourceObservation,
) model.SourceObservation {
	output := observation
	if !privacy.ValidTemplate(output.TemplateID) {
		output.TemplateID = "active-event:unknown"
	}
	switch output.Scope {
	case model.SourceScopeTargetDatabase,
		model.SourceScopeOtherDatabase,
		model.SourceScopeUnknown:
	default:
		output.Scope = model.SourceScopeUnknown
	}
	if output.ElapsedNS != nil && *output.ElapsedNS < 0 {
		output.ElapsedNS = nil
	}
	text, textStatus := safeDigestText(output)
	output.DigestText = text
	output.DigestStatus = model.DigestTemplateStatus(textStatus)
	if privacy.ValidSourceIdentity(output.Source) {
		output.Source = cloneSourceIdentity(output.Source)
		return output
	}
	output.Source = model.SourceIdentity{
		Kind:   model.SourceKindUnknown,
		Reason: model.SourceReasonUnsafeValue,
	}
	return output
}

func safeDigestText(observation model.SourceObservation) (*string, string) {
	switch observation.DigestStatus {
	case model.DigestTemplateAvailable:
		if observation.DigestText == nil {
			return nil, string(model.DigestTemplateMissing)
		}
		sanitized, status := privacy.SanitizeDigestText(*observation.DigestText, 1024)
		if status == model.DigestTemplateAvailable && sanitized == *observation.DigestText {
			text := sanitized
			return &text, string(status)
		}
		return nil, string(model.DigestTemplateUnsafe)
	case model.DigestTemplateTruncated:
		return nil, string(model.DigestTemplateTruncated)
	case model.DigestTemplateUnsafe:
		return nil, string(model.DigestTemplateUnsafe)
	default:
		return nil, string(model.DigestTemplateMissing)
	}
}

func executionEvidence(query Query, history []attributionSnapshot, firstIndex int, activeExecution model.ActiveExecutionObservation, latest attributionSnapshot) (*int64, *string, string) {
	var elapsed *int64
	var sqlText *string
	status := string(model.DigestTemplateMissing)
	for _, thread := range latest.round.Activity.Threads {
		if thread.ThreadID != activeExecution.ThreadID {
			continue
		}
		for _, statement := range thread.Statements {
			if statement.EventID == activeExecution.EventID && statement.ElapsedNS != nil && *statement.ElapsedNS >= 0 {
				value := *statement.ElapsedNS
				elapsed = &value
			}
		}
	}
	if len(history) == 0 {
		return elapsed, nil, status
	}
	first := history[firstIndex]
	attributionGenerations := make([]observationGeneration, 0, len(history)-firstIndex)
	sameBatch := make(map[string]struct{})
	for _, item := range history[firstIndex:] {
		if generation := parseObservationGeneration(item.row); generation.present {
			attributionGenerations = append(attributionGenerations, generation)
		}
		sameBatch[batchKey(item.row)] = struct{}{}
	}
	for _, row := range query.Observations {
		if row.Observations == nil || row.Observations.Source == nil {
			continue
		}
		if !rowWithinExecutionWindow(row, first.row, latest.row) {
			continue
		}
		if !sourceMatchesExecution(row, row.Observations.Source, activeExecution.ThreadID, activeExecution.EventID, attributionGenerations, sameBatch) {
			continue
		}
		for _, observation := range row.Observations.Source.Observations {
			if observation.ThreadID != activeExecution.ThreadID || observation.EventID != activeExecution.EventID {
				continue
			}
			if observation.ElapsedNS != nil && *observation.ElapsedNS >= 0 && elapsed == nil {
				value := *observation.ElapsedNS
				elapsed = &value
			}
			text, textStatus := safeDigestText(observation)
			if text != nil {
				sqlText = text
				status = textStatus
			} else if status == string(model.DigestTemplateMissing) {
				status = textStatus
			}
		}
	}
	if sqlText != nil {
		status = string(model.DigestTemplateAvailable)
	}
	return elapsed, sqlText, status
}

func cloneSourceIdentity(value model.SourceIdentity) model.SourceIdentity {
	output := value
	output.App = cloneString(value.App)
	output.Method = cloneString(value.Method)
	output.Route = cloneString(value.Route)
	output.Task = cloneString(value.Task)
	return output
}

func validSourceSample(sample model.SourceSample) bool {
	return recordpkg.ValidateSource(model.SourceReplayRecord{
		SchemaVersion:       model.SourceSchemaVersion,
		RuleVersion:         model.SourceRuleVersion,
		InstanceID:          "validation-instance",
		CaptureGeneration:   "validation-capture",
		TargetDatabase:      "validation_target",
		RequestedIntervalNS: int64(time.Second),
		Samples:             []model.SourceSample{sample},
	}) == nil
}

func safeSourceGroup(group model.SourceGroupReport) Source {
	scope := group.Scope
	switch scope {
	case model.SourceScopeTargetDatabase,
		model.SourceScopeOtherDatabase,
		model.SourceScopeUnknown:
	default:
		scope = model.SourceScopeUnknown
	}
	identity := model.SourceIdentity{
		Kind:   group.Kind,
		Method: cloneString(group.Method),
		Route:  cloneString(group.Route),
		Task:   cloneString(group.Task),
	}
	if group.Kind == model.SourceKindUnknown {
		reasons := make([]string, 0, len(group.UnknownReasons))
		for _, unknown := range group.UnknownReasons {
			candidate := model.SourceIdentity{
				Kind:   model.SourceKindUnknown,
				Reason: unknown.Reason,
			}
			if privacy.ValidSourceIdentity(candidate) {
				reasons = append(reasons, string(unknown.Reason))
			}
		}
		if len(reasons) == 0 {
			reasons = []string{string(model.SourceReasonUnsupported)}
		}
		return Source{
			Kind:           model.SourceKindUnknown,
			Apps:           []string{},
			Scope:          scope,
			UnknownReasons: reasons,
		}
	}
	apps := make([]string, 0, len(group.Apps))
	for _, app := range group.Apps {
		candidate := identity
		value := app
		candidate.App = &value
		if privacy.ValidSourceIdentity(candidate) {
			apps = append(apps, app)
		}
	}
	candidate := identity
	if !privacy.ValidSourceIdentity(candidate) {
		return Source{
			Kind:           model.SourceKindUnknown,
			Apps:           []string{},
			Scope:          scope,
			UnknownReasons: []string{string(model.SourceReasonUnsafeValue)},
		}
	}
	return Source{
		Kind:   group.Kind,
		Apps:   apps,
		Method: cloneString(group.Method),
		Route:  cloneString(group.Route),
		Task:   cloneString(group.Task),
		Scope:  scope,
	}
}

func normalizeSources(sources []Source) (model.SourceScope, []Source) {
	if len(sources) == 0 {
		return model.SourceScopeUnknown, []Source{{
			Kind:           model.SourceKindUnknown,
			Apps:           []string{},
			Scope:          model.SourceScopeUnknown,
			UnknownReasons: []string{reasonSourceNotObserved},
		}}
	}
	scope := sources[0].Scope
	for _, source := range sources[1:] {
		if source.Scope != scope {
			scope = model.SourceScopeUnknown
		}
	}
	if scope == "" {
		scope = model.SourceScopeUnknown
	}
	return scope, sources
}

func safeIdentifier(value, fallback string) string {
	if recordpkg.ValidIdentifier(value) {
		return value
	}
	return fallback
}

func cloneString(value *string) *string {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func connectionState(query Query) (bool, string) {
	if hasQualityFlag(query.LatestQuality.Flags, "database_disconnected") {
		return true, "database_disconnected"
	}
	if hasQualityFlag(query.LatestQuality.Flags, "collection_failed") {
		return true, "collection_failed"
	}
	if query.LatestCollectedAt == nil {
		return false, ""
	}
	if snapshotAge(query.Now, *query.LatestCollectedAt) >= StaleAfter {
		return true, "heartbeat_stale"
	}
	return false, ""
}

func snapshotAge(now, at time.Time) time.Duration {
	if now.IsZero() || at.IsZero() {
		return StaleAfter
	}
	age := now.UTC().Sub(at.UTC())
	if age < 0 {
		return 0
	}
	return age
}

func hasQualityFlag(flags []string, wanted string) bool {
	for _, flag := range flags {
		if flag == wanted {
			return true
		}
	}
	return false
}

func relevantAttributionHistory(rounds []attributionSnapshot) []attributionSnapshot {
	if len(rounds) == 0 {
		return nil
	}
	output := []attributionSnapshot{rounds[len(rounds)-1]}
	next := rounds[len(rounds)-1]
	latestGeneration := parseObservationGeneration(next.row)
	for index := len(rounds) - 2; index >= 0; index-- {
		current := rounds[index]
		if current.round.Activity.CapturedAt.After(next.round.Activity.CapturedAt) ||
			current.round.Post.MonotonicNS > next.round.Pre.MonotonicNS {
			break
		}
		currentGeneration := parseObservationGeneration(current.row)
		if latestGeneration.present &&
			currentGeneration.present &&
			!sameObservationGeneration(latestGeneration, currentGeneration) {
			break
		}
		output = append(output, current)
		next = current
	}
	for left, right := 0, len(output)-1; left < right; left, right = left+1, right-1 {
		output[left], output[right] = output[right], output[left]
	}
	return output
}

func replaySelectedAttribution(
	query Query,
	latest attributionSnapshot,
	history []attributionSnapshot,
) (model.AttributionReplayReport, error) {
	rounds := make([]model.AttributionRound, 0, len(history))
	for index, item := range history {
		round := item.round
		round.Sequence = uint64(index + 1)
		rounds = append(rounds, round)
	}
	instanceID := query.Instance.InstanceID
	if !recordpkg.ValidIdentifier(instanceID) {
		instanceID = "instance"
	}
	captureGeneration := latest.row.CaptureGeneration
	if !recordpkg.ValidIdentifier(captureGeneration) {
		captureGeneration = "capture"
	}
	return replay.ReplayAttribution(model.AttributionReplayRecord{
		SchemaVersion:       model.AttributionSchemaVersion,
		RuleVersion:         model.AttributionRuleVersion,
		InstanceID:          instanceID,
		CaptureGeneration:   captureGeneration,
		RequestedIntervalNS: int64(time.Second),
		Rounds:              rounds,
	})
}

type observationGeneration struct {
	present   bool
	uuid      string
	startedAt int64
}

func parseObservationGeneration(row Observation) observationGeneration {
	value := row.ServerGeneration
	if value == "" && row.Observations != nil {
		value = row.Observations.ServerGeneration
	}
	if value == "" {
		return observationGeneration{}
	}
	for index := len(value) - 1; index >= 0; index-- {
		if value[index] != ':' && value[index] != '@' {
			continue
		}
		if index == 0 || index == len(value)-1 {
			return observationGeneration{}
		}
		startedAt, err := strconv.ParseInt(value[index+1:], 10, 64)
		if err != nil {
			return observationGeneration{}
		}
		return observationGeneration{
			present:   true,
			uuid:      value[:index],
			startedAt: startedAt,
		}
	}
	return observationGeneration{}
}

func sameObservationGeneration(left, right observationGeneration) bool {
	if !left.present || !right.present || left.uuid != right.uuid {
		return false
	}
	difference := left.startedAt - right.startedAt
	if difference < 0 {
		difference = -difference
	}
	return difference <= 1
}

func validAttributionRound(round model.AttributionRound) bool {
	return recordpkg.ValidateAttribution(model.AttributionReplayRecord{
		SchemaVersion:       model.AttributionSchemaVersion,
		RuleVersion:         model.AttributionRuleVersion,
		InstanceID:          "validation-instance",
		CaptureGeneration:   "validation-capture",
		RequestedIntervalNS: int64(time.Second),
		Rounds:              []model.AttributionRound{round},
	}) == nil
}

func sanitizeAttributionRound(round model.AttributionRound) model.AttributionRound {
	output := round
	output.Activity.Threads = make(
		[]model.ActivityThread,
		len(round.Activity.Threads),
	)
	for index, thread := range round.Activity.Threads {
		output.Activity.Threads[index] = thread
		output.Activity.Threads[index].Statements = sanitizeStatements(
			thread.Statements,
		)
		output.Activity.Threads[index].History = sanitizeStatements(
			thread.History,
		)
		if output.Activity.Threads[index].Wait.State == model.WaitStateWaiting &&
			(!privacy.ValidTemplate(output.Activity.Threads[index].Wait.EventTemplate) ||
				!isWaitTemplate(output.Activity.Threads[index].Wait.EventTemplate)) {
			output.Activity.Threads[index].Wait.State = model.WaitStateUnknown
			output.Activity.Threads[index].Wait.EventTemplate = ""
		}
	}
	return output
}

func sanitizeStatements(
	statements []model.StatementActivity,
) []model.StatementActivity {
	if len(statements) == 0 {
		return statements
	}
	output := make([]model.StatementActivity, len(statements))
	for index, statement := range statements {
		output[index] = statement
		if !privacy.ValidTemplate(statement.TemplateID) {
			output[index].TemplateID = "active-event:unknown"
		}
	}
	return output
}

func isWaitTemplate(value string) bool {
	return len(value) >= len("wait-event:") &&
		value[:len("wait-event:")] == "wait-event:"
}

func safeTemplate(value string) string {
	if privacy.ValidTemplate(value) {
		return value
	}
	return "active-event:unknown"
}

func safeWaitState(value string) string {
	switch value {
	case model.WaitStateWaiting,
		model.WaitStateNotWaiting,
		model.WaitStateUnknown:
		return value
	default:
		return model.WaitStateUnknown
	}
}

func safeWaitTemplate(state, value string) string {
	if state != model.WaitStateWaiting ||
		!privacy.ValidTemplate(value) ||
		!isWaitTemplate(value) {
		return ""
	}
	return value
}

func cloneInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}
