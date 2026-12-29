package server

import (
	"errors"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

const (
	eventSQLSchemaVersion  = "loadmon.event_sql.v1"
	eventSQLDefaultPage    = 1
	eventSQLDefaultSize    = 10
	eventSQLMaxPageSize    = 50
	eventSQLMaxSearchRunes = 128
	eventSQLRankSort       = "rank"
)

type eventSQLQuery struct {
	View       string
	Search     string
	Metric     string
	Direction  string
	Page       int
	PageSize   int
	InstanceID string
}

type eventSQLDocument struct {
	SchemaVersion          string                   `json:"schema_version"`
	GeneratedAt            string                   `json:"generated_at"`
	Confirmed              bool                     `json:"confirmed"`
	EventID                string                   `json:"event_id"`
	InstanceID             string                   `json:"instance_id"`
	View                   string                   `json:"view"`
	Query                  eventSQLQueryDocument    `json:"query"`
	Quality                model.SQLWorkloadQuality `json:"quality"`
	Window                 *model.SQLWorkloadWindow `json:"window,omitempty"`
	ZeroDenominatorMetrics []string                 `json:"zero_denominator_metrics"`
	Missing                []string                 `json:"missing"`
	Total                  int                      `json:"total"`
	Page                   int                      `json:"page"`
	PageSize               int                      `json:"page_size"`
	TotalPages             int                      `json:"total_pages"`
	HasPrevious            bool                     `json:"has_previous"`
	HasNext                bool                     `json:"has_next"`
	Items                  []eventSQLItem           `json:"items"`
}

type eventSQLQueryDocument struct {
	View      string `json:"view"`
	Search    string `json:"search"`
	Metric    string `json:"metric"`
	Direction string `json:"direction"`
	Page      int    `json:"page"`
	PageSize  int    `json:"page_size"`
}

type eventSQLItem struct {
	Template                  model.RankingTemplateIdentity          `json:"template"`
	Rank                      int                                    `json:"rank"`
	InTopThree                bool                                   `json:"in_top_three"`
	Tied                      bool                                   `json:"tied"`
	TieGroup                  string                                 `json:"tie_group,omitempty"`
	TieSize                   int                                    `json:"tie_size"`
	CrossesTopThreeBoundary   bool                                   `json:"crosses_top_three_boundary"`
	EvidenceLevel             string                                 `json:"evidence_level"`
	Metric                    string                                 `json:"metric,omitempty"`
	Current                   model.SQLWorkloadMetrics               `json:"current"`
	Baseline                  model.SQLWorkloadMetrics               `json:"baseline"`
	PositiveIncrement         model.SQLWorkloadMetrics               `json:"positive_increment"`
	Dimensions                []model.RankingWorkloadDimension       `json:"dimensions"`
	RowsExaminedDecomposition *model.DigestRowsExaminedDecomposition `json:"rows_examined_decomposition,omitempty"`
	FirstAnomalyWindow        *model.RankingWindowReference          `json:"first_anomaly_window,omitempty"`
	BusyThreadSeconds         *uint64                                `json:"busy_thread_seconds,omitempty"`
	BusyThreadSupport         *model.RankingBusyThreadSupport        `json:"busy_thread_support,omitempty"`
	Evidence                  model.RankingEvidenceSet               `json:"evidence"`
	Assessments               []model.SQLWorkloadAssessment          `json:"assessments"`
	QueueEvidence             model.SQLWorkloadQueueEvidence         `json:"queue_evidence"`
	Source                    *model.SQLWorkloadSourceSummary        `json:"source,omitempty"`
	Missing                   []string                               `json:"missing"`
	MetricRanks               []model.SQLWorkloadCurrentCandidate    `json:"metric_ranks"`
}

var allowedEventSQLQueryKeys = map[string]struct{}{
	"instance_id": {},
	"view":        {},
	"search":      {},
	"metric":      {},
	"direction":   {},
	"page":        {},
	"page_size":   {},
}

func (s *Server) handleEventSQL(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	query, err := eventSQLQueryFromRequest(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_query"})
		return
	}
	event, ok := s.loadScopedEvent(w, r, query.InstanceID)
	if !ok {
		return
	}
	document, err := buildEventSQLDocument(event, query, s.config.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	writeJSON(w, http.StatusOK, document)
}

func eventSQLQueryFromRequest(r *http.Request) (eventSQLQuery, error) {
	values := r.URL.Query()
	for key, list := range values {
		if _, ok := allowedEventSQLQueryKeys[key]; !ok || len(list) != 1 {
			return eventSQLQuery{}, errors.New("invalid query key")
		}
	}
	query := eventSQLQuery{
		View:       strings.TrimSpace(values.Get("view")),
		Search:     strings.TrimSpace(values.Get("search")),
		Metric:     strings.TrimSpace(values.Get("metric")),
		Direction:  strings.TrimSpace(values.Get("direction")),
		Page:       eventSQLDefaultPage,
		PageSize:   eventSQLDefaultSize,
		InstanceID: strings.TrimSpace(values.Get("instance_id")),
	}
	if query.View == "" {
		query.View = "current"
	}
	if query.View != "current" && query.View != "new" {
		return eventSQLQuery{}, errors.New("invalid view")
	}
	if query.Metric == "" {
		if query.View == "new" {
			query.Metric = eventSQLRankSort
		} else {
			query.Metric = model.RankingMetricCompletions
		}
	}
	if query.Direction == "" {
		if query.Metric == eventSQLRankSort {
			query.Direction = "asc"
		} else {
			query.Direction = "desc"
		}
	}
	if query.Direction != "asc" && query.Direction != "desc" {
		return eventSQLQuery{}, errors.New("invalid direction")
	}
	if !validEventSQLMetric(query.View, query.Metric) {
		return eventSQLQuery{}, errors.New("invalid metric")
	}
	if utf8.RuneCountInString(query.Search) > eventSQLMaxSearchRunes ||
		strings.IndexFunc(query.Search, unicode.IsControl) >= 0 {
		return eventSQLQuery{}, errors.New("invalid search")
	}
	if len(query.InstanceID) > 256 {
		return eventSQLQuery{}, errors.New("invalid instance")
	}
	if raw := values.Get("page"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > 1_000_000 {
			return eventSQLQuery{}, errors.New("invalid page")
		}
		query.Page = value
	}
	if raw := values.Get("page_size"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > eventSQLMaxPageSize {
			return eventSQLQuery{}, errors.New("invalid page size")
		}
		query.PageSize = value
	}
	return query, nil
}

func validEventSQLMetric(view, metric string) bool {
	if metric == eventSQLRankSort {
		return view == "new"
	}
	rateMetrics := map[string]struct{}{
		model.RankingMetricCompletions:  {},
		model.RankingMetricRowsExamined: {},
		model.RankingMetricRowsSent:     {},
		model.RankingMetricRowsAffected: {},
		model.RankingMetricSortRows:     {},
		model.RankingMetricTmpDisk:      {},
		model.RankingMetricNoIndex:      {},
		model.RankingMetricErrors:       {},
	}
	if _, ok := rateMetrics[metric]; ok {
		return true
	}
	if view == "new" {
		return false
	}
	switch metric {
	case model.DiagnosisMetricAverageDurationMS,
		"rows_examined_per_completion",
		"rows_sent_per_completion",
		"rows_affected_per_completion",
		"sort_rows_per_completion",
		"tmp_disk_tables_per_completion",
		"no_index_used_per_completion",
		"errors_per_completion":
		return true
	default:
		return false
	}
}

func buildEventSQLDocument(
	event scopedEvent,
	query eventSQLQuery,
	generatedAt time.Time,
) (eventSQLDocument, error) {
	record := event.record
	instanceID := event.instanceID
	document := eventSQLDocument{
		SchemaVersion:          eventSQLSchemaVersion,
		GeneratedAt:            generatedAt.UTC().Format(time.RFC3339Nano),
		Confirmed:              record.Confirmed && record.Event != nil,
		InstanceID:             instanceID,
		View:                   query.View,
		Query:                  eventSQLQueryDocumentFrom(query),
		ZeroDenominatorMetrics: []string{},
		Missing:                []string{},
		Page:                   query.Page,
		PageSize:               query.PageSize,
		Items:                  []eventSQLItem{},
	}
	if record.Observation != nil && record.Event == nil {
		document.EventID = record.Observation.ID
	}
	if !document.Confirmed || record.Event == nil {
		return document, nil
	}
	document.EventID = record.Event.ID
	snapshot := record.Event.History.SQLWorkload
	if snapshot.SchemaVersion == "" {
		document.Missing = []string{"sql_workload_unavailable"}
		return document, nil
	}
	if snapshot.InstanceID != "" && snapshot.InstanceID != record.Event.InstanceID {
		return eventSQLDocument{}, errors.New("event SQL workload instance mismatch")
	}
	document.Quality = snapshot.Quality
	document.Window = snapshot.Window
	document.ZeroDenominatorMetrics = cloneSQLStrings(snapshot.ZeroDenominatorMetrics)
	document.Missing = mergeSQLStrings(
		document.Missing,
		snapshot.Quality.Ranking.Missing,
	)
	document.Missing = mergeSQLStrings(
		document.Missing,
		snapshot.Quality.Digest.Missing,
	)
	if snapshot.Quality.Source != nil {
		document.Missing = mergeSQLStrings(
			document.Missing,
			snapshot.Quality.Source.Missing,
		)
	}

	templates := make(map[string]model.SQLWorkloadTemplate, len(snapshot.Templates))
	for _, template := range snapshot.Templates {
		templates[eventSQLIdentityKey(template.Template)] = template
	}
	newCandidates := make(map[string]model.RankingCandidate, len(snapshot.NewWork))
	for _, candidate := range snapshot.NewWork {
		newCandidates[eventSQLIdentityKey(candidate.Template)] = candidate
	}

	items := make([]eventSQLItem, 0, len(snapshot.Current)+len(snapshot.NewWork))
	if query.View == "new" {
		for _, candidate := range snapshot.NewWork {
			key := eventSQLIdentityKey(candidate.Template)
			template, ok := templates[key]
			if !ok {
				template = model.SQLWorkloadTemplate{
					Template:      candidate.Template,
					Evidence:      candidate.Evidence,
					Assessments:   []model.SQLWorkloadAssessment{},
					QueueEvidence: model.SQLWorkloadQueueEvidence{Status: "not_recorded", Evidence: []model.RankingEvidenceItem{}, Missing: []string{}},
					Missing:       []string{},
				}
			}
			items = append(items, buildEventSQLNewItem(candidate, template))
		}
	} else {
		currentByKey := make(map[string][]model.SQLWorkloadCurrentCandidate)
		order := make([]string, 0)
		for _, candidate := range snapshot.Current {
			key := eventSQLIdentityKey(candidate.Template)
			if key == "" {
				continue
			}
			if _, ok := currentByKey[key]; !ok {
				order = append(order, key)
			}
			currentByKey[key] = append(currentByKey[key], candidate)
		}
		for _, key := range order {
			ranks := currentByKey[key]
			template, ok := templates[key]
			if !ok {
				template = model.SQLWorkloadTemplate{
					Template:      ranks[0].Template,
					Evidence:      model.RankingEvidenceSet{Facts: []model.RankingEvidenceItem{}, Inferences: []model.RankingEvidenceItem{}, Counterevidence: []model.RankingEvidenceItem{}, Missing: []string{}},
					Assessments:   []model.SQLWorkloadAssessment{},
					QueueEvidence: model.SQLWorkloadQueueEvidence{Status: "not_recorded", Evidence: []model.RankingEvidenceItem{}, Missing: []string{}},
					Missing:       []string{},
				}
			}
			var newCandidate *model.RankingCandidate
			if value, exists := newCandidates[key]; exists {
				copyValue := value
				newCandidate = &copyValue
			}
			items = append(
				items,
				buildEventSQLCurrentItem(
					template,
					ranks,
					newCandidate,
					query.Metric,
				),
			)
		}
	}

	items = filterEventSQLItems(items, query.Search)
	sortEventSQLItems(items, query.View, query.Metric, query.Direction)
	document.Total = len(items)
	if document.Total > 0 {
		document.TotalPages = (document.Total + query.PageSize - 1) / query.PageSize
	}
	start := (query.Page - 1) * query.PageSize
	if start < document.Total {
		end := min(start+query.PageSize, document.Total)
		document.Items = append(document.Items, items[start:end]...)
	}
	document.HasPrevious = query.Page > 1 && document.TotalPages > 0
	document.HasNext = query.Page < document.TotalPages
	return document, nil
}

func eventSQLQueryDocumentFrom(query eventSQLQuery) eventSQLQueryDocument {
	return eventSQLQueryDocument{
		View:      query.View,
		Search:    query.Search,
		Metric:    query.Metric,
		Direction: query.Direction,
		Page:      query.Page,
		PageSize:  query.PageSize,
	}
}

func buildEventSQLNewItem(
	candidate model.RankingCandidate,
	template model.SQLWorkloadTemplate,
) eventSQLItem {
	item := buildEventSQLBaseItem(template)
	item.Template = eventSQLSafeIdentity(candidate.Template)
	item.Rank = candidate.Rank
	item.InTopThree = candidate.InTopThree
	item.Tied = candidate.Tied
	item.TieGroup = candidate.TieGroup
	item.TieSize = candidate.TieSize
	item.CrossesTopThreeBoundary = candidate.CrossesTopThreeBoundary
	item.EvidenceLevel = candidate.EvidenceLevel
	item.Metric = candidate.Metric
	item.Dimensions = cloneSQLDimensions(candidate.Dimensions)
	if candidate.FirstAnomalyWindow != nil {
		value := *candidate.FirstAnomalyWindow
		item.FirstAnomalyWindow = &value
	}
	if candidate.BusyThreadSeconds != nil {
		value := *candidate.BusyThreadSeconds
		item.BusyThreadSeconds = &value
	}
	if candidate.BusyThreadSupport != nil {
		value := *candidate.BusyThreadSupport
		item.BusyThreadSupport = &value
	}
	if item.positiveIncrementEmpty() {
		for _, dimension := range candidate.Dimensions {
			if dimension.PositiveIncrement != nil {
				setEventSQLMetric(
					&item.PositiveIncrement,
					dimension.Metric,
					dimension.PositiveIncrement,
				)
			}
		}
	}
	if item.RowsExaminedDecomposition == nil {
		for _, dimension := range candidate.Dimensions {
			if dimension.Metric == model.RankingMetricRowsExamined &&
				dimension.RowsExaminedDecomposition != nil {
				value := *dimension.RowsExaminedDecomposition
				item.RowsExaminedDecomposition = &value
				break
			}
		}
	}
	item.Evidence = mergeEventSQLEvidence(item.Evidence, candidate.Evidence)
	item.Missing = mergeSQLStrings(item.Missing, candidate.Evidence.Missing)
	return item
}

func buildEventSQLCurrentItem(
	template model.SQLWorkloadTemplate,
	ranks []model.SQLWorkloadCurrentCandidate,
	newCandidate *model.RankingCandidate,
	metric string,
) eventSQLItem {
	item := buildEventSQLBaseItem(template)
	item.Metric = metric
	item.MetricRanks = make([]model.SQLWorkloadCurrentCandidate, 0, len(ranks))
	selected := -1
	for index, rank := range ranks {
		copyRank := rank
		copyRank.Template = eventSQLSafeIdentity(rank.Template)
		item.MetricRanks = append(item.MetricRanks, copyRank)
		if rank.Metric == metric && selected < 0 {
			selected = index
		}
	}
	if selected >= 0 {
		item.Template = item.MetricRanks[selected].Template
		applyEventSQLRank(&item, item.MetricRanks[selected])
	} else {
		item.Template = eventSQLSafeIdentity(template.Template)
		if len(item.MetricRanks) > 0 {
			item.EvidenceLevel = item.MetricRanks[0].EvidenceLevel
		}
	}
	if newCandidate != nil {
		newItem := buildEventSQLNewItem(*newCandidate, template)
		item.Dimensions = newItem.Dimensions
		item.RowsExaminedDecomposition = newItem.RowsExaminedDecomposition
		item.FirstAnomalyWindow = newItem.FirstAnomalyWindow
		item.BusyThreadSeconds = newItem.BusyThreadSeconds
		item.BusyThreadSupport = newItem.BusyThreadSupport
		item.Evidence = mergeEventSQLEvidence(item.Evidence, newItem.Evidence)
		item.Missing = mergeSQLStrings(item.Missing, newItem.Missing)
		if item.positiveIncrementEmpty() {
			item.PositiveIncrement = newItem.PositiveIncrement
		}
	}
	return item
}

func buildEventSQLBaseItem(template model.SQLWorkloadTemplate) eventSQLItem {
	item := eventSQLItem{
		Template:                  eventSQLSafeIdentity(template.Template),
		Current:                   template.Current,
		Baseline:                  template.Baseline,
		PositiveIncrement:         template.PositiveIncrement,
		Dimensions:                []model.RankingWorkloadDimension{},
		RowsExaminedDecomposition: cloneSQLDecomposition(template.RowsExaminedDecomposition),
		Evidence:                  cloneSQLEvidence(template.Evidence),
		Assessments:               cloneSQLAssessments(template.Assessments),
		QueueEvidence:             cloneSQLQueueEvidence(template.QueueEvidence),
		Source:                    cloneSQLSource(template.Source),
		Missing:                   cloneSQLStrings(template.Missing),
		MetricRanks:               []model.SQLWorkloadCurrentCandidate{},
	}
	if template.FirstAnomalyWindow != nil {
		value := *template.FirstAnomalyWindow
		item.FirstAnomalyWindow = &value
	}
	if template.BusyThreadSeconds != nil {
		value := *template.BusyThreadSeconds
		item.BusyThreadSeconds = &value
	}
	if template.BusyThreadSupport != nil {
		value := *template.BusyThreadSupport
		item.BusyThreadSupport = &value
	}
	return item
}

func applyEventSQLRank(
	item *eventSQLItem,
	rank model.SQLWorkloadCurrentCandidate,
) {
	item.Rank = rank.Rank
	item.InTopThree = rank.InTopThree
	item.Tied = rank.Tied
	item.TieGroup = rank.TieGroup
	item.TieSize = rank.TieSize
	item.CrossesTopThreeBoundary = rank.CrossesTopThreeBoundary
	item.EvidenceLevel = rank.EvidenceLevel
}

func filterEventSQLItems(items []eventSQLItem, search string) []eventSQLItem {
	tokens := strings.Fields(strings.ToLower(search))
	if len(tokens) == 0 {
		return items
	}
	filtered := make([]eventSQLItem, 0, len(items))
	for _, item := range items {
		haystack := eventSQLSearchText(item.Template)
		matches := true
		for _, token := range tokens {
			if !strings.Contains(haystack, token) {
				matches = false
				break
			}
		}
		if matches {
			filtered = append(filtered, item)
		}
	}
	return filtered
}

func eventSQLSearchText(identity model.RankingTemplateIdentity) string {
	parts := make([]string, 0, 3)
	if identity.Template != nil {
		parts = append(parts, *identity.Template)
	}
	if identity.Digest != nil {
		parts = append(parts, *identity.Digest)
	}
	if identity.AttributionTemplateID != nil {
		parts = append(parts, *identity.AttributionTemplateID)
	}
	return strings.ToLower(strings.Join(parts, " "))
}

func sortEventSQLItems(
	items []eventSQLItem,
	view string,
	metric string,
	direction string,
) {
	sort.SliceStable(items, func(i, j int) bool {
		left := items[i]
		right := items[j]
		if metric == eventSQLRankSort {
			if left.Rank != right.Rank {
				if direction == "asc" {
					return left.Rank < right.Rank
				}
				return left.Rank > right.Rank
			}
			return false
		}
		leftValue, leftOK := eventSQLSortValue(left, view, metric)
		rightValue, rightOK := eventSQLSortValue(right, view, metric)
		if leftOK != rightOK {
			return leftOK
		}
		if leftOK && leftValue != rightValue {
			if direction == "asc" {
				return leftValue < rightValue
			}
			return leftValue > rightValue
		}
		if left.Rank != right.Rank {
			if left.Rank == 0 {
				return false
			}
			if right.Rank == 0 {
				return true
			}
			return left.Rank < right.Rank
		}
		return eventSQLIdentityKey(left.Template) < eventSQLIdentityKey(right.Template)
	})
}

func eventSQLSortValue(
	item eventSQLItem,
	view string,
	metric string,
) (float64, bool) {
	metrics := item.Current
	if view == "new" {
		metrics = item.PositiveIncrement
	}
	value, ok := eventSQLMetricPointer(metrics, metric)
	if !ok || value == nil || math.IsNaN(*value) || math.IsInf(*value, 0) {
		return 0, false
	}
	return *value, true
}

func eventSQLMetricPointer(
	metrics model.SQLWorkloadMetrics,
	metric string,
) (*float64, bool) {
	switch metric {
	case model.RankingMetricCompletions:
		return metrics.CompletionFrequency, true
	case model.DiagnosisMetricAverageDurationMS:
		return metrics.AverageDurationMS, true
	case model.RankingMetricRowsExamined:
		return metrics.RowsExaminedPerSecond, true
	case "rows_examined_per_completion":
		return metrics.RowsExaminedPerCompletion, true
	case model.RankingMetricRowsSent:
		return metrics.RowsSentPerSecond, true
	case "rows_sent_per_completion":
		return metrics.RowsSentPerCompletion, true
	case model.RankingMetricRowsAffected:
		return metrics.RowsAffectedPerSecond, true
	case "rows_affected_per_completion":
		return metrics.RowsAffectedPerCompletion, true
	case model.RankingMetricSortRows:
		return metrics.SortRowsPerSecond, true
	case "sort_rows_per_completion":
		return metrics.SortRowsPerCompletion, true
	case model.RankingMetricTmpDisk:
		return metrics.TmpDiskTablesPerSecond, true
	case "tmp_disk_tables_per_completion":
		return metrics.TmpDiskTablesPerCompletion, true
	case model.RankingMetricNoIndex:
		return metrics.NoIndexUsedPerSecond, true
	case "no_index_used_per_completion":
		return metrics.NoIndexUsedPerCompletion, true
	case model.RankingMetricErrors:
		return metrics.ErrorsPerSecond, true
	case "errors_per_completion":
		return metrics.ErrorsPerCompletion, true
	default:
		return nil, false
	}
}

func setEventSQLMetric(
	target *model.SQLWorkloadMetrics,
	metric string,
	value *float64,
) {
	if value == nil {
		return
	}
	copied := *value
	switch metric {
	case model.RankingMetricCompletions:
		target.CompletionFrequency = &copied
	case model.RankingMetricRowsExamined:
		target.RowsExaminedPerSecond = &copied
	case model.RankingMetricRowsSent:
		target.RowsSentPerSecond = &copied
	case model.RankingMetricRowsAffected:
		target.RowsAffectedPerSecond = &copied
	case model.RankingMetricSortRows:
		target.SortRowsPerSecond = &copied
	case model.RankingMetricTmpDisk:
		target.TmpDiskTablesPerSecond = &copied
	case model.RankingMetricNoIndex:
		target.NoIndexUsedPerSecond = &copied
	case model.RankingMetricErrors:
		target.ErrorsPerSecond = &copied
	}
}

func (item eventSQLItem) positiveIncrementEmpty() bool {
	metrics := item.PositiveIncrement
	return metrics.CompletionFrequency == nil &&
		metrics.AverageDurationMS == nil &&
		metrics.RowsExaminedPerSecond == nil &&
		metrics.RowsExaminedPerCompletion == nil &&
		metrics.RowsSentPerSecond == nil &&
		metrics.RowsSentPerCompletion == nil &&
		metrics.RowsAffectedPerSecond == nil &&
		metrics.RowsAffectedPerCompletion == nil &&
		metrics.SortRowsPerSecond == nil &&
		metrics.SortRowsPerCompletion == nil &&
		metrics.TmpDiskTablesPerSecond == nil &&
		metrics.TmpDiskTablesPerCompletion == nil &&
		metrics.NoIndexUsedPerSecond == nil &&
		metrics.NoIndexUsedPerCompletion == nil &&
		metrics.ErrorsPerSecond == nil &&
		metrics.ErrorsPerCompletion == nil
}

func eventSQLSafeIdentity(
	value model.RankingTemplateIdentity,
) model.RankingTemplateIdentity {
	result := value
	if result.Database != nil {
		label, ok := privacy.SafeDatabaseLabel(*result.Database)
		if !ok || label != *result.Database {
			result.Database = nil
		}
	}
	if result.Digest != nil {
		digest, ok := privacy.NormalizeMySQLDigest(*result.Digest)
		if !ok || digest != *result.Digest {
			result.Digest = nil
		}
	}
	if result.Template != nil {
		text, status := privacy.SanitizeDigestText(*result.Template, 1_024)
		if status != model.DigestTemplateAvailable || text != *result.Template {
			result.Template = nil
			if result.TemplateStatus == "" ||
				result.TemplateStatus == model.DigestTemplateAvailable {
				result.TemplateStatus = model.DigestTemplateUnsafe
			}
		}
	}
	if result.AttributionTemplateID != nil &&
		!privacy.ValidTemplate(*result.AttributionTemplateID) {
		result.AttributionTemplateID = nil
	}
	return result
}

func eventSQLIdentityKey(identity model.RankingTemplateIdentity) string {
	if identity.Digest != nil {
		database := ""
		if identity.Database != nil {
			database = *identity.Database
		}
		return string(identity.Scope) + "\x00" + database + "\x00" + *identity.Digest
	}
	if identity.AttributionTemplateID != nil {
		return "attribution\x00" + *identity.AttributionTemplateID
	}
	return ""
}

func cloneSQLDimensions(
	values []model.RankingWorkloadDimension,
) []model.RankingWorkloadDimension {
	result := make([]model.RankingWorkloadDimension, 0, len(values))
	for _, value := range values {
		copyValue := value
		copyValue.BaselineRate = cloneSQLFloat(value.BaselineRate)
		copyValue.PositiveIncrement = cloneSQLFloat(value.PositiveIncrement)
		copyValue.PositiveIncrementShare = cloneSQLFloat(value.PositiveIncrementShare)
		if value.RowsExaminedDecomposition != nil {
			decomposition := *value.RowsExaminedDecomposition
			copyValue.RowsExaminedDecomposition = &decomposition
		}
		result = append(result, copyValue)
	}
	return result
}

func cloneSQLDecomposition(
	value *model.DigestRowsExaminedDecomposition,
) *model.DigestRowsExaminedDecomposition {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneSQLEvidence(value model.RankingEvidenceSet) model.RankingEvidenceSet {
	return model.RankingEvidenceSet{
		Facts:           cloneSQLRankingEvidence(value.Facts),
		Inferences:      cloneSQLRankingEvidence(value.Inferences),
		Counterevidence: cloneSQLRankingEvidence(value.Counterevidence),
		Missing:         cloneSQLStrings(value.Missing),
	}
}

func cloneSQLRankingEvidence(
	values []model.RankingEvidenceItem,
) []model.RankingEvidenceItem {
	result := make([]model.RankingEvidenceItem, 0, len(values))
	for _, value := range values {
		copyValue := value
		copyValue.Value = cloneSQLFloat(value.Value)
		result = append(result, copyValue)
	}
	return result
}

func mergeEventSQLEvidence(
	left model.RankingEvidenceSet,
	right model.RankingEvidenceSet,
) model.RankingEvidenceSet {
	return model.RankingEvidenceSet{
		Facts:           mergeSQLRankingEvidence(left.Facts, right.Facts),
		Inferences:      mergeSQLRankingEvidence(left.Inferences, right.Inferences),
		Counterevidence: mergeSQLRankingEvidence(left.Counterevidence, right.Counterevidence),
		Missing:         mergeSQLStrings(left.Missing, right.Missing),
	}
}

func mergeSQLRankingEvidence(
	left []model.RankingEvidenceItem,
	right []model.RankingEvidenceItem,
) []model.RankingEvidenceItem {
	type evidenceKey struct {
		code     string
		metric   string
		windowID string
		hasValue bool
		value    uint64
	}
	result := make([]model.RankingEvidenceItem, 0, len(left)+len(right))
	seen := make(map[evidenceKey]struct{}, len(left)+len(right))
	appendItems := func(values []model.RankingEvidenceItem) {
		for _, value := range values {
			key := evidenceKey{
				code:     value.Code,
				metric:   value.Metric,
				windowID: value.WindowID,
				hasValue: value.Value != nil,
			}
			if value.Value != nil {
				key.value = math.Float64bits(*value.Value)
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			copyValue := value
			copyValue.Value = cloneSQLFloat(value.Value)
			result = append(result, copyValue)
		}
	}
	appendItems(left)
	appendItems(right)
	return result
}

func cloneSQLAssessments(
	values []model.SQLWorkloadAssessment,
) []model.SQLWorkloadAssessment {
	result := make([]model.SQLWorkloadAssessment, 0, len(values))
	for _, value := range values {
		copyValue := value
		copyValue.Value = cloneSQLFloat(value.Value)
		copyValue.ReasonCodes = cloneSQLStrings(value.ReasonCodes)
		result = append(result, copyValue)
	}
	return result
}

func cloneSQLQueueEvidence(
	value model.SQLWorkloadQueueEvidence,
) model.SQLWorkloadQueueEvidence {
	result := value
	result.Evidence = cloneSQLRankingEvidence(value.Evidence)
	result.Missing = cloneSQLStrings(value.Missing)
	if result.Evidence == nil {
		result.Evidence = []model.RankingEvidenceItem{}
	}
	if result.Status == "" {
		result.Status = "not_recorded"
	}
	return result
}

func cloneSQLSource(
	value *model.SQLWorkloadSourceSummary,
) *model.SQLWorkloadSourceSummary {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneSQLFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneSQLStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return append([]string{}, values...)
}

func mergeSQLStrings(values ...[]string) []string {
	result := make([]string, 0)
	seen := make(map[string]struct{})
	for _, group := range values {
		for _, value := range group {
			if value == "" {
				continue
			}
			if _, ok := seen[value]; ok {
				continue
			}
			seen[value] = struct{}{}
			result = append(result, value)
		}
	}
	sort.Strings(result)
	return result
}
