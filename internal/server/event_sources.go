package server

import (
	"errors"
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
	eventSourcesSchemaVersion  = "loadmon.event_sources.v1"
	eventSourcesDefaultPage    = 1
	eventSourcesDefaultSize    = 10
	eventSourcesMaxPageSize    = 50
	eventSourcesMaxSearchRunes = 128
)

var (
	errEventSourcesTemplateNotFound = errors.New("event sources template not found")
	errEventSourcesEventUnavailable = errors.New("event sources event unavailable")
)

type eventSourcesQuery struct {
	Template   string
	Search     string
	Scope      model.SourceScope
	Page       int
	PageSize   int
	InstanceID string
}

type eventSourcesDocument struct {
	SchemaVersion    string                       `json:"schema_version"`
	GeneratedAt      string                       `json:"generated_at"`
	Confirmed        bool                         `json:"confirmed"`
	EventID          string                       `json:"event_id"`
	InstanceID       string                       `json:"instance_id"`
	TemplateID       string                       `json:"template_id"`
	Query            eventSourcesQueryDocument    `json:"query"`
	ObservationState model.SourceObservationState `json:"observation_state"`
	Quality          model.SourceQuality          `json:"quality"`
	Coverage         *model.SourceCoverageReport  `json:"coverage,omitempty"`
	Missing          []string                     `json:"missing"`
	Total            int                          `json:"total"`
	Page             int                          `json:"page"`
	PageSize         int                          `json:"page_size"`
	TotalPages       int                          `json:"total_pages"`
	HasPrevious      bool                         `json:"has_previous"`
	HasNext          bool                         `json:"has_next"`
	Items            []model.SourceGroupReport    `json:"items"`
}

type eventSourcesQueryDocument struct {
	Template string            `json:"template"`
	Search   string            `json:"search"`
	Scope    model.SourceScope `json:"scope"`
	Page     int               `json:"page"`
	PageSize int               `json:"page_size"`
}

var allowedEventSourcesQueryKeys = map[string]struct{}{
	"instance_id": {},
	"template":    {},
	"search":      {},
	"scope":       {},
	"page":        {},
	"page_size":   {},
}

func (s *Server) handleEventSources(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticateRequest(r); !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{
			"error": "unauthenticated",
		})
		return
	}
	query, err := eventSourcesQueryFromRequest(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid_query",
		})
		return
	}
	event, ok := s.loadScopedEvent(w, r, query.InstanceID)
	if !ok {
		return
	}
	document, err := buildEventSourcesDocument(
		event,
		query,
		s.config.Now().UTC(),
	)
	switch {
	case err == nil:
	case errors.Is(err, errEventSourcesTemplateNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "template_not_found",
		})
		return
	case errors.Is(err, errEventSourcesEventUnavailable):
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "event_not_found",
		})
		return
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "internal_error",
		})
		return
	}
	writeJSON(w, http.StatusOK, document)
}

func eventSourcesQueryFromRequest(
	r *http.Request,
) (eventSourcesQuery, error) {
	values := r.URL.Query()
	for key, list := range values {
		if _, ok := allowedEventSourcesQueryKeys[key]; !ok ||
			len(list) != 1 {
			return eventSourcesQuery{}, errors.New("invalid query key")
		}
	}
	query := eventSourcesQuery{
		Template:   strings.TrimSpace(values.Get("template")),
		Search:     strings.TrimSpace(values.Get("search")),
		Scope:      model.SourceScope(strings.TrimSpace(values.Get("scope"))),
		Page:       eventSourcesDefaultPage,
		PageSize:   eventSourcesDefaultSize,
		InstanceID: strings.TrimSpace(values.Get("instance_id")),
	}
	if !validEventSourceTemplate(query.Template) {
		return eventSourcesQuery{}, errors.New("invalid template")
	}
	switch query.Scope {
	case "", model.SourceScopeTargetDatabase,
		model.SourceScopeOtherDatabase,
		model.SourceScopeUnknown:
	default:
		return eventSourcesQuery{}, errors.New("invalid scope")
	}
	if utf8.RuneCountInString(query.Search) > eventSourcesMaxSearchRunes ||
		strings.IndexFunc(query.Search, unicode.IsControl) >= 0 {
		return eventSourcesQuery{}, errors.New("invalid search")
	}
	if len(query.InstanceID) > 256 {
		return eventSourcesQuery{}, errors.New("invalid instance")
	}
	if raw := values.Get("page"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > 1_000_000 {
			return eventSourcesQuery{}, errors.New("invalid page")
		}
		query.Page = value
	}
	if raw := values.Get("page_size"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > eventSourcesMaxPageSize {
			return eventSourcesQuery{}, errors.New("invalid page size")
		}
		query.PageSize = value
	}
	return query, nil
}

func validEventSourceTemplate(value string) bool {
	if !privacy.ValidTemplate(value) {
		return false
	}
	return strings.HasPrefix(value, "mysql-digest:") ||
		strings.HasPrefix(value, "active-event:")
}

func buildEventSourcesDocument(
	event scopedEvent,
	query eventSourcesQuery,
	generatedAt time.Time,
) (eventSourcesDocument, error) {
	record := event.record
	if !record.Confirmed || record.Event == nil {
		return eventSourcesDocument{}, errEventSourcesEventUnavailable
	}
	sourceEvent := record.Event
	document := eventSourcesDocument{
		SchemaVersion: eventSourcesSchemaVersion,
		GeneratedAt:   generatedAt.UTC().Format(time.RFC3339Nano),
		Confirmed:     true,
		EventID:       sourceEvent.ID,
		InstanceID:    event.instanceID,
		TemplateID:    query.Template,
		Query: eventSourcesQueryDocument{
			Template: query.Template,
			Search:   query.Search,
			Scope:    query.Scope,
			Page:     query.Page,
			PageSize: query.PageSize,
		},
		ObservationState: model.SourceObservationStateEvidenceUnavailable,
		Quality: model.SourceQuality{
			Status:  model.QualityUnavailable,
			Flags:   []string{model.SourceFlagEvidenceUnavailable},
			Missing: []string{},
		},
		Missing:  []string{},
		Page:     query.Page,
		PageSize: query.PageSize,
		Items:    []model.SourceGroupReport{},
	}
	snapshot := sourceEvent.History.SQLWorkload
	if snapshot.SchemaVersion == "" ||
		!eventSQLWorkloadContainsTemplate(snapshot, query.Template) {
		return eventSourcesDocument{}, errEventSourcesTemplateNotFound
	}
	sources := sourceEvent.History.Sources
	if sources == nil {
		return document, nil
	}
	if sources.InstanceID != "" && sources.InstanceID != event.instanceID {
		return eventSourcesDocument{}, errors.New(
			"event source report instance mismatch",
		)
	}
	document.ObservationState = sources.ObservationState
	if document.ObservationState == "" {
		document.ObservationState =
			model.SourceObservationStateEvidenceUnavailable
	}
	document.Quality = cloneEventSourceQuality(sources.Quality)
	coverage := sources.Coverage
	document.Coverage = &coverage
	document.Missing = cloneSQLStrings(sources.Quality.Missing)

	groups := make([]model.SourceGroupReport, 0)
	for _, template := range sources.Templates {
		if template.TemplateID != query.Template {
			continue
		}
		for _, group := range template.Sources {
			safe := sanitizeEventSourceGroup(group)
			if query.Scope != "" && safe.Scope != query.Scope {
				continue
			}
			groups = append(groups, safe)
		}
	}
	groups = filterEventSourceGroups(groups, query.Search)
	sortEventSourceGroups(groups)
	document.Total = len(groups)
	if document.Total > 0 {
		document.TotalPages =
			(document.Total + query.PageSize - 1) / query.PageSize
	}
	start := (query.Page - 1) * query.PageSize
	if start < document.Total {
		end := min(start+query.PageSize, document.Total)
		document.Items = append(document.Items, groups[start:end]...)
	}
	document.HasPrevious = query.Page > 1 && document.TotalPages > 0
	document.HasNext = query.Page < document.TotalPages
	return document, nil
}

func eventSQLWorkloadContainsTemplate(
	snapshot model.SQLWorkloadSnapshot,
	template string,
) bool {
	match := func(identity model.RankingTemplateIdentity) bool {
		return eventSQLWorkloadTemplateID(identity) == template
	}
	for _, item := range snapshot.Templates {
		if match(item.Template) {
			return true
		}
	}
	for _, item := range snapshot.UnavailableTemplates {
		if match(item.Template) {
			return true
		}
	}
	for _, item := range snapshot.Current {
		if match(item.Template) {
			return true
		}
	}
	for _, item := range snapshot.NewWork {
		if match(item.Template) {
			return true
		}
	}
	return false
}

func eventSQLWorkloadTemplateID(
	identity model.RankingTemplateIdentity,
) string {
	if identity.Digest != nil {
		digest, ok := privacy.NormalizeMySQLDigest(*identity.Digest)
		if ok {
			return "mysql-digest:" + digest
		}
	}
	if identity.AttributionTemplateID != nil &&
		validEventSourceTemplate(*identity.AttributionTemplateID) {
		return *identity.AttributionTemplateID
	}
	return ""
}

func cloneEventSourceQuality(value model.SourceQuality) model.SourceQuality {
	return model.SourceQuality{
		Status:  value.Status,
		Flags:   cloneSQLStrings(value.Flags),
		Missing: cloneSQLStrings(value.Missing),
		GapNS:   cloneEventSourceInt64(value.GapNS),
	}
}

func sanitizeEventSourceGroup(
	group model.SourceGroupReport,
) model.SourceGroupReport {
	scope := safeEventSourceScope(group.Scope)
	if group.Kind == model.SourceKindUnknown {
		return sanitizeEventSourceUnknownGroup(group, scope)
	}
	identity := model.SourceIdentity{
		Kind:   group.Kind,
		Method: cloneEventSourceString(group.Method),
		Route:  cloneEventSourceString(group.Route),
		Task:   cloneEventSourceString(group.Task),
	}
	if !privacy.ValidSourceIdentity(identity) {
		return eventSourceUnknownGroup(
			scope,
			group.ObservedSamples,
			model.SourceReasonUnsafeValue,
		)
	}
	apps := make([]string, 0, len(group.Apps))
	seenApps := make(map[string]struct{}, len(group.Apps))
	for _, app := range group.Apps {
		value := app
		candidate := identity
		candidate.App = &value
		if !privacy.ValidSourceIdentity(candidate) {
			continue
		}
		if _, exists := seenApps[app]; exists {
			continue
		}
		seenApps[app] = struct{}{}
		apps = append(apps, app)
	}
	sort.Strings(apps)
	return model.SourceGroupReport{
		Kind:            identity.Kind,
		Scope:           scope,
		Apps:            apps,
		Method:          identity.Method,
		Route:           identity.Route,
		Task:            identity.Task,
		ObservedSamples: group.ObservedSamples,
	}
}

func sanitizeEventSourceUnknownGroup(
	group model.SourceGroupReport,
	scope model.SourceScope,
) model.SourceGroupReport {
	result := model.SourceGroupReport{
		Kind:            model.SourceKindUnknown,
		Scope:           scope,
		Apps:            []string{},
		ObservedSamples: group.ObservedSamples,
	}
	if group.ObservedSamples == 0 {
		return result
	}
	remaining := group.ObservedSamples
	counts := make(map[model.SourceReason]uint64)
	for _, item := range group.UnknownReasons {
		if remaining == 0 {
			break
		}
		count := item.ObservedSamples
		if count > remaining {
			count = remaining
		}
		if count == 0 {
			continue
		}
		candidate := model.SourceIdentity{
			Kind:   model.SourceKindUnknown,
			Reason: item.Reason,
		}
		if !privacy.ValidSourceIdentity(candidate) {
			counts[model.SourceReasonUnsafeValue] += count
		} else {
			counts[item.Reason] += count
		}
		remaining -= count
	}
	if remaining > 0 {
		counts[model.SourceReasonUnsafeValue] += remaining
	}
	reasons := make([]model.SourceReason, 0, len(counts))
	for reason := range counts {
		reasons = append(reasons, reason)
	}
	sort.Slice(reasons, func(i, j int) bool {
		return reasons[i] < reasons[j]
	})
	result.UnknownReasons = make(
		[]model.SourceUnknownReasonCount,
		0,
		len(reasons),
	)
	for _, reason := range reasons {
		result.UnknownReasons = append(
			result.UnknownReasons,
			model.SourceUnknownReasonCount{
				Reason:          reason,
				ObservedSamples: counts[reason],
			},
		)
	}
	return result
}

func eventSourceUnknownGroup(
	scope model.SourceScope,
	observed uint64,
	reason model.SourceReason,
) model.SourceGroupReport {
	result := model.SourceGroupReport{
		Kind:            model.SourceKindUnknown,
		Scope:           scope,
		Apps:            []string{},
		ObservedSamples: observed,
	}
	if observed > 0 {
		result.UnknownReasons = []model.SourceUnknownReasonCount{{
			Reason:          reason,
			ObservedSamples: observed,
		}}
	}
	return result
}

func safeEventSourceScope(value model.SourceScope) model.SourceScope {
	switch value {
	case model.SourceScopeTargetDatabase,
		model.SourceScopeOtherDatabase,
		model.SourceScopeUnknown:
		return value
	default:
		return model.SourceScopeUnknown
	}
}

func filterEventSourceGroups(
	groups []model.SourceGroupReport,
	search string,
) []model.SourceGroupReport {
	tokens := strings.Fields(strings.ToLower(search))
	if len(tokens) == 0 {
		return groups
	}
	filtered := make([]model.SourceGroupReport, 0, len(groups))
	for _, group := range groups {
		haystack := eventSourceGroupSearchText(group)
		matches := true
		for _, token := range tokens {
			if !strings.Contains(haystack, token) {
				matches = false
				break
			}
		}
		if matches {
			filtered = append(filtered, group)
		}
	}
	return filtered
}

func eventSourceGroupSearchText(group model.SourceGroupReport) string {
	parts := []string{string(group.Kind), string(group.Scope)}
	parts = append(parts, group.Apps...)
	if group.Method != nil {
		parts = append(parts, *group.Method)
	}
	if group.Route != nil {
		parts = append(parts, *group.Route)
	}
	if group.Task != nil {
		parts = append(parts, *group.Task)
	}
	for _, reason := range group.UnknownReasons {
		parts = append(parts, string(reason.Reason))
	}
	return strings.ToLower(strings.Join(parts, " "))
}

func sortEventSourceGroups(groups []model.SourceGroupReport) {
	sort.SliceStable(groups, func(i, j int) bool {
		left := groups[i]
		right := groups[j]
		if left.Kind != right.Kind {
			return eventSourceKindOrder(left.Kind) <
				eventSourceKindOrder(right.Kind)
		}
		if left.Scope != right.Scope {
			return eventSourceScopeOrder(left.Scope) <
				eventSourceScopeOrder(right.Scope)
		}
		if value, different := compareOptionalSQLString(
			left.Method,
			right.Method,
		); different {
			return value < 0
		}
		if value, different := compareOptionalSQLString(
			left.Route,
			right.Route,
		); different {
			return value < 0
		}
		if value, different := compareOptionalSQLString(
			left.Task,
			right.Task,
		); different {
			return value < 0
		}
		return eventSourceReasonKey(left.UnknownReasons) <
			eventSourceReasonKey(right.UnknownReasons)
	})
}

func eventSourceKindOrder(value model.SourceKind) int {
	switch value {
	case model.SourceKindHTTP:
		return 0
	case model.SourceKindTask:
		return 1
	default:
		return 2
	}
}

func eventSourceScopeOrder(value model.SourceScope) int {
	switch value {
	case model.SourceScopeTargetDatabase:
		return 0
	case model.SourceScopeOtherDatabase:
		return 1
	default:
		return 2
	}
}

func compareOptionalSQLString(left, right *string) (int, bool) {
	if left == nil || right == nil {
		if left == nil && right == nil {
			return 0, false
		}
		if left == nil {
			return -1, true
		}
		return 1, true
	}
	return strings.Compare(*left, *right), *left != *right
}

func eventSourceReasonKey(
	values []model.SourceUnknownReasonCount,
) string {
	if len(values) == 0 {
		return ""
	}
	parts := make([]string, 0, len(values))
	for _, value := range values {
		parts = append(parts, string(value.Reason))
	}
	return strings.Join(parts, "\x00")
}

func cloneEventSourceString(value *string) *string {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func cloneEventSourceInt64(value *int64) *int64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
