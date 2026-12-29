package active

import (
	"fmt"
	"sort"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

const RecentSchemaVersion = "loadmon.recent.v1"

type RecentDocument struct {
	SchemaVersion string            `json:"schema_version"`
	GeneratedAt   time.Time         `json:"generated_at"`
	Instance      Instance          `json:"instance"`
	SnapshotAt    *time.Time        `json:"snapshot_at,omitempty"`
	State         State             `json:"state"`
	Freshness     Freshness         `json:"freshness"`
	Disconnected  bool              `json:"disconnected"`
	StaleReason   string            `json:"stale_reason,omitempty"`
	Statements    []RecentStatement `json:"statements"`
}

type RecentStatement struct {
	ExecutionID string            `json:"execution_id"`
	ThreadID    uint64            `json:"thread_id"`
	EventID     uint64            `json:"event_id"`
	EndEventID  *uint64           `json:"end_event_id,omitempty"`
	TemplateID  string            `json:"template_id"`
	Scope       model.SourceScope `json:"scope"`
	ElapsedNS   *int64            `json:"elapsed_ns,omitempty"`
	SQLText     *string           `json:"sql_text,omitempty"`
	SQLStatus   string            `json:"sql_status"`
	WaitState   string            `json:"wait_state"`
	LockWaitNS  *uint64           `json:"lock_wait_ns,omitempty"`
	ObservedAt  time.Time         `json:"observed_at"`
	FirstSeenAt time.Time         `json:"first_seen_at"`
	Sources     []Source          `json:"sources"`
}

func BuildRecent(query Query) RecentDocument {
	document := RecentDocument{
		SchemaVersion: RecentSchemaVersion,
		GeneratedAt:   query.Now.UTC(),
		Instance:      query.Instance,
		State:         StateUnavailable,
		Freshness:     FreshnessUnavailable,
		Statements:    []RecentStatement{},
	}
	document.Disconnected, document.StaleReason = connectionState(query)
	byKey := make(map[string]*RecentStatement)
	order := []string{}
	var latestAt *time.Time
	collectorThreads := make(map[uint64]struct{})
	for _, row := range query.Observations {
		if row.Observations == nil || row.Observations.Attribution == nil {
			continue
		}
		for _, thread := range row.Observations.Attribution.Activity.Threads {
			if thread.Collector {
				collectorThreads[thread.ThreadID] = struct{}{}
			}
		}
	}
	for _, row := range query.Observations {
		if row.Observations == nil {
			continue
		}
		if latestAt == nil || row.CollectedAt.After(*latestAt) {
			value := row.CollectedAt.UTC()
			latestAt = &value
		}
		digestByID := digestTemplates(row)
		if row.Observations.Source != nil {
			for _, observation := range row.Observations.Source.Observations {
				if _, collector := collectorThreads[observation.ThreadID]; collector {
					continue
				}
				if observation.EndEventID == nil {
					continue
				}
				key := fmt.Sprintf("%d:%d:%d", observation.ThreadID, observation.EventID, *observation.EndEventID)
				if _, exists := byKey[key]; !exists {
					order = append(order, key)
					byKey[key] = &RecentStatement{
						ExecutionID: "hist:" + key,
						ThreadID:    observation.ThreadID,
						EventID:     observation.EventID,
						EndEventID:  cloneUint64(observation.EndEventID),
						TemplateID:  safeTemplate(observation.TemplateID),
						Scope:       observation.Scope,
						ObservedAt:  row.CollectedAt.UTC(),
						FirstSeenAt: row.CollectedAt.UTC(),
						Sources:     []Source{},
					}
				}
				statement := byKey[key]
				if row.CollectedAt.Before(statement.FirstSeenAt) {
					statement.FirstSeenAt = row.CollectedAt.UTC()
				}
				if row.CollectedAt.After(statement.ObservedAt) {
					statement.ObservedAt = row.CollectedAt.UTC()
				}
				if observation.ElapsedNS != nil && *observation.ElapsedNS >= 0 {
					value := *observation.ElapsedNS
					statement.ElapsedNS = &value
				}
				text, status := safeDigestText(observation)
				if text == nil && observation.DigestText != nil {
					text, status = safeDigestEntryText(observation.DigestText, observation.DigestStatus)
				}
				if text == nil {
					if entry, ok := digestByID[digestID(observation.TemplateID)]; ok {
						text = entry.Text
						status = entry.Status
					}
				}
				if text != nil {
					statement.SQLText = text
					statement.SQLStatus = string(model.DigestTemplateAvailable)
				} else if statement.SQLStatus == "" || statement.SQLStatus == string(model.DigestTemplateMissing) {
					statement.SQLStatus = status
				}
				if len(statement.Sources) == 0 {
					scope, sources := normalizeSources([]Source{safeSourceFromObservation(observation)})
					statement.Scope = scope
					statement.Sources = sources
				}
			}
		}
		if row.Observations.Attribution != nil {
			for _, thread := range row.Observations.Attribution.Activity.Threads {
				if thread.Collector {
					continue
				}
				if _, collector := collectorThreads[thread.ThreadID]; collector {
					continue
				}
				for _, hist := range thread.History {
					if hist.EndEventID == nil {
						continue
					}
					key := fmt.Sprintf("%d:%d:%d", thread.ThreadID, hist.EventID, *hist.EndEventID)
					if _, exists := byKey[key]; !exists {
						order = append(order, key)
						byKey[key] = &RecentStatement{
							ExecutionID: "hist:" + key,
							ThreadID:    thread.ThreadID,
							EventID:     hist.EventID,
							EndEventID:  cloneUint64(hist.EndEventID),
							TemplateID:  safeTemplate(hist.TemplateID),
							Scope:       model.SourceScopeUnknown,
							ObservedAt:  row.CollectedAt.UTC(),
							FirstSeenAt: row.CollectedAt.UTC(),
							Sources:     []Source{},
						}
					}
					statement := byKey[key]
					if row.CollectedAt.Before(statement.FirstSeenAt) {
						statement.FirstSeenAt = row.CollectedAt.UTC()
					}
					if row.CollectedAt.After(statement.ObservedAt) {
						statement.ObservedAt = row.CollectedAt.UTC()
					}
					if hist.ElapsedNS != nil && *hist.ElapsedNS >= 0 && statement.ElapsedNS == nil {
						value := *hist.ElapsedNS
						statement.ElapsedNS = &value
					}
					if hist.LockWaitNS != nil {
						statement.LockWaitNS = cloneUint64(hist.LockWaitNS)
					}
					if statement.SQLStatus == "" {
						statement.SQLStatus = string(model.DigestTemplateMissing)
					}
				}
			}
		}
	}
	for _, key := range order {
		statement := *byKey[key]
		if statement.SQLStatus == "" {
			statement.SQLStatus = string(model.DigestTemplateMissing)
		}
		if statement.WaitState == "" {
			statement.WaitState = model.WaitStateNotWaiting
		}
		if len(statement.Sources) == 0 {
			_, sources := normalizeSources(nil)
			statement.Sources = sources
			statement.Scope = model.SourceScopeUnknown
		}
		document.Statements = append(document.Statements, statement)
	}
	sort.SliceStable(document.Statements, func(i, j int) bool {
		left, right := document.Statements[i], document.Statements[j]
		if !left.FirstSeenAt.Equal(right.FirstSeenAt) {
			return left.FirstSeenAt.After(right.FirstSeenAt)
		}
		if left.ThreadID != right.ThreadID {
			return left.ThreadID < right.ThreadID
		}
		return left.EventID > right.EventID
	})
	document.SnapshotAt = latestAt
	if latestAt != nil && !query.Now.IsZero() && query.Now.UTC().Sub(*latestAt) >= StaleAfter {
		document.Freshness = FreshnessStale
		document.State = StateStale
		if document.StaleReason == "" {
			document.StaleReason = "snapshot_stale"
		}
	} else if document.Disconnected {
		document.Freshness = FreshnessStale
		document.State = StateStale
	} else if latestAt != nil {
		document.Freshness = FreshnessFresh
		if len(document.Statements) > 0 {
			document.State = StateActive
		} else {
			document.State = StateEmpty
		}
	}
	return document
}

type digestTemplateValue struct {
	Text   *string
	Status string
}

func digestTemplates(row Observation) map[string]digestTemplateValue {
	output := make(map[string]digestTemplateValue)
	if row.Observations == nil || row.Observations.Digest == nil {
		return output
	}
	for _, entry := range row.Observations.Digest.Entries {
		if entry.Digest == nil {
			continue
		}
		digest, ok := privacy.NormalizeMySQLDigest(*entry.Digest)
		if !ok {
			continue
		}
		text, status := safeDigestEntryText(entry.Template, entry.TemplateStatus)
		output[digest] = digestTemplateValue{Text: text, Status: status}
	}
	return output
}

func safeDigestEntryText(text *string, status model.DigestTemplateStatus) (*string, string) {
	observation := model.SourceObservation{DigestText: text, DigestStatus: status}
	return safeDigestText(observation)
}

func digestID(templateID string) string {
	if len(templateID) > len("mysql-digest:") && templateID[:len("mysql-digest:")] == "mysql-digest:" {
		if digest, ok := privacy.NormalizeMySQLDigest(templateID[len("mysql-digest:"):]); ok {
			return digest
		}
	}
	return ""
}

func safeSourceFromObservation(observation model.SourceObservation) Source {
	sanitized := sanitizeSourceObservation(observation)
	identity := sanitized.Source
	scope := sanitized.Scope
	switch scope {
	case model.SourceScopeTargetDatabase, model.SourceScopeOtherDatabase, model.SourceScopeUnknown:
	default:
		scope = model.SourceScopeUnknown
	}
	if identity.Kind == model.SourceKindUnknown {
		reason := string(identity.Reason)
		if reason == "" {
			reason = string(model.SourceReasonUnsupported)
		}
		return Source{Kind: model.SourceKindUnknown, Apps: []string{}, Scope: scope, UnknownReasons: []string{reason}}
	}
	apps := []string{}
	if identity.App != nil {
		apps = append(apps, *identity.App)
	}
	return Source{Kind: identity.Kind, Apps: apps, Method: cloneString(identity.Method), Route: cloneString(identity.Route), Task: cloneString(identity.Task), Scope: scope}
}
