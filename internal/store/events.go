package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

type EventFilter struct {
	InstanceID string
	State      string
	Limit      int
	Offset     int
}

type EventList struct {
	Events       []lifecycle.EventSummary      `json:"events"`
	Observations []lifecycle.ObservationRecord `json:"observations"`
	TotalEvents  int                           `json:"total_events"`
	ActiveEvents int                           `json:"active_events"`
}

type EventRecord struct {
	Confirmed   bool                         `json:"confirmed"`
	Event       *lifecycle.Event             `json:"event,omitempty"`
	Observation *lifecycle.ObservationRecord `json:"observation,omitempty"`
	Current     lifecycle.CurrentState       `json:"current"`
}

func (s *Store) ListEvents(
	ctx context.Context,
	filter EventFilter,
) (EventList, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT summary_json
		 FROM events
		 WHERE (? = '' OR instance_id = ?)
		   AND (? = '' OR state = ?)
		 ORDER BY CASE state WHEN 'active' THEN 0 ELSE 1 END,
		          started_at DESC,
		          id
		 LIMIT ? OFFSET ?`,
		filter.InstanceID,
		filter.InstanceID,
		filter.State,
		filter.State,
		limit,
		offset,
	)
	if err != nil {
		return EventList{}, err
	}
	result := EventList{
		Events:       []lifecycle.EventSummary{},
		Observations: []lifecycle.ObservationRecord{},
	}
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			_ = rows.Close()
			return EventList{}, err
		}
		var summary lifecycle.EventSummary
		if err := json.Unmarshal([]byte(encoded), &summary); err != nil {
			_ = rows.Close()
			return EventList{}, fmt.Errorf("decode event summary: %w", err)
		}
		result.Events = append(result.Events, summary)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return EventList{}, err
	}
	if err := rows.Close(); err != nil {
		return EventList{}, err
	}
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*)
		 FROM events
		 WHERE (? = '' OR instance_id = ?)
		   AND (? = '' OR state = ?)`,
		filter.InstanceID,
		filter.InstanceID,
		filter.State,
		filter.State,
	).Scan(&result.TotalEvents); err != nil {
		return EventList{}, err
	}
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*)
		 FROM events
		 WHERE state = ?
		   AND (? = '' OR instance_id = ?)`,
		lifecycleActiveState(),
		filter.InstanceID,
		filter.InstanceID,
	).Scan(&result.ActiveEvents); err != nil {
		return EventList{}, err
	}

	sceneRows, err := s.db.QueryContext(
		ctx,
		`SELECT data_json
		 FROM event_scenes
		 WHERE (? = '' OR instance_id = ?)
		 ORDER BY triggered_at DESC, observation_id
		 LIMIT ?`,
		filter.InstanceID,
		filter.InstanceID,
		limit,
	)
	if err != nil {
		return EventList{}, err
	}
	defer sceneRows.Close()
	for sceneRows.Next() {
		var encoded string
		if err := sceneRows.Scan(&encoded); err != nil {
			return EventList{}, err
		}
		var observation lifecycle.ObservationRecord
		if err := json.Unmarshal([]byte(encoded), &observation); err != nil {
			return EventList{}, fmt.Errorf("decode event scene: %w", err)
		}
		result.Observations = append(result.Observations, observation)
	}
	if err := sceneRows.Err(); err != nil {
		return EventList{}, err
	}
	return result, nil
}

func (s *Store) EventByID(
	ctx context.Context,
	id string,
) (EventRecord, error) {
	if strings.TrimSpace(id) == "" {
		return EventRecord{}, ErrNotFound
	}
	var instanceID string
	var encoded string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT instance_id, detail_json FROM events WHERE id = ?`,
		id,
	).Scan(&instanceID, &encoded)
	if err == nil {
		var event lifecycle.Event
		if decodeErr := json.Unmarshal([]byte(encoded), &event); decodeErr != nil {
			return EventRecord{}, fmt.Errorf("decode event: %w", decodeErr)
		}
		current, currentErr := s.CurrentState(ctx, instanceID)
		if currentErr != nil {
			return EventRecord{}, currentErr
		}
		return EventRecord{
			Confirmed: true,
			Event:     &event,
			Current:   current,
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return EventRecord{}, err
	}

	var eventID sql.NullString
	err = s.db.QueryRowContext(
		ctx,
		`SELECT instance_id, event_id, data_json
		 FROM event_scenes
		 WHERE observation_id = ? OR scene_id = ?
		 ORDER BY triggered_at DESC
		 LIMIT 1`,
		id,
		id,
	).Scan(&instanceID, &eventID, &encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return EventRecord{}, ErrNotFound
	}
	if err != nil {
		return EventRecord{}, err
	}
	if eventID.Valid && eventID.String != "" {
		return s.EventByID(ctx, eventID.String)
	}
	var observation lifecycle.ObservationRecord
	if err := json.Unmarshal([]byte(encoded), &observation); err != nil {
		return EventRecord{}, fmt.Errorf("decode event observation: %w", err)
	}
	current, err := s.CurrentState(ctx, instanceID)
	if err != nil {
		return EventRecord{}, err
	}
	return EventRecord{
		Confirmed:   false,
		Observation: &observation,
		Current:     current,
	}, nil
}

func (s *Store) CurrentState(
	ctx context.Context,
	instanceID string,
) (lifecycle.CurrentState, error) {
	return currentState(ctx, s.db, instanceID)
}

func currentState(
	ctx context.Context,
	queryer storeQueryer,
	instanceID string,
) (lifecycle.CurrentState, error) {
	var encoded string
	err := queryer.QueryRowContext(
		ctx,
		`SELECT current_json
		 FROM lifecycle_states
		 WHERE instance_id = ?`,
		instanceID,
	).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return lifecycle.CurrentState{}, ErrNotFound
	}
	if err != nil {
		return lifecycle.CurrentState{}, err
	}
	var current lifecycle.CurrentState
	if err := json.Unmarshal([]byte(encoded), &current); err != nil {
		return lifecycle.CurrentState{}, fmt.Errorf("decode lifecycle state: %w", err)
	}
	return current, nil
}

func (s *Store) ListNotificationIntents(
	ctx context.Context,
	eventID string,
) ([]lifecycle.NotificationIntent, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT event_id, instance_id, kind, observed_at
		 FROM event_notification_intents
		 WHERE (? = '' OR event_id = ?)
		 ORDER BY observed_at, event_id, kind`,
		eventID,
		eventID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	intents := []lifecycle.NotificationIntent{}
	for rows.Next() {
		var intent lifecycle.NotificationIntent
		var observedAt int64
		if err := rows.Scan(
			&intent.EventID,
			&intent.InstanceID,
			&intent.Kind,
			&observedAt,
		); err != nil {
			return nil, err
		}
		intent.ObservedAt = time.Unix(0, observedAt).UTC()
		intents = append(intents, intent)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return intents, nil
}

func rebuildLifecycleTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	receivedAt time.Time,
) error {
	previous, err := previousEventsTx(ctx, tx, instanceID)
	if err != nil {
		return err
	}
	batches, err := lifecycleBatchesTx(ctx, tx, instanceID)
	if err != nil {
		return err
	}
	rawStart := receivedAt.UTC()
	if len(batches) > 0 {
		rawStart = batches[0].CollectedAt.UTC()
	}
	result, err := lifecycle.Build(lifecycle.Input{
		InstanceID:             instanceID,
		TargetDatabase:         targetDatabase,
		Batches:                batches,
		PreviousEvents:         previous,
		NotificationReceivedAt: receivedAt,
	})
	if err != nil {
		return err
	}
	anchoredEvents := map[string]lifecycle.Event{}
	for _, event := range result.Events {
		prior := previousEventByID(previous, event.ID)
		if prior != nil && prior.StartedAt.UTC().Before(rawStart) {
			anchoredEvents[event.ID] = event
		}
	}
	if len(anchoredEvents) > 0 {
		filterAnchoredLifecycleResult(&result, anchoredEvents)
	}
	keepEvents := make(map[string]bool, len(result.Events))
	for index := range result.Events {
		keepEvents[result.Events[index].ID] = true
	}
	preserved := make(map[string]bool)
	preservedIDs := []string{}
	for _, prior := range previous {
		if prior.StartedAt.UTC().Before(rawStart) && !keepEvents[prior.ID] {
			preserved[prior.ID] = true
			preservedIDs = append(preservedIDs, prior.ID)
		}
	}
	var preservedActiveID *string
	var preservedLatestID *string
	var preservedLatestStart time.Time
	for _, prior := range previous {
		if !preserved[prior.ID] {
			continue
		}
		if prior.State == model.BaselineEventActive {
			value := prior.ID
			preservedActiveID = &value
		}
		if preservedLatestID == nil ||
			!prior.StartedAt.Before(preservedLatestStart) {
			value := prior.ID
			preservedLatestID = &value
			preservedLatestStart = prior.StartedAt
		}
	}
	if preservedActiveID != nil && result.Current.ActiveEventID == nil {
		keepActive := true
		if anchored, ok := anchoredEvents[*preservedActiveID]; ok &&
			anchored.State != model.BaselineEventActive {
			keepActive = false
		}
		if keepActive {
			result.Current.ActiveEventID = preservedActiveID
			result.Current.State = model.BaselineEventActive
		}
	}
	if preservedLatestID != nil && result.Current.LatestEventID == nil {
		result.Current.LatestEventID = preservedLatestID
	}
	if err := deleteLifecycleDerivedTx(
		ctx,
		tx,
		instanceID,
		preservedIDs,
		rawStart,
	); err != nil {
		return err
	}
	for _, event := range anchoredEvents {
		if err := updatePreservedEventStateTx(
			ctx,
			tx,
			instanceID,
			event,
			receivedAt,
		); err != nil {
			return fmt.Errorf("update preserved event state: %w", err)
		}
	}
	if err := shiftResultTimelineSequencesTx(
		ctx,
		tx,
		instanceID,
		&result,
	); err != nil {
		return fmt.Errorf("shift event timeline sequences: %w", err)
	}

	for index := range result.Events {
		event := &result.Events[index]
		summaryJSON, err := json.Marshal(lifecycle.SummarizeEvent(*event))
		if err != nil {
			return err
		}
		detailJSON, err := json.Marshal(*event)
		if err != nil {
			return err
		}
		supportKeys := event.SupportKeys
		if supportKeys == nil {
			supportKeys = []string{}
		}
		supportJSON, err := json.Marshal(supportKeys)
		if err != nil {
			return err
		}
		var recoveredAt any
		if event.RecoveredAt != nil {
			recoveredAt = event.RecoveredAt.UTC().UnixNano()
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO events (
				id, instance_id, state, symptom, confirmed,
				started_at, confirmed_at, recovered_at,
				observation_id, scene_id, capture_generation,
				support_keys, summary_json, detail_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				instance_id = excluded.instance_id,
				state = excluded.state,
				symptom = excluded.symptom,
				confirmed = excluded.confirmed,
				started_at = excluded.started_at,
				confirmed_at = excluded.confirmed_at,
				recovered_at = excluded.recovered_at,
				observation_id = excluded.observation_id,
				scene_id = excluded.scene_id,
				capture_generation = excluded.capture_generation,
				support_keys = excluded.support_keys,
				summary_json = excluded.summary_json,
				detail_json = excluded.detail_json`,
			event.ID,
			event.InstanceID,
			event.State,
			event.Symptom,
			boolInt(event.Confirmed),
			event.StartedAt.UTC().UnixNano(),
			event.ConfirmedAt.UTC().UnixNano(),
			recoveredAt,
			event.ObservationID,
			event.SceneID,
			event.CaptureGeneration,
			string(supportJSON),
			string(summaryJSON),
			string(detailJSON),
		); err != nil {
			return fmt.Errorf("upsert event: %w", err)
		}
		for _, branch := range event.Branches {
			branchJSON, err := json.Marshal(branch)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO event_branches (
					event_id, branch_id, kind, status, data_json
				) VALUES (?, ?, ?, ?, ?)`,
				event.ID,
				branch.ID,
				branch.Kind,
				branch.Status,
				string(branchJSON),
			); err != nil {
				return fmt.Errorf("insert event branch: %w", err)
			}
		}
		if err := recordEventDictionaryReferencesTx(
			ctx,
			tx,
			event.ID,
			event.StartedAt,
			event.RecoveredAt,
			batches,
			receivedAt,
		); err != nil {
			return fmt.Errorf("record event dictionary references: %w", err)
		}
	}
	for _, window := range result.Windows {
		encoded, err := json.Marshal(window)
		if err != nil {
			return fmt.Errorf("encode event window: %w", err)
		}
		resolutionNS := window.Query.EffectiveResolutionNS
		if resolutionNS <= 0 {
			resolutionNS = window.Policy.DefaultResolutionNS
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO event_windows (
				event_id, instance_id, scene_id, state,
				window_start, window_end, resolution_ns,
				downsampled, quality_status, data_json, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			window.Event.ID,
			window.Event.InstanceID,
			window.Event.SceneID,
			window.Event.State,
			window.Bounds.WindowStart.UTC().UnixNano(),
			window.Bounds.WindowEnd.UTC().UnixNano(),
			resolutionNS,
			boolInt(window.Downsampled),
			string(window.Quality.Status),
			string(encoded),
			receivedAt.UTC().UnixNano(),
		); err != nil {
			return fmt.Errorf("insert event window: %w", err)
		}
	}
	for _, prior := range previous {
		if keepEvents[prior.ID] || preserved[prior.ID] {
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM events WHERE id = ? AND instance_id = ?`,
			prior.ID,
			instanceID,
		); err != nil {
			return err
		}
	}
	for _, observation := range result.Observations {
		encoded, err := json.Marshal(observation)
		if err != nil {
			return err
		}
		var eventID any
		if observation.EventID != nil {
			eventID = *observation.EventID
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO event_scenes (
				instance_id, observation_id, scene_id, event_id,
				state, started_at, triggered_at, data_json
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(instance_id, observation_id) DO UPDATE SET
				scene_id = excluded.scene_id,
				event_id = excluded.event_id,
				state = excluded.state,
				started_at = excluded.started_at,
				triggered_at = excluded.triggered_at,
				data_json = excluded.data_json`,
			instanceID,
			observation.ID,
			observation.SceneID,
			eventID,
			observation.State,
			observation.StartedAt.UTC().UnixNano(),
			observation.TriggeredAt.UTC().UnixNano(),
			string(encoded),
		); err != nil {
			return fmt.Errorf("insert event scene: %w", err)
		}
	}
	eventByObservation := map[string]string{}
	eventByScene := map[string]string{}
	for _, event := range result.Events {
		if event.ObservationID != "" {
			eventByObservation[event.ObservationID] = event.ID
		}
		if event.SceneID != "" {
			eventByScene[event.SceneID] = event.ID
		}
	}
	for _, entry := range result.Timeline {
		if entry.EventID == "" {
			if eventID, ok := eventByObservation[entry.ObservationID]; ok {
				entry.EventID = eventID
			} else if eventID, ok := eventByScene[entry.SceneID]; ok {
				entry.EventID = eventID
			}
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO event_timeline (
				instance_id, sequence, event_id, observation_id,
				branch_id, scene_id, at, kind, state, source, reason
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			instanceID,
			entry.Sequence,
			nullableString(entry.EventID),
			nullableString(entry.ObservationID),
			nullableString(entry.BranchID),
			nullableString(entry.SceneID),
			entry.At.UTC().UnixNano(),
			entry.Kind,
			entry.State,
			entry.Source,
			entry.Reason,
		); err != nil {
			return fmt.Errorf("insert event timeline: %w", err)
		}
	}
	for _, intent := range result.NotificationIntents {
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO event_notification_intents (
				event_id, instance_id, kind, observed_at, created_at,
				status, attempt_count, next_attempt_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
			ON CONFLICT(event_id, kind) DO NOTHING`,
			intent.EventID,
			intent.InstanceID,
			intent.Kind,
			intent.ObservedAt.UTC().UnixNano(),
			receivedAt.UTC().UnixNano(),
			NotificationStatusPending,
			receivedAt.UTC().UnixNano(),
			receivedAt.UTC().UnixNano(),
		); err != nil {
			return fmt.Errorf("insert notification intent: %w", err)
		}
	}
	eventTimes := []time.Time{}
	for _, event := range result.Events {
		eventTimes = append(
			eventTimes,
			event.StartedAt,
			event.ConfirmedAt,
		)
		if event.RecoveredAt != nil {
			eventTimes = append(eventTimes, *event.RecoveredAt)
		}
	}
	for _, intent := range result.NotificationIntents {
		eventTimes = append(eventTimes, intent.ObservedAt)
	}
	for _, event := range anchoredEvents {
		eventTimes = append(
			eventTimes,
			event.StartedAt,
			event.ConfirmedAt,
		)
		if event.RecoveredAt != nil {
			eventTimes = append(eventTimes, *event.RecoveredAt)
		}
	}
	for _, prior := range previous {
		if !preserved[prior.ID] {
			continue
		}
		eventTimes = append(
			eventTimes,
			prior.StartedAt,
			prior.ConfirmedAt,
		)
		if prior.RecoveredAt != nil {
			eventTimes = append(eventTimes, *prior.RecoveredAt)
		}
	}
	if err := rebuildEventHistoryBucketsTx(
		ctx,
		tx,
		instanceID,
		eventTimes,
		receivedAt,
	); err != nil {
		return fmt.Errorf("rebuild event history trend: %w", err)
	}
	currentJSON, err := json.Marshal(result.Current)
	if err != nil {
		return err
	}
	var collectedAt, monotonicNS any
	if result.Current.ObservedAt != nil {
		collectedAt = result.Current.ObservedAt.UTC().UnixNano()
	}
	if result.Current.MonotonicNS != nil {
		monotonicNS = *result.Current.MonotonicNS
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO lifecycle_states (
			instance_id, schema_version, rule_version,
			latest_collected_at, latest_monotonic_ns, current_json, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(instance_id) DO UPDATE SET
			schema_version = excluded.schema_version,
			rule_version = excluded.rule_version,
			latest_collected_at = excluded.latest_collected_at,
			latest_monotonic_ns = excluded.latest_monotonic_ns,
			current_json = excluded.current_json,
			updated_at = excluded.updated_at`,
		instanceID,
		result.SchemaVersion,
		result.RuleVersion,
		collectedAt,
		monotonicNS,
		string(currentJSON),
		receivedAt.UTC().UnixNano(),
	); err != nil {
		return fmt.Errorf("upsert lifecycle state: %w", err)
	}
	return nil
}

func previousEventByID(
	values []lifecycle.PreviousEvent,
	id string,
) *lifecycle.PreviousEvent {
	for index := range values {
		if values[index].ID == id {
			return &values[index]
		}
	}
	return nil
}

func filterAnchoredLifecycleResult(
	result *lifecycle.Result,
	anchored map[string]lifecycle.Event,
) {
	anchoredObservations := map[string]struct{}{}
	anchoredScenes := map[string]struct{}{}
	for _, event := range anchored {
		if event.ObservationID != "" {
			anchoredObservations[event.ObservationID] = struct{}{}
		}
		if event.SceneID != "" {
			anchoredScenes[event.SceneID] = struct{}{}
		}
	}

	events := make([]lifecycle.Event, 0, len(result.Events))
	for _, event := range result.Events {
		if _, exists := anchored[event.ID]; exists {
			continue
		}
		events = append(events, event)
	}
	result.Events = events

	windows := make([]model.EventWindow, 0, len(result.Windows))
	for _, window := range result.Windows {
		if _, exists := anchored[window.Event.ID]; exists {
			continue
		}
		windows = append(windows, window)
	}
	result.Windows = windows

	observations := make([]lifecycle.ObservationRecord, 0, len(result.Observations))
	for _, observation := range result.Observations {
		if observation.EventID != nil {
			if _, exists := anchored[*observation.EventID]; exists {
				continue
			}
		}
		observations = append(observations, observation)
	}
	result.Observations = observations

	timeline := make([]model.BaselineTimelineEntry, 0, len(result.Timeline))
	for _, entry := range result.Timeline {
		if entry.EventID != "" {
			if _, exists := anchored[entry.EventID]; exists {
				continue
			}
		}
		if _, exists := anchoredObservations[entry.ObservationID]; exists {
			continue
		}
		if _, exists := anchoredScenes[entry.SceneID]; exists {
			continue
		}
		timeline = append(timeline, entry)
	}
	result.Timeline = timeline
}

func updatePreservedEventStateTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	event lifecycle.Event,
	updatedAt time.Time,
) error {
	var state, summaryJSON, detailJSON string
	var recoveredAt sql.NullInt64
	err := tx.QueryRowContext(
		ctx,
		`SELECT state, recovered_at, summary_json, detail_json
		 FROM events
		 WHERE id = ? AND instance_id = ?`,
		event.ID,
		instanceID,
	).Scan(&state, &recoveredAt, &summaryJSON, &detailJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	sameRecovery := (!recoveredAt.Valid && event.RecoveredAt == nil) ||
		(recoveredAt.Valid && event.RecoveredAt != nil &&
			recoveredAt.Int64 == event.RecoveredAt.UTC().UnixNano())
	if state == event.State && sameRecovery {
		return nil
	}
	var summary lifecycle.EventSummary
	if err := json.Unmarshal([]byte(summaryJSON), &summary); err != nil {
		return err
	}
	var detail lifecycle.Event
	if err := json.Unmarshal([]byte(detailJSON), &detail); err != nil {
		return err
	}
	summary.State = event.State
	summary.RecoveredAt = cloneOptionalTime(event.RecoveredAt)
	detail.State = event.State
	detail.RecoveredAt = cloneOptionalTime(event.RecoveredAt)
	encodedSummary, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	encodedDetail, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	var recoveredValue any
	if event.RecoveredAt != nil {
		recoveredValue = event.RecoveredAt.UTC().UnixNano()
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE events
		 SET state = ?, recovered_at = ?, summary_json = ?, detail_json = ?
		 WHERE id = ? AND instance_id = ?`,
		event.State,
		recoveredValue,
		string(encodedSummary),
		string(encodedDetail),
		event.ID,
		instanceID,
	); err != nil {
		return err
	}
	var windowJSON string
	err = tx.QueryRowContext(
		ctx,
		`SELECT data_json
		 FROM event_windows
		 WHERE event_id = ? AND instance_id = ?`,
		event.ID,
		instanceID,
	).Scan(&windowJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var window model.EventWindow
	if err := json.Unmarshal([]byte(windowJSON), &window); err != nil {
		return err
	}
	window.Event.State = event.State
	window.Event.RecoveredAt = cloneOptionalTime(event.RecoveredAt)
	encodedWindow, err := json.Marshal(window)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx,
		`UPDATE event_windows
		 SET state = ?, data_json = ?, updated_at = ?
		 WHERE event_id = ? AND instance_id = ?`,
		event.State,
		string(encodedWindow),
		updatedAt.UTC().UnixNano(),
		event.ID,
		instanceID,
	)
	return err
}

func cloneOptionalTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	clone := value.UTC()
	return &clone
}

func deleteLifecycleDerivedTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	preservedIDs []string,
	rawStart time.Time,
) error {
	args := []any{instanceID}
	preservedClause := ""
	if len(preservedIDs) > 0 {
		preservedClause = " AND event_id NOT IN (" +
			questionMarks(len(preservedIDs)) + ")"
		for _, id := range preservedIDs {
			args = append(args, id)
		}
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_branches
		 WHERE event_id IN (SELECT id FROM events WHERE instance_id = ?)`+
			preservedClause,
		args...,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_windows WHERE instance_id = ?`+preservedClause,
		args...,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_timeline
		 WHERE instance_id = ? AND event_id IS NULL AND at >= ?`,
		instanceID,
		rawStart.UTC().UnixNano(),
	); err != nil {
		return err
	}
	linkedClause := " AND event_id IS NOT NULL"
	linkedArgs := []any{instanceID}
	if len(preservedIDs) > 0 {
		linkedClause = " AND event_id IS NOT NULL AND event_id NOT IN (" +
			questionMarks(len(preservedIDs)) + ")"
		linkedArgs = append(linkedArgs, preservedIDsToArgs(preservedIDs)...)
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_timeline WHERE instance_id = ?`+linkedClause,
		linkedArgs...,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_scenes
		 WHERE instance_id = ? AND event_id IS NULL AND triggered_at >= ?`,
		instanceID,
		rawStart.UTC().UnixNano(),
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_scenes WHERE instance_id = ?`+linkedClause,
		linkedArgs...,
	); err != nil {
		return err
	}
	return nil
}

func shiftResultTimelineSequencesTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	result *lifecycle.Result,
) error {
	var next int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COALESCE(MAX(sequence) + 1, 0)
		 FROM event_timeline
		 WHERE instance_id = ?`,
		instanceID,
	).Scan(&next); err != nil {
		return err
	}
	if next <= 0 {
		return nil
	}
	offset := uint64(next)
	shift := func(entries []model.BaselineTimelineEntry) error {
		for index := range entries {
			if entries[index].Sequence > ^uint64(0)-offset {
				return errors.New("event timeline sequence overflow")
			}
			entries[index].Sequence += offset
		}
		return nil
	}
	if err := shift(result.Timeline); err != nil {
		return err
	}
	for index := range result.Events {
		if err := shift(result.Events[index].Timeline); err != nil {
			return err
		}
	}
	for index := range result.Observations {
		if err := shift(result.Observations[index].Timeline); err != nil {
			return err
		}
	}
	for index := range result.Windows {
		if err := shift(result.Windows[index].Timeline); err != nil {
			return err
		}
	}
	return nil
}

func preservedIDsToArgs(values []string) []any {
	result := make([]any, 0, len(values))
	for _, value := range values {
		result = append(result, value)
	}
	return result
}

func questionMarks(count int) string {
	if count <= 0 {
		return ""
	}
	result := "?"
	for index := 1; index < count; index++ {
		result += ", ?"
	}
	return result
}

func previousEventsTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
) ([]lifecycle.PreviousEvent, error) {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT e.id,
		        e.state,
		        e.started_at,
		        e.confirmed_at,
		        e.recovered_at,
		        e.support_keys,
		        CASE WHEN EXISTS (
		          SELECT 1
		          FROM event_notification_intents i
		          WHERE i.event_id = e.id
		            AND i.instance_id = e.instance_id
		            AND i.kind = ?
		        ) THEN 1 ELSE 0 END
		 FROM events e
		 WHERE e.instance_id = ?
		 ORDER BY e.started_at, e.id`,
		lifecycle.NotificationIntentStarted,
		instanceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []lifecycle.PreviousEvent{}
	for rows.Next() {
		var event lifecycle.PreviousEvent
		var startedAt, confirmedAt int64
		var recoveredAt sql.NullInt64
		var supportJSON string
		var hasStartedIntent int
		if err := rows.Scan(
			&event.ID,
			&event.State,
			&startedAt,
			&confirmedAt,
			&recoveredAt,
			&supportJSON,
			&hasStartedIntent,
		); err != nil {
			return nil, err
		}
		event.StartedAt = time.Unix(0, startedAt).UTC()
		event.ConfirmedAt = time.Unix(0, confirmedAt).UTC()
		if recoveredAt.Valid {
			value := time.Unix(0, recoveredAt.Int64).UTC()
			event.RecoveredAt = &value
		}
		if err := json.Unmarshal([]byte(supportJSON), &event.SupportKeys); err != nil {
			return nil, fmt.Errorf("decode event support keys: %w", err)
		}
		event.HasStartedIntent = hasStartedIntent != 0
		result = append(result, event)
	}
	return result, rows.Err()
}

func lifecycleBatchesTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
) ([]lifecycle.Batch, error) {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT b.capture_generation,
		        b.sequence,
		        b.collected_at,
		        b.monotonic_ns,
		        b.quality_status,
		        b.quality_flags,
		        bo.server_generation,
		        bo.cpu_json,
		        bo.digest_json,
		        bo.source_json,
		        bo.signal_json,
		        bo.attribution_json,
		        bo.application_json
		 FROM batches b
		 LEFT JOIN batch_observations bo
		   ON bo.instance_id = b.instance_id
		  AND bo.capture_generation = b.capture_generation
		  AND bo.sequence = b.sequence
		 WHERE b.instance_id = ?
		 ORDER BY b.collected_at, b.monotonic_ns, b.capture_generation, b.sequence`,
		instanceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []lifecycle.Batch{}
	for rows.Next() {
		var batch lifecycle.Batch
		var collectedAt int64
		var qualityStatus, qualityFlagsJSON string
		var serverGeneration, cpuJSON, digestJSON, sourceJSON, signalJSON, attributionJSON, applicationJSON sql.NullString
		if err := rows.Scan(
			&batch.CaptureGeneration,
			&batch.Sequence,
			&collectedAt,
			&batch.MonotonicNS,
			&qualityStatus,
			&qualityFlagsJSON,
			&serverGeneration,
			&cpuJSON,
			&digestJSON,
			&sourceJSON,
			&signalJSON,
			&attributionJSON,
			&applicationJSON,
		); err != nil {
			return nil, err
		}
		batch.CollectedAt = time.Unix(0, collectedAt).UTC()
		batch.Quality.Status = qualityStatus
		if batch.Quality.Flags, err = decodeJSONStringList(qualityFlagsJSON); err != nil {
			return nil, err
		}
		observations := &protocol.Observations{
			ServerGeneration: serverGeneration.String,
		}
		if err := decodeObservationJSON(cpuJSON, &observations.CPU); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(digestJSON, &observations.Digest); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(sourceJSON, &observations.Source); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(signalJSON, &observations.Signal); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(attributionJSON, &observations.Attribution); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(applicationJSON, &observations.Application); err != nil {
			return nil, err
		}
		if observations.CPU != nil ||
			observations.Digest != nil ||
			observations.Source != nil ||
			observations.Signal != nil ||
			observations.Attribution != nil ||
			observations.Application != nil {
			batch.Observations = observations
		}
		result = append(result, batch)
	}
	return result, rows.Err()
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func lifecycleActiveState() string {
	return "active"
}
