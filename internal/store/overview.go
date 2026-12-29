package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"mysql-load-monitor/internal/lifecycle"
	"mysql-load-monitor/internal/protocol"
)

type OverviewBatch struct {
	InstanceID        string
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	ReceivedAt        time.Time
	Quality           protocol.Quality
	Observations      *protocol.Observations
}

type OverviewSnapshot struct {
	Instances      []InstanceOverview
	Batches        []OverviewBatch
	Events         []lifecycle.EventSummary
	ActiveEvents   int
	OverviewEvents []lifecycle.EventSummary
	CurrentStates  map[string]lifecycle.CurrentState
}

func (s *Store) OverviewSnapshot(
	ctx context.Context,
	since time.Time,
) (OverviewSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return OverviewSnapshot{}, fmt.Errorf("begin overview snapshot: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	instances, err := listOverviewInstances(ctx, tx)
	if err != nil {
		return OverviewSnapshot{}, err
	}
	batches, err := listOverviewBatches(ctx, tx, since)
	if err != nil {
		return OverviewSnapshot{}, err
	}
	events, activeEvents, err := listOverviewEventSummaries(ctx, tx)
	if err != nil {
		return OverviewSnapshot{}, err
	}
	overviewEvents, err := listOverviewEvents(ctx, tx)
	if err != nil {
		return OverviewSnapshot{}, err
	}
	currentStates, err := listCurrentStates(ctx, tx)
	if err != nil {
		return OverviewSnapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return OverviewSnapshot{}, fmt.Errorf("commit overview snapshot: %w", err)
	}
	return OverviewSnapshot{
		Instances:      instances,
		Batches:        batches,
		Events:         events,
		ActiveEvents:   activeEvents,
		OverviewEvents: overviewEvents,
		CurrentStates:  currentStates,
	}, nil
}

func (s *Store) ListOverviewBatches(
	ctx context.Context,
	since time.Time,
) ([]OverviewBatch, error) {
	return listOverviewBatches(ctx, s.db, since)
}

func listOverviewBatches(
	ctx context.Context,
	queryer storeQueryer,
	since time.Time,
) ([]OverviewBatch, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT b.instance_id,
		        b.capture_generation,
		        b.sequence,
		        b.collected_at,
		        b.monotonic_ns,
		        b.received_at,
		        b.quality_status,
		        b.quality_flags,
		        bo.server_generation,
		        bo.cpu_json,
		        bo.digest_json,
		        bo.signal_json,
		        bo.attribution_json
		 FROM batches b
		 LEFT JOIN batch_observations bo
		   ON bo.instance_id = b.instance_id
		  AND bo.capture_generation = b.capture_generation
		  AND bo.sequence = b.sequence
		 WHERE b.collected_at >= ?
		 ORDER BY b.instance_id,
		          b.collected_at,
		          b.monotonic_ns,
		          b.capture_generation,
		          b.sequence`,
		since.UTC().UnixNano(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := []OverviewBatch{}
	for rows.Next() {
		var batch OverviewBatch
		var collectedAt, receivedAt int64
		var qualityFlags string
		var serverGeneration, cpuJSON, digestJSON, signalJSON, attributionJSON sql.NullString
		if err := rows.Scan(
			&batch.InstanceID,
			&batch.CaptureGeneration,
			&batch.Sequence,
			&collectedAt,
			&batch.MonotonicNS,
			&receivedAt,
			&batch.Quality.Status,
			&qualityFlags,
			&serverGeneration,
			&cpuJSON,
			&digestJSON,
			&signalJSON,
			&attributionJSON,
		); err != nil {
			return nil, err
		}
		batch.CollectedAt = time.Unix(0, collectedAt).UTC()
		batch.ReceivedAt = time.Unix(0, receivedAt).UTC()
		if batch.Quality.Flags, err = decodeJSONStringList(qualityFlags); err != nil {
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
		if err := decodeObservationJSON(signalJSON, &observations.Signal); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(attributionJSON, &observations.Attribution); err != nil {
			return nil, err
		}
		if observations.CPU != nil ||
			observations.Digest != nil ||
			observations.Signal != nil ||
			observations.Attribution != nil {
			batch.Observations = observations
		}
		result = append(result, batch)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) ListOverviewEvents(
	ctx context.Context,
) ([]lifecycle.EventSummary, error) {
	return listOverviewEvents(ctx, s.db)
}

func listOverviewEvents(
	ctx context.Context,
	queryer storeQueryer,
) ([]lifecycle.EventSummary, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT e.summary_json
		 FROM events e
		 WHERE e.state = 'active'
		    OR e.id = (
		        SELECT latest.id
		        FROM events latest
		        WHERE latest.instance_id = e.instance_id
		        ORDER BY latest.started_at DESC,
		                 latest.confirmed_at DESC,
		                 latest.id DESC
		        LIMIT 1
		    )
		    OR e.id = (
		        SELECT recovered.id
		        FROM events recovered
		        WHERE recovered.instance_id = e.instance_id
		          AND recovered.state = 'recovered'
		        ORDER BY recovered.recovered_at DESC,
		                 recovered.started_at DESC,
		                 recovered.id DESC
		        LIMIT 1
		    )
		 ORDER BY e.instance_id, e.started_at DESC, e.id`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []lifecycle.EventSummary{}
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, err
		}
		var summary lifecycle.EventSummary
		if err := json.Unmarshal([]byte(encoded), &summary); err != nil {
			return nil, fmt.Errorf("decode overview event summary: %w", err)
		}
		result = append(result, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func listOverviewEventSummaries(
	ctx context.Context,
	queryer storeQueryer,
) ([]lifecycle.EventSummary, int, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT summary_json
		 FROM events
		 ORDER BY CASE state WHEN 'active' THEN 0 ELSE 1 END,
		          started_at DESC,
		          id
		 LIMIT 100`,
	)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	events := make([]lifecycle.EventSummary, 0)
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, 0, err
		}
		var summary lifecycle.EventSummary
		if err := json.Unmarshal([]byte(encoded), &summary); err != nil {
			return nil, 0, fmt.Errorf("decode overview event summary: %w", err)
		}
		events = append(events, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var activeEvents int
	if err := queryer.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM events WHERE state = ?`,
		lifecycleActiveState(),
	).Scan(&activeEvents); err != nil {
		return nil, 0, err
	}
	return events, activeEvents, nil
}

func listCurrentStates(
	ctx context.Context,
	queryer storeQueryer,
) (map[string]lifecycle.CurrentState, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT instance_id, current_json FROM lifecycle_states`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]lifecycle.CurrentState)
	for rows.Next() {
		var instanceID, encoded string
		if err := rows.Scan(&instanceID, &encoded); err != nil {
			return nil, err
		}
		var current lifecycle.CurrentState
		if err := json.Unmarshal([]byte(encoded), &current); err != nil {
			return nil, fmt.Errorf("decode lifecycle state: %w", err)
		}
		states[instanceID] = current
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return states, nil
}
