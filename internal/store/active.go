package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"mysql-load-monitor/internal/protocol"
)

const activeObservationBatchLimit = 300

type ActiveBatchObservation struct {
	CaptureGeneration string
	Sequence          int64
	CollectedAt       time.Time
	MonotonicNS       int64
	ServerGeneration  string
	Observations      *protocol.Observations
}

type ActiveData struct {
	InstanceID        string
	Alias             string
	InstanceNumber    string
	TargetDatabase    string
	LatestCollectedAt *time.Time
	LatestQuality     protocol.Quality
	Observations      []ActiveBatchObservation
}

func (s *Store) LoadActiveData(
	ctx context.Context,
	instanceID string,
) (ActiveData, error) {
	var data ActiveData
	var collectedAt sql.NullInt64
	var qualityStatus, qualityFlags sql.NullString
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id,
		        alias,
		        instance_number,
		        target_database,
		        latest_collected_at,
		        latest_quality_status,
		        latest_quality_flags
		 FROM instances
		 WHERE id = ?`,
		instanceID,
	).Scan(
		&data.InstanceID,
		&data.Alias,
		&data.InstanceNumber,
		&data.TargetDatabase,
		&collectedAt,
		&qualityStatus,
		&qualityFlags,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ActiveData{}, ErrNotFound
	}
	if err != nil {
		return ActiveData{}, err
	}
	if collectedAt.Valid {
		value := time.Unix(0, collectedAt.Int64).UTC()
		data.LatestCollectedAt = &value
	}
	if qualityStatus.Valid {
		data.LatestQuality.Status = qualityStatus.String
	}
	if qualityFlags.Valid {
		data.LatestQuality.Flags, err = decodeJSONStringList(qualityFlags.String)
		if err != nil {
			return ActiveData{}, err
		}
	}

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT capture_generation,
		        sequence,
		        collected_at,
		        monotonic_ns,
		        server_generation,
		        source_json,
		        attribution_json,
		        digest_json
		 FROM batch_observations
		 WHERE instance_id = ?
		   AND (source_json IS NOT NULL OR attribution_json IS NOT NULL OR digest_json IS NOT NULL)
		 ORDER BY collected_at DESC, sequence DESC, capture_generation DESC
		 LIMIT ?`,
		instanceID,
		activeObservationBatchLimit,
	)
	if err != nil {
		return ActiveData{}, err
	}
	defer rows.Close()

	observations := make([]ActiveBatchObservation, 0)
	for rows.Next() {
		var item ActiveBatchObservation
		var collectedAtNS int64
		var sourceJSON, attributionJSON, digestJSON sql.NullString
		if err := rows.Scan(
			&item.CaptureGeneration,
			&item.Sequence,
			&collectedAtNS,
			&item.MonotonicNS,
			&item.ServerGeneration,
			&sourceJSON,
			&attributionJSON,
			&digestJSON,
		); err != nil {
			return ActiveData{}, err
		}
		item.CollectedAt = time.Unix(0, collectedAtNS).UTC()
		decoded := &protocol.Observations{
			ServerGeneration: item.ServerGeneration,
		}
		if err := decodeObservationJSON(sourceJSON, &decoded.Source); err != nil {
			return ActiveData{}, fmt.Errorf("decode active source observation: %w", err)
		}
		if err := decodeObservationJSON(
			attributionJSON,
			&decoded.Attribution,
		); err != nil {
			return ActiveData{}, fmt.Errorf(
				"decode active attribution observation: %w",
				err,
			)
		}
		if err := decodeObservationJSON(digestJSON, &decoded.Digest); err != nil {
			return ActiveData{}, fmt.Errorf("decode active digest observation: %w", err)
		}
		item.Observations = decoded
		observations = append(observations, item)
	}
	if err := rows.Err(); err != nil {
		return ActiveData{}, err
	}
	for left, right := 0, len(observations)-1; left < right; left, right = left+1, right-1 {
		observations[left], observations[right] = observations[right], observations[left]
	}
	data.Observations = observations
	return data, nil
}
