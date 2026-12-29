package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"mysql-load-monitor/internal/protocol"
)

func ensureColumn(
	db *sql.DB,
	table string,
	column string,
	definition string,
) error {
	rows, err := db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return fmt.Errorf("inspect %s columns: %w", table, err)
	}
	found := false
	for rows.Next() {
		var cid int
		var name, dataType string
		var notNull, primaryKey int
		var defaultValue sql.NullString
		if err := rows.Scan(
			&cid,
			&name,
			&dataType,
			&notNull,
			&defaultValue,
			&primaryKey,
		); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read %s column metadata: %w", table, err)
		}
		if name == column {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate %s columns: %w", table, err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close %s column metadata: %w", table, err)
	}
	if found {
		return nil
	}
	_, err = db.Exec(
		`ALTER TABLE ` + table + ` ADD COLUMN ` + column + ` ` + definition,
	)
	if err != nil {
		return fmt.Errorf("add %s.%s: %w", table, column, err)
	}
	return nil
}

func marshalCapabilityDetails(
	details []protocol.CapabilityDetail,
) (string, error) {
	if details == nil {
		details = []protocol.CapabilityDetail{}
	}
	encoded, err := json.Marshal(details)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func marshalBudgetState(state *protocol.BudgetState) (sql.NullString, error) {
	if state == nil {
		return sql.NullString{}, nil
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return sql.NullString{}, err
	}
	return sql.NullString{String: string(encoded), Valid: true}, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func observationsHaveSamples(observations *protocol.Observations) bool {
	return observations != nil &&
		(observations.CPU != nil ||
			observations.Digest != nil ||
			observations.Source != nil ||
			observations.Signal != nil ||
			observations.Attribution != nil ||
			observations.Application != nil)
}

func insertBatchObservation(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	batch protocol.Batch,
) error {
	observations := batch.Observations
	cpuJSON, err := marshalObservationValue(observations.CPU)
	if err != nil {
		return err
	}
	digestJSON, err := marshalObservationValue(observations.Digest)
	if err != nil {
		return err
	}
	sourceJSON, err := marshalObservationValue(observations.Source)
	if err != nil {
		return err
	}
	signalJSON, err := marshalObservationValue(observations.Signal)
	if err != nil {
		return err
	}
	attributionJSON, err := marshalObservationValue(observations.Attribution)
	if err != nil {
		return err
	}
	applicationJSON, err := marshalObservationValue(observations.Application)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO batch_observations (
			instance_id,
			capture_generation,
			sequence,
			collected_at,
			monotonic_ns,
			server_generation,
			cpu_json,
			digest_json,
			source_json,
			signal_json,
			attribution_json,
			application_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
		batch.CollectedAt.UTC().UnixNano(),
		batch.MonotonicNS,
		observations.ServerGeneration,
		cpuJSON,
		digestJSON,
		sourceJSON,
		signalJSON,
		attributionJSON,
		applicationJSON,
	)
	return err
}

func marshalObservationValue(value any) (sql.NullString, error) {
	if value == nil {
		return sql.NullString{}, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return sql.NullString{}, err
	}
	return sql.NullString{String: string(encoded), Valid: true}, nil
}

func readBatchObservation(
	ctx context.Context,
	db *sql.DB,
	instanceID string,
	captureGeneration string,
	sequence int64,
) (*protocol.Observations, error) {
	var serverGeneration string
	var cpuJSON, digestJSON, sourceJSON, signalJSON, attributionJSON, applicationJSON sql.NullString
	err := db.QueryRowContext(
		ctx,
		`SELECT server_generation,
		        cpu_json,
		        digest_json,
		        source_json,
		        signal_json,
		        attribution_json,
		        application_json
		 FROM batch_observations
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		instanceID,
		captureGeneration,
		sequence,
	).Scan(
		&serverGeneration,
		&cpuJSON,
		&digestJSON,
		&sourceJSON,
		&signalJSON,
		&attributionJSON,
		&applicationJSON,
	)
	if err != nil {
		return nil, fmt.Errorf("read batch observations: %w", err)
	}
	observations := &protocol.Observations{
		ServerGeneration: serverGeneration,
	}
	if err := decodeObservationJSON(cpuJSON, &observations.CPU); err != nil {
		return nil, fmt.Errorf("decode cpu observation: %w", err)
	}
	if err := decodeObservationJSON(digestJSON, &observations.Digest); err != nil {
		return nil, fmt.Errorf("decode digest observation: %w", err)
	}
	if err := decodeObservationJSON(sourceJSON, &observations.Source); err != nil {
		return nil, fmt.Errorf("decode source observation: %w", err)
	}
	if err := decodeObservationJSON(signalJSON, &observations.Signal); err != nil {
		return nil, fmt.Errorf("decode signal observation: %w", err)
	}
	if err := decodeObservationJSON(attributionJSON, &observations.Attribution); err != nil {
		return nil, fmt.Errorf("decode attribution observation: %w", err)
	}
	if err := decodeObservationJSON(applicationJSON, &observations.Application); err != nil {
		return nil, fmt.Errorf("decode application observation: %w", err)
	}
	return observations, nil
}

func decodeObservationJSON(value sql.NullString, target any) error {
	if !value.Valid || strings.TrimSpace(value.String) == "" {
		return nil
	}
	return json.Unmarshal([]byte(value.String), target)
}
