package store

import (
	"context"
	"database/sql"
	"time"

	"mysql-load-monitor/internal/lifecycle"
)

func recordEventDictionaryReferencesTx(
	ctx context.Context,
	tx *sql.Tx,
	eventID string,
	startedAt time.Time,
	recoveredAt *time.Time,
	batches []lifecycle.Batch,
	now time.Time,
) error {
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_templates WHERE event_id = ?`,
		eventID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM event_sources WHERE event_id = ?`,
		eventID,
	); err != nil {
		return err
	}
	start := startedAt.UTC().Add(-5 * time.Minute)
	end := now.UTC()
	if recoveredAt != nil {
		end = recoveredAt.UTC().Add(5 * time.Minute)
	} else if len(batches) > 0 {
		end = batches[len(batches)-1].CollectedAt.UTC().Add(5 * time.Minute)
	}
	for _, batch := range batches {
		collectedAt := batch.CollectedAt.UTC()
		if collectedAt.Before(start) || collectedAt.After(end) ||
			batch.Observations == nil {
			continue
		}
		if batch.Observations.Digest != nil {
			for _, entry := range batch.Observations.Digest.Entries {
				if entry.Template == nil ||
					entry.Digest == nil ||
					*entry.Digest == "" ||
					*entry.Template == "" {
					continue
				}
				templateID, err := ensureTemplateDictionaryTx(
					ctx,
					tx,
					now,
					collectedAt,
					string(entry.Scope),
					digestEntryDatabase(entry),
					*entry.Digest,
					*entry.Template,
				)
				if err != nil {
					return err
				}
				if !templateID.Valid {
					continue
				}
				if _, err := tx.ExecContext(
					ctx,
					`INSERT INTO event_templates (event_id, template_id)
					 VALUES (?, ?)
					 ON CONFLICT(event_id, template_id) DO NOTHING`,
					eventID,
					templateID.Int64,
				); err != nil {
					return err
				}
			}
		}
		if batch.Observations.Source != nil {
			for _, observation := range batch.Observations.Source.Observations {
				_, _, sourceID, err := ensureSourceDictionaryTx(
					ctx,
					tx,
					now,
					collectedAt,
					observation.Source,
				)
				if err != nil {
					return err
				}
				if !sourceID.Valid {
					continue
				}
				if _, err := tx.ExecContext(
					ctx,
					`INSERT INTO event_sources (event_id, source_id)
					 VALUES (?, ?)
					 ON CONFLICT(event_id, source_id) DO NOTHING`,
					eventID,
					sourceID.Int64,
				); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
