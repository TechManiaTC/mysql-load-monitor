package store

import (
	"context"
	"database/sql"
	"time"
)

func rebuildEventHistoryBucketsTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	times []time.Time,
	now time.Time,
) error {
	minuteBuckets := map[int64]time.Time{}
	fiveMinuteBuckets := map[int64]time.Time{}
	for _, value := range times {
		if value.IsZero() {
			continue
		}
		minute := value.UTC().Truncate(time.Minute)
		fiveMinute := value.UTC().Truncate(5 * time.Minute)
		minuteBuckets[minute.UnixNano()] = minute
		fiveMinuteBuckets[fiveMinute.UnixNano()] = fiveMinute
	}
	for _, bucket := range minuteBuckets {
		if err := rebuildEventHistoryBucketTx(
			ctx,
			tx,
			instanceID,
			HistoryMinute,
			bucket,
			now,
		); err != nil {
			return err
		}
	}
	for _, bucket := range fiveMinuteBuckets {
		if err := rebuildEventHistoryBucketTx(
			ctx,
			tx,
			instanceID,
			HistoryFiveMinute,
			bucket,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func rebuildEventHistoryBucketTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	layer HistoryLayer,
	bucketStart time.Time,
	now time.Time,
) error {
	duration := historyBucketDuration(layer)
	bucketStart = bucketStart.UTC()
	bucketEnd := bucketStart.Add(duration)
	startNS := bucketStart.UnixNano()
	endNS := bucketEnd.UnixNano()
	accumulators := map[string]*historyAccumulator{}
	rows, err := tx.QueryContext(
		ctx,
		`SELECT symptom, started_at, confirmed_at, recovered_at
		 FROM events
		 WHERE instance_id = ?
		   AND (
		     (started_at >= ? AND started_at < ?)
		     OR (confirmed_at >= ? AND confirmed_at < ?)
		     OR (recovered_at IS NOT NULL AND recovered_at >= ? AND recovered_at < ?)
		   )`,
		instanceID,
		startNS,
		endNS,
		startNS,
		endNS,
		startNS,
		endNS,
	)
	if err != nil {
		return err
	}
	increment := func(symptom string, metric string) {
		if symptom == "" {
			symptom = "unknown"
		}
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistoryEvent,
			symptom,
			map[string]string{"symptom": symptom},
			sql.NullInt64{},
			sql.NullInt64{},
		)
		accumulator.sampleCount++
		accumulator.addMetric(metric, 1)
	}
	for rows.Next() {
		var symptom string
		var startedAt, confirmedAt int64
		var recoveredAt sql.NullInt64
		if err := rows.Scan(
			&symptom,
			&startedAt,
			&confirmedAt,
			&recoveredAt,
		); err != nil {
			_ = rows.Close()
			return err
		}
		if startedAt >= startNS && startedAt < endNS {
			increment(symptom, "events_started")
		}
		if confirmedAt >= startNS && confirmedAt < endNS {
			increment(symptom, "events_confirmed")
		}
		if recoveredAt.Valid &&
			recoveredAt.Int64 >= startNS &&
			recoveredAt.Int64 < endNS {
			increment(symptom, "events_recovered")
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	intentRows, err := tx.QueryContext(
		ctx,
		`SELECT COALESCE(e.symptom, 'unknown'), i.kind, COUNT(*)
		 FROM event_notification_intents i
		 LEFT JOIN events e ON e.id = i.event_id
		 WHERE i.instance_id = ?
		   AND i.observed_at >= ?
		   AND i.observed_at < ?
		 GROUP BY COALESCE(e.symptom, 'unknown'), i.kind`,
		instanceID,
		startNS,
		endNS,
	)
	if err != nil {
		return err
	}
	for intentRows.Next() {
		var symptom, kind string
		var count int64
		if err := intentRows.Scan(&symptom, &kind, &count); err != nil {
			_ = intentRows.Close()
			return err
		}
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistoryEvent,
			symptom,
			map[string]string{"symptom": symptom},
			sql.NullInt64{},
			sql.NullInt64{},
		)
		accumulator.sampleCount += count
		accumulator.addMetric("notifications_"+kind, float64(count))
	}
	if err := intentRows.Err(); err != nil {
		_ = intentRows.Close()
		return err
	}
	if err := intentRows.Close(); err != nil {
		return err
	}
	entries := finalizeHistoryAccumulators(accumulators)
	table := historyTable(layer)
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM `+table+`
		 WHERE instance_id = ? AND bucket_start = ? AND category = ?`,
		instanceID,
		bucketStart.UnixNano(),
		string(HistoryEvent),
	); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := upsertHistoryEntryTx(
			ctx,
			tx,
			table,
			instanceID,
			bucketStart,
			entry,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}
