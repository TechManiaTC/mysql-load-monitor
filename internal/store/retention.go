package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mysql-load-monitor/internal/protocol"
)

const (
	RawRetention           = 24 * time.Hour
	MinuteSummaryRetention = 14 * 24 * time.Hour
	EventRetention         = 30 * 24 * time.Hour

	DefaultMaintenanceBatchSize = 500
	DefaultMaintenanceInterval  = 5 * time.Minute
)

type RetentionPolicy struct {
	Raw             time.Duration `json:"raw"`
	MinuteSummaries time.Duration `json:"minute_summaries"`
	TrendsAndEvents time.Duration `json:"trends_and_events"`
}

func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		Raw:             RawRetention,
		MinuteSummaries: MinuteSummaryRetention,
		TrendsAndEvents: EventRetention,
	}
}

type LayerCutoffs struct {
	RawBefore    time.Time `json:"raw_before"`
	MinuteBefore time.Time `json:"minute_before"`
	TrendBefore  time.Time `json:"trend_before"`
	EventBefore  time.Time `json:"event_before"`
}

type CleanedRows struct {
	RawBatches          int64 `json:"raw_batches"`
	RawObservations     int64 `json:"raw_observations"`
	MinuteSummaries     int64 `json:"minute_summaries"`
	FiveMinuteTrends    int64 `json:"five_minute_trends"`
	Events              int64 `json:"events"`
	EventBranches       int64 `json:"event_branches"`
	EventScenes         int64 `json:"event_scenes"`
	EventWindows        int64 `json:"event_windows"`
	EventTimeline       int64 `json:"event_timeline"`
	NotificationIntents int64 `json:"notification_intents"`
	IngestGaps          int64 `json:"ingest_gaps"`
	Templates           int64 `json:"templates"`
	Sources             int64 `json:"sources"`
}

type RemainingCounts struct {
	RawBatches          int64 `json:"raw_batches"`
	RawObservations     int64 `json:"raw_observations"`
	MinuteSummaries     int64 `json:"minute_summaries"`
	FiveMinuteTrends    int64 `json:"five_minute_trends"`
	Events              int64 `json:"events"`
	EventBranches       int64 `json:"event_branches"`
	EventScenes         int64 `json:"event_scenes"`
	EventWindows        int64 `json:"event_windows"`
	EventTimeline       int64 `json:"event_timeline"`
	NotificationIntents int64 `json:"notification_intents"`
	IngestGaps          int64 `json:"ingest_gaps"`
	Templates           int64 `json:"templates"`
	Sources             int64 `json:"sources"`
}

type CheckpointStatus struct {
	Mode              string `json:"mode"`
	Busy              int64  `json:"busy"`
	LogFrames         int64  `json:"log_frames"`
	CheckpointedPages int64  `json:"checkpointed_pages"`
}

type StorageStatus struct {
	DatabaseBytes int64             `json:"database_bytes"`
	WALBytes      int64             `json:"wal_bytes"`
	PageSize      int64             `json:"page_size"`
	PageCount     int64             `json:"page_count"`
	FreePages     int64             `json:"free_pages"`
	DiskFreeBytes uint64            `json:"disk_free_bytes"`
	DiskFreeKnown bool              `json:"disk_free_known"`
	Checkpoint    *CheckpointStatus `json:"checkpoint,omitempty"`
}

type MaintenanceReport struct {
	Status           string          `json:"status"`
	CheckedAt        time.Time       `json:"checked_at"`
	Policy           RetentionPolicy `json:"policy"`
	Cutoffs          LayerCutoffs    `json:"cutoffs"`
	Cleaned          CleanedRows     `json:"cleaned"`
	Remaining        RemainingCounts `json:"remaining"`
	Storage          StorageStatus   `json:"storage"`
	BatchesProcessed int             `json:"batches_processed"`
	MoreWork         bool            `json:"more_work"`
	LastRunAt        *time.Time      `json:"last_run_at,omitempty"`
}

type MaintenanceOptions struct {
	Now            time.Time
	BatchSize      int
	MaxBatches     int
	CheckpointMode string
}

type MaintenanceLoopOptions struct {
	Interval  time.Duration
	BatchSize int
	Now       func() time.Time
	Ticker    func(time.Duration) (<-chan time.Time, func())
	OnRun     func(MaintenanceReport)
}

func (s *Store) RetentionStatus(
	ctx context.Context,
	now time.Time,
) (MaintenanceReport, error) {
	if now.IsZero() {
		now = s.now()
	}
	now = now.UTC()
	report := MaintenanceReport{
		Status:    "ok",
		CheckedAt: now,
		Policy:    DefaultRetentionPolicy(),
		Cutoffs:   retentionCutoffs(now, DefaultRetentionPolicy()),
	}
	remaining, err := s.readRemainingCounts(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Remaining = remaining
	storage, lastRunAt, err := s.readStorageStatus(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Storage = storage
	report.LastRunAt = lastRunAt
	return report, nil
}

func (s *Store) RunMaintenance(
	ctx context.Context,
	options MaintenanceOptions,
) (MaintenanceReport, error) {
	if options.Now.IsZero() {
		options.Now = s.now()
	}
	now := options.Now.UTC()
	if options.BatchSize <= 0 {
		options.BatchSize = DefaultMaintenanceBatchSize
	}
	policy := DefaultRetentionPolicy()
	report := MaintenanceReport{
		Status:    "ok",
		CheckedAt: now,
		Policy:    policy,
		Cutoffs:   retentionCutoffs(now, policy),
	}
	budget := &maintenanceBudget{limit: options.MaxBatches}

	rawObservations, rawBatches, batchesProcessed, moreWork, err := s.deleteExpiredRaw(
		ctx,
		report.Cutoffs.RawBefore,
		report.Cutoffs.MinuteBefore,
		report.Cutoffs.TrendBefore,
		now,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.RawObservations = rawObservations
	report.Cleaned.RawBatches = rawBatches
	report.BatchesProcessed = batchesProcessed
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	minuteRows, minuteBatches, moreWork, err := s.deleteExpiredRows(
		ctx,
		"history_minute_summaries",
		"bucket_start",
		report.Cutoffs.MinuteBefore,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.MinuteSummaries = minuteRows
	report.BatchesProcessed += minuteBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	trendRows, trendBatches, moreWork, err := s.deleteExpiredRows(
		ctx,
		"history_five_minute_trends",
		"bucket_start",
		report.Cutoffs.TrendBefore,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.FiveMinuteTrends = trendRows
	report.BatchesProcessed += trendBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	gapRows, gapBatches, moreWork, err := s.deleteExpiredRows(
		ctx,
		"ingest_gaps",
		"collected_at",
		report.Cutoffs.EventBefore,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.IngestGaps = gapRows
	report.BatchesProcessed += gapBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	_, retiredBatches, moreWork, err := s.deleteExpiredRows(
		ctx,
		"batch_tombstones",
		"collected_at",
		report.Cutoffs.EventBefore,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.BatchesProcessed += retiredBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	eventCleaned, eventBatches, moreWork, err := s.deleteExpiredEvents(
		ctx,
		report.Cutoffs.EventBefore,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.Events = eventCleaned.Events
	report.Cleaned.EventBranches = eventCleaned.EventBranches
	report.Cleaned.EventScenes = eventCleaned.EventScenes
	report.Cleaned.EventWindows = eventCleaned.EventWindows
	report.Cleaned.EventTimeline = eventCleaned.EventTimeline
	report.Cleaned.NotificationIntents = eventCleaned.NotificationIntents
	report.BatchesProcessed += eventBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	templates, sources, dictionaryBatches, moreWork, err := s.garbageCollectDictionaries(
		ctx,
		options.BatchSize,
		budget,
	)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Cleaned.Templates = templates
	report.Cleaned.Sources = sources
	report.BatchesProcessed += dictionaryBatches
	if moreWork {
		return s.finishPartialMaintenance(ctx, now, report)
	}

	if strings.ToLower(strings.TrimSpace(options.CheckpointMode)) != "none" {
		mode := checkpointMode(options.CheckpointMode)
		checkpoint, err := s.walCheckpoint(ctx, mode)
		if err != nil {
			return MaintenanceReport{}, err
		}
		report.Storage.Checkpoint = &checkpoint
		if err := s.saveMaintenanceState(ctx, now, checkpoint); err != nil {
			return MaintenanceReport{}, err
		}
	} else if err := s.saveMaintenanceRun(ctx, now); err != nil {
		return MaintenanceReport{}, err
	}

	remaining, err := s.readRemainingCounts(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Remaining = remaining
	storage, lastRunAt, err := s.readStorageStatus(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Storage = storage
	if report.Storage.Checkpoint == nil {
		report.Storage.Checkpoint = checkpointFromState(ctx, s.db)
	}
	report.LastRunAt = lastRunAt
	return report, nil
}

type maintenanceBudget struct {
	limit int
	used  int
}

func (b *maintenanceBudget) exhausted() bool {
	return b != nil && b.limit > 0 && b.used >= b.limit
}

func (b *maintenanceBudget) consume() {
	if b != nil {
		b.used++
	}
}

func (s *Store) finishPartialMaintenance(
	ctx context.Context,
	now time.Time,
	report MaintenanceReport,
) (MaintenanceReport, error) {
	report.MoreWork = true
	if err := s.saveMaintenanceRun(ctx, now); err != nil {
		return MaintenanceReport{}, err
	}
	remaining, err := s.readRemainingCounts(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Remaining = remaining
	storage, lastRunAt, err := s.readStorageStatus(ctx)
	if err != nil {
		return MaintenanceReport{}, err
	}
	report.Storage = storage
	report.LastRunAt = lastRunAt
	return report, nil
}

func (s *Store) RunMaintenanceLoop(
	ctx context.Context,
	options MaintenanceLoopOptions,
) error {
	interval := options.Interval
	if interval <= 0 {
		interval = DefaultMaintenanceInterval
	}
	now := options.Now
	if now == nil {
		now = s.now
	}
	tickerFactory := options.Ticker
	if tickerFactory == nil {
		tickerFactory = func(duration time.Duration) (<-chan time.Time, func()) {
			ticker := time.NewTicker(duration)
			return ticker.C, ticker.Stop
		}
	}
	ticks, stop := tickerFactory(interval)
	defer stop()
	run := func() error {
		report, err := s.RunMaintenance(ctx, MaintenanceOptions{
			Now:       now(),
			BatchSize: options.BatchSize,
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if options.OnRun != nil {
			options.OnRun(report)
		}
		return nil
	}
	if err := run(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-ticks:
			if !ok {
				return nil
			}
			if err := run(); err != nil {
				return err
			}
		}
	}
}

func recordExpiredBatchTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	batch protocol.Batch,
	receivedAt time.Time,
) (time.Time, bool, error) {
	age := receivedAt.UTC().Sub(batch.CollectedAt.UTC())
	reason := "raw_sample_expired"
	if age > EventRetention {
		reason = "batch_expired"
	} else if age > MinuteSummaryRetention {
		reason = "minute_summary_expired"
	}
	result, err := tx.ExecContext(
		ctx,
		`INSERT INTO ingest_gaps (
			instance_id, capture_generation, sequence, collected_at,
			received_at, reason, quality_status, quality_flags
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(instance_id, capture_generation, sequence) DO NOTHING`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
		batch.CollectedAt.UTC().UnixNano(),
		receivedAt.UTC().UnixNano(),
		reason,
		batch.Quality.Status,
		mustJSONStringList(batch.Quality.Flags),
	)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("record expired batch gap: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return time.Time{}, false, err
	}
	if affected > 0 {
		return receivedAt.UTC(), false, nil
	}
	var existingReceivedAt int64
	err = tx.QueryRowContext(
		ctx,
		`SELECT received_at
		 FROM ingest_gaps
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
	).Scan(&existingReceivedAt)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read existing expired batch: %w", err)
	}
	return time.Unix(0, existingReceivedAt).UTC(), true, nil
}

func retentionCutoffs(now time.Time, policy RetentionPolicy) LayerCutoffs {
	eventBefore := now.Add(-policy.TrendsAndEvents)
	return LayerCutoffs{
		RawBefore:    now.Add(-policy.Raw),
		MinuteBefore: now.Add(-policy.MinuteSummaries),
		TrendBefore:  eventBefore,
		EventBefore:  eventBefore,
	}
}

func (s *Store) deleteExpiredRaw(
	ctx context.Context,
	cutoff time.Time,
	minuteCutoff time.Time,
	trendCutoff time.Time,
	now time.Time,
	batchSize int,
	budget *maintenanceBudget,
) (int64, int64, int, bool, error) {
	var observations, batches int64
	transactions := 0
	for {
		if err := ctx.Err(); err != nil {
			return observations, batches, transactions, false, err
		}
		if budget.exhausted() {
			more, err := s.hasExpiredRaw(ctx, cutoff)
			return observations, batches, transactions, more, err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return observations, batches, transactions, false, err
		}
		if err := s.backfillRawPageTx(
			ctx,
			tx,
			cutoff,
			minuteCutoff,
			trendCutoff,
			now,
			batchSize,
		); err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, err
		}
		result, err := tx.ExecContext(
			ctx,
			`DELETE FROM batch_observations
			 WHERE rowid IN (
			   SELECT bo.rowid
			   FROM batch_observations bo
			   WHERE bo.collected_at < ?
			   ORDER BY bo.collected_at
			   LIMIT ?
			 )`,
			cutoff.UTC().UnixNano(),
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, fmt.Errorf("delete raw observations: %w", err)
		}
		removedObservations, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, err
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO batch_tombstones (
				instance_id, capture_generation, sequence,
				collected_at, received_at
			 )
			 SELECT instance_id, capture_generation, sequence,
			        collected_at, received_at
			 FROM batches
			 WHERE rowid IN (
			   SELECT rowid
			   FROM batches
			   WHERE collected_at < ?
			   ORDER BY collected_at
			   LIMIT ?
			 )
			 ON CONFLICT(instance_id, capture_generation, sequence)
			 DO NOTHING`,
			cutoff.UTC().UnixNano(),
			batchSize,
		); err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, fmt.Errorf("record retired batches: %w", err)
		}
		result, err = tx.ExecContext(
			ctx,
			`DELETE FROM batches
			 WHERE rowid IN (
			   SELECT rowid
			   FROM batches
			   WHERE collected_at < ?
			   ORDER BY collected_at
			   LIMIT ?
			 )`,
			cutoff.UTC().UnixNano(),
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, fmt.Errorf("delete raw batches: %w", err)
		}
		removedBatches, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return observations, batches, transactions, false, err
		}
		if err := tx.Commit(); err != nil {
			return observations, batches, transactions, false, err
		}
		observations += removedObservations
		batches += removedBatches
		if removedObservations == 0 && removedBatches == 0 {
			break
		}
		budget.consume()
		transactions++
	}
	return observations, batches, transactions, false, nil
}

func (s *Store) backfillRawPageTx(
	ctx context.Context,
	tx *sql.Tx,
	rawCutoff time.Time,
	minuteCutoff time.Time,
	trendCutoff time.Time,
	now time.Time,
	batchSize int,
) error {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT b.instance_id, i.target_database, b.collected_at
		 FROM batches b
		 JOIN instances i ON i.id = b.instance_id
		 WHERE b.collected_at < ?
		   AND b.collected_at >= ?
		 ORDER BY b.collected_at
		 LIMIT ?`,
		rawCutoff.UTC().UnixNano(),
		trendCutoff.UTC().UnixNano(),
		batchSize,
	)
	if err != nil {
		return err
	}
	type bucketKey struct {
		instanceID string
		targetDB   string
		bucket     int64
		layer      HistoryLayer
	}
	keys := map[bucketKey]struct{}{}
	for rows.Next() {
		var instanceID, targetDatabase string
		var collectedAt int64
		if err := rows.Scan(
			&instanceID,
			&targetDatabase,
			&collectedAt,
		); err != nil {
			_ = rows.Close()
			return err
		}
		collected := time.Unix(0, collectedAt).UTC()
		minuteBucket := collected.Truncate(time.Minute)
		if !minuteBucket.Before(minuteCutoff.UTC()) {
			keys[bucketKey{
				instanceID: instanceID,
				targetDB:   targetDatabase,
				bucket:     minuteBucket.UnixNano(),
				layer:      HistoryMinute,
			}] = struct{}{}
		}
		trendBucket := collected.Truncate(5 * time.Minute)
		if !trendBucket.Before(trendCutoff.UTC()) {
			keys[bucketKey{
				instanceID: instanceID,
				targetDB:   targetDatabase,
				bucket:     trendBucket.UnixNano(),
				layer:      HistoryFiveMinute,
			}] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for key := range keys {
		if err := s.backfillRawBucketTx(
			ctx,
			tx,
			key.instanceID,
			key.targetDB,
			time.Unix(0, key.bucket).UTC(),
			key.layer,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) backfillRawBucketTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	bucketStart time.Time,
	layer HistoryLayer,
	now time.Time,
) error {
	table := historyTable(layer)
	var exists int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM `+table+`
		   WHERE instance_id = ?
		     AND bucket_start = ?
		     AND category <> ?
		 )`,
		instanceID,
		bucketStart.UTC().UnixNano(),
		string(HistoryEvent),
	).Scan(&exists); err != nil {
		return err
	}
	if exists != 0 {
		return nil
	}
	return s.materializeRawBucketTx(
		ctx,
		tx,
		instanceID,
		targetDatabase,
		bucketStart,
		layer,
		now,
	)
}

func (s *Store) hasExpiredRaw(ctx context.Context, cutoff time.Time) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM batches WHERE collected_at < ?
		 )`,
		cutoff.UTC().UnixNano(),
	).Scan(&exists)
	return exists != 0, err
}

func (s *Store) hasExpiredRows(
	ctx context.Context,
	table string,
	timeColumn string,
	cutoff time.Time,
) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM `+table+`
		   WHERE `+timeColumn+` < ?
		 )`,
		cutoff.UTC().UnixNano(),
	).Scan(&exists)
	return exists != 0, err
}

func (s *Store) readRemainingCounts(ctx context.Context) (RemainingCounts, error) {
	var result RemainingCounts
	counts := []struct {
		query  string
		target *int64
	}{
		{`SELECT COUNT(*) FROM batches`, &result.RawBatches},
		{`SELECT COUNT(*) FROM batch_observations`, &result.RawObservations},
		{`SELECT COUNT(*) FROM ingest_gaps`, &result.IngestGaps},
		{`SELECT COUNT(*) FROM history_minute_summaries`, &result.MinuteSummaries},
		{`SELECT COUNT(*) FROM history_five_minute_trends`, &result.FiveMinuteTrends},
		{`SELECT COUNT(*) FROM events`, &result.Events},
		{`SELECT COUNT(*) FROM event_branches`, &result.EventBranches},
		{`SELECT COUNT(*) FROM event_scenes`, &result.EventScenes},
		{`SELECT COUNT(*) FROM event_windows`, &result.EventWindows},
		{`SELECT COUNT(*) FROM event_timeline`, &result.EventTimeline},
		{`SELECT COUNT(*) FROM event_notification_intents`, &result.NotificationIntents},
		{`SELECT COUNT(*) FROM templates`, &result.Templates},
		{`SELECT COUNT(*) FROM sources`, &result.Sources},
	}
	for _, item := range counts {
		if err := s.db.QueryRowContext(ctx, item.query).Scan(item.target); err != nil {
			return RemainingCounts{}, err
		}
	}
	return result, nil
}

func (s *Store) deleteExpiredRows(
	ctx context.Context,
	table string,
	timeColumn string,
	cutoff time.Time,
	batchSize int,
	budget *maintenanceBudget,
) (int64, int, bool, error) {
	var removed int64
	transactions := 0
	for {
		if err := ctx.Err(); err != nil {
			return removed, transactions, false, err
		}
		if budget.exhausted() {
			more, err := s.hasExpiredRows(ctx, table, timeColumn, cutoff)
			return removed, transactions, more, err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return removed, transactions, false, err
		}
		result, err := tx.ExecContext(
			ctx,
			`DELETE FROM `+table+`
			 WHERE rowid IN (
			   SELECT rowid FROM `+table+`
			   WHERE `+timeColumn+` < ?
			   ORDER BY `+timeColumn+`
			   LIMIT ?
			 )`,
			cutoff.UTC().UnixNano(),
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return removed, transactions, false, fmt.Errorf("delete expired %s: %w", table, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return removed, transactions, false, err
		}
		if err := tx.Commit(); err != nil {
			return removed, transactions, false, err
		}
		if affected == 0 {
			break
		}
		budget.consume()
		removed += affected
		transactions++
	}
	return removed, transactions, false, nil
}

func (s *Store) garbageCollectDictionaries(
	ctx context.Context,
	batchSize int,
	budget *maintenanceBudget,
) (int64, int64, int, bool, error) {
	var templates, sources int64
	transactions := 0
	for {
		if err := ctx.Err(); err != nil {
			return templates, sources, transactions, false, err
		}
		if budget.exhausted() {
			more, err := s.hasUnreferencedDictionaries(ctx)
			return templates, sources, transactions, more, err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return templates, sources, transactions, false, err
		}
		removedTemplates, removedSources, err := s.garbageCollectDictionariesTx(
			ctx,
			tx,
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return templates, sources, transactions, false, err
		}
		if err := tx.Commit(); err != nil {
			return templates, sources, transactions, false, err
		}
		if removedTemplates == 0 && removedSources == 0 {
			break
		}
		budget.consume()
		templates += removedTemplates
		sources += removedSources
		transactions++
	}
	return templates, sources, transactions, false, nil
}

func (s *Store) deleteExpiredEvents(
	ctx context.Context,
	cutoff time.Time,
	batchSize int,
	budget *maintenanceBudget,
) (CleanedRows, int, bool, error) {
	var cleaned CleanedRows
	transactions := 0
	cutoffNS := cutoff.UTC().UnixNano()
	for {
		if err := ctx.Err(); err != nil {
			return cleaned, transactions, false, err
		}
		if budget.exhausted() {
			more, err := s.hasExpiredEventsCleanup(ctx, cutoff)
			return cleaned, transactions, more, err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return cleaned, transactions, false, err
		}
		rows, err := tx.QueryContext(
			ctx,
			`SELECT id
			 FROM events
			 WHERE COALESCE(recovered_at, started_at) < ?
			 ORDER BY COALESCE(recovered_at, started_at), id
			 LIMIT ?`,
			cutoffNS,
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return cleaned, transactions, false, err
		}
		ids := []string{}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				_ = tx.Rollback()
				return cleaned, transactions, false, err
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			return cleaned, transactions, false, err
		}
		if err := rows.Close(); err != nil {
			_ = tx.Rollback()
			return cleaned, transactions, false, err
		}
		if len(ids) == 0 {
			_ = tx.Rollback()
			break
		}
		args := make([]any, 0, len(ids))
		for _, id := range ids {
			args = append(args, id)
		}
		inClause := questionMarks(len(ids))
		deleteChildren := []struct {
			query  string
			target *int64
		}{
			{
				`DELETE FROM event_branches WHERE event_id IN (` + inClause + `)`,
				&cleaned.EventBranches,
			},
			{
				`DELETE FROM event_windows WHERE event_id IN (` + inClause + `)`,
				&cleaned.EventWindows,
			},
			{
				`DELETE FROM event_notification_intents WHERE event_id IN (` + inClause + `)`,
				&cleaned.NotificationIntents,
			},
			{
				`DELETE FROM event_timeline WHERE event_id IN (` + inClause + `)`,
				&cleaned.EventTimeline,
			},
			{
				`DELETE FROM event_scenes WHERE event_id IN (` + inClause + `)`,
				&cleaned.EventScenes,
			},
		}
		for _, item := range deleteChildren {
			result, err := tx.ExecContext(ctx, item.query, args...)
			if err != nil {
				_ = tx.Rollback()
				return cleaned, transactions, false, err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				_ = tx.Rollback()
				return cleaned, transactions, false, err
			}
			*item.target += affected
		}
		result, err := tx.ExecContext(
			ctx,
			`DELETE FROM events WHERE id IN (`+inClause+`)`,
			args...,
		)
		if err != nil {
			_ = tx.Rollback()
			return cleaned, transactions, false, err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return cleaned, transactions, false, err
		}
		cleaned.Events += affected
		if err := tx.Commit(); err != nil {
			return cleaned, transactions, false, err
		}
		budget.consume()
		transactions++
	}

	orphanTimeline, timelineBatches, more, err := s.deleteOrphanEventRows(
		ctx,
		"event_timeline",
		"at",
		cutoff,
		batchSize,
		budget,
	)
	if err != nil {
		return cleaned, transactions, false, err
	}
	cleaned.EventTimeline += orphanTimeline
	transactions += timelineBatches
	if more {
		return cleaned, transactions, true, nil
	}
	orphanScenes, sceneBatches, more, err := s.deleteOrphanEventRows(
		ctx,
		"event_scenes",
		"triggered_at",
		cutoff,
		batchSize,
		budget,
	)
	if err != nil {
		return cleaned, transactions, false, err
	}
	cleaned.EventScenes += orphanScenes
	transactions += sceneBatches
	if more {
		return cleaned, transactions, true, nil
	}
	orphanIntents, intentBatches, more, err := s.deleteOrphanEventRows(
		ctx,
		"event_notification_intents",
		"observed_at",
		cutoff,
		batchSize,
		budget,
	)
	if err != nil {
		return cleaned, transactions, false, err
	}
	cleaned.NotificationIntents += orphanIntents
	transactions += intentBatches
	return cleaned, transactions, more, nil
}

func (s *Store) deleteOrphanEventRows(
	ctx context.Context,
	table string,
	timeColumn string,
	cutoff time.Time,
	batchSize int,
	budget *maintenanceBudget,
) (int64, int, bool, error) {
	var removed int64
	transactions := 0
	for {
		if err := ctx.Err(); err != nil {
			return removed, transactions, false, err
		}
		if budget.exhausted() {
			more, err := s.hasExpiredOrphanEventRows(ctx, table, timeColumn, cutoff)
			return removed, transactions, more, err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return removed, transactions, false, err
		}
		result, err := tx.ExecContext(
			ctx,
			`DELETE FROM `+table+`
			 WHERE rowid IN (
			   SELECT rowid FROM `+table+`
			   WHERE `+timeColumn+` < ?
			     AND (event_id IS NULL OR event_id NOT IN (SELECT id FROM events))
			   ORDER BY `+timeColumn+`
			   LIMIT ?
			 )`,
			cutoff.UTC().UnixNano(),
			batchSize,
		)
		if err != nil {
			_ = tx.Rollback()
			return removed, transactions, false, err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			_ = tx.Rollback()
			return removed, transactions, false, err
		}
		if err := tx.Commit(); err != nil {
			return removed, transactions, false, err
		}
		if affected == 0 {
			break
		}
		budget.consume()
		removed += affected
		transactions++
	}
	return removed, transactions, false, nil
}

func (s *Store) hasExpiredEventsCleanup(ctx context.Context, cutoff time.Time) (bool, error) {
	cutoffNS := cutoff.UTC().UnixNano()
	queries := []string{
		`SELECT EXISTS(
		   SELECT 1 FROM events
		   WHERE COALESCE(recovered_at, started_at) < ?
		 )`,
		`SELECT EXISTS(
		   SELECT 1 FROM event_timeline
		   WHERE at < ?
		     AND (event_id IS NULL OR event_id NOT IN (SELECT id FROM events))
		 )`,
		`SELECT EXISTS(
		   SELECT 1 FROM event_scenes
		   WHERE triggered_at < ?
		     AND (event_id IS NULL OR event_id NOT IN (SELECT id FROM events))
		 )`,
		`SELECT EXISTS(
		   SELECT 1 FROM event_notification_intents
		   WHERE observed_at < ?
		     AND (event_id IS NULL OR event_id NOT IN (SELECT id FROM events))
		 )`,
	}
	for _, query := range queries {
		var exists int
		if err := s.db.QueryRowContext(ctx, query, cutoffNS).Scan(&exists); err != nil {
			return false, err
		}
		if exists != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) hasExpiredOrphanEventRows(
	ctx context.Context,
	table string,
	timeColumn string,
	cutoff time.Time,
) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
		   SELECT 1 FROM `+table+`
		   WHERE `+timeColumn+` < ?
		     AND (event_id IS NULL OR event_id NOT IN (SELECT id FROM events))
		 )`,
		cutoff.UTC().UnixNano(),
	).Scan(&exists)
	return exists != 0, err
}

func (s *Store) hasUnreferencedDictionaries(ctx context.Context) (bool, error) {
	queries := []string{
		`SELECT EXISTS(
		   SELECT 1 FROM templates candidate
		   WHERE NOT EXISTS (
		     SELECT 1 FROM history_minute_summaries h
		     WHERE h.template_id = candidate.id
		   ) AND NOT EXISTS (
		     SELECT 1 FROM history_five_minute_trends h
		     WHERE h.template_id = candidate.id
		   ) AND NOT EXISTS (
		     SELECT 1 FROM event_templates r
		     WHERE r.template_id = candidate.id
		   )
		 )`,
		`SELECT EXISTS(
		   SELECT 1 FROM sources candidate
		   WHERE NOT EXISTS (
		     SELECT 1 FROM history_minute_summaries h
		     WHERE h.source_id = candidate.id
		   ) AND NOT EXISTS (
		     SELECT 1 FROM history_five_minute_trends h
		     WHERE h.source_id = candidate.id
		   ) AND NOT EXISTS (
		     SELECT 1 FROM event_sources r
		     WHERE r.source_id = candidate.id
		   )
		 )`,
	}
	for _, query := range queries {
		var exists int
		if err := s.db.QueryRowContext(ctx, query).Scan(&exists); err != nil {
			return false, err
		}
		if exists != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) readStorageStatus(
	ctx context.Context,
) (StorageStatus, *time.Time, error) {
	var storage StorageStatus
	databaseSize, err := fileSize(s.databasePath)
	if err != nil {
		return StorageStatus{}, nil, err
	}
	walSize, err := fileSize(s.databasePath + "-wal")
	if err != nil {
		return StorageStatus{}, nil, err
	}
	storage.DatabaseBytes = databaseSize
	storage.WALBytes = walSize
	if err := s.db.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&storage.PageSize); err != nil {
		return StorageStatus{}, nil, err
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&storage.PageCount); err != nil {
		return StorageStatus{}, nil, err
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&storage.FreePages); err != nil {
		return StorageStatus{}, nil, err
	}
	free, err := s.diskFree(filepath.Dir(s.databasePath))
	if err == nil {
		storage.DiskFreeBytes = free
		storage.DiskFreeKnown = true
	}
	var lastRunAt sql.NullInt64
	var mode string
	var busy, logFrames, checkpointed int64
	err = s.db.QueryRowContext(
		ctx,
		`SELECT last_run_at, checkpoint_mode, checkpoint_busy,
		        checkpoint_log, checkpointed
		 FROM maintenance_state
		 WHERE id = 1`,
	).Scan(&lastRunAt, &mode, &busy, &logFrames, &checkpointed)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return StorageStatus{}, nil, err
	}
	if err == nil && mode != "" {
		storage.Checkpoint = &CheckpointStatus{
			Mode:              mode,
			Busy:              busy,
			LogFrames:         logFrames,
			CheckpointedPages: checkpointed,
		}
	}
	var lastRun *time.Time
	if lastRunAt.Valid {
		value := time.Unix(0, lastRunAt.Int64).UTC()
		lastRun = &value
	}
	return storage, lastRun, nil
}

func checkpointFromState(ctx context.Context, db *sql.DB) *CheckpointStatus {
	var mode string
	var busy, logFrames, checkpointed int64
	err := db.QueryRowContext(
		ctx,
		`SELECT checkpoint_mode, checkpoint_busy,
		        checkpoint_log, checkpointed
		 FROM maintenance_state
		 WHERE id = 1`,
	).Scan(&mode, &busy, &logFrames, &checkpointed)
	if err != nil || mode == "" {
		return nil
	}
	return &CheckpointStatus{
		Mode:              mode,
		Busy:              busy,
		LogFrames:         logFrames,
		CheckpointedPages: checkpointed,
	}
}

func checkpointMode(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "truncate":
		return "TRUNCATE"
	case "full":
		return "FULL"
	default:
		return "PASSIVE"
	}
}

func (s *Store) walCheckpoint(
	ctx context.Context,
	mode string,
) (CheckpointStatus, error) {
	var busy, logFrames, checkpointed int64
	err := s.db.QueryRowContext(
		ctx,
		`PRAGMA wal_checkpoint(`+mode+`)`,
	).Scan(&busy, &logFrames, &checkpointed)
	if err != nil {
		return CheckpointStatus{}, fmt.Errorf("checkpoint WAL: %w", err)
	}
	return CheckpointStatus{
		Mode:              mode,
		Busy:              busy,
		LogFrames:         logFrames,
		CheckpointedPages: checkpointed,
	}, nil
}

func (s *Store) saveMaintenanceState(
	ctx context.Context,
	now time.Time,
	checkpoint CheckpointStatus,
) error {
	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO maintenance_state (
			id, last_run_at, checkpoint_mode, checkpoint_busy,
			checkpoint_log, checkpointed, updated_at
		) VALUES (1, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_run_at = excluded.last_run_at,
			checkpoint_mode = excluded.checkpoint_mode,
			checkpoint_busy = excluded.checkpoint_busy,
			checkpoint_log = excluded.checkpoint_log,
			checkpointed = excluded.checkpointed,
			updated_at = excluded.updated_at`,
		now.UTC().UnixNano(),
		checkpoint.Mode,
		checkpoint.Busy,
		checkpoint.LogFrames,
		checkpoint.CheckpointedPages,
		now.UTC().UnixNano(),
	)
	return err
}

func (s *Store) saveMaintenanceRun(ctx context.Context, now time.Time) error {
	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO maintenance_state (id, last_run_at, updated_at)
		 VALUES (1, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   last_run_at = excluded.last_run_at,
		   updated_at = excluded.updated_at`,
		now.UTC().UnixNano(),
		now.UTC().UnixNano(),
	)
	return err
}

func fileSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
