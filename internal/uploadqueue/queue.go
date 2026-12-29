package uploadqueue

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"mysql-load-monitor/internal/protocol"

	_ "modernc.org/sqlite"
)

const (
	DefaultMaxAge           = 24 * time.Hour
	DefaultMaxBytes         = int64(256 << 20)
	DefaultDiskReserveBytes = uint64(256 << 20)
)

var (
	ErrInvalidOptions   = errors.New("uploadqueue: invalid options")
	ErrInvalidBatch     = errors.New("uploadqueue: invalid batch")
	ErrIdentityConflict = errors.New("uploadqueue: batch identity conflict")
	ErrQueueBlocked     = errors.New("uploadqueue: disk reserve reached")
)

type Class string

const (
	ClassNormal       Class = "normal"
	ClassEventSummary Class = "event_summary"
)

type Lane string

const (
	LaneLive     Lane = "live"
	LaneBackfill Lane = "backfill"
)

type EnqueueOptions struct {
	Class Class
	Lane  Lane
}

type EnqueueResult struct {
	Accepted  bool
	Duplicate bool
	GapReason GapReason
}

type GapReason string

const (
	GapReasonMaxAge          GapReason = "max_age"
	GapReasonMaxBytes        GapReason = "max_bytes"
	GapReasonDiskReserve     GapReason = "disk_reserve"
	GapReasonDiskUnavailable GapReason = "disk_unavailable"
)

type Gap struct {
	Reason  GapReason `json:"reason"`
	Class   Class     `json:"class"`
	Count   int64     `json:"count"`
	Bytes   int64     `json:"bytes"`
	FirstAt time.Time `json:"first_at"`
	LastAt  time.Time `json:"last_at"`
}

type Stats struct {
	Pending           int64
	Bytes             int64
	Normal            int64
	EventSummary      int64
	Blocked           bool
	MaxAge            time.Duration
	MaxBytes          int64
	DiskReserveBytes  uint64
	OldestCollectedAt *time.Time
	NewestCollectedAt *time.Time
}

type Item struct {
	Batch      protocol.Batch
	Encoded    []byte
	Class      Class
	Lane       Lane
	EnqueuedAt time.Time
}

type Config struct {
	Path             string
	MaxAge           time.Duration
	MaxBytes         int64
	DiskReserveBytes uint64
	Now              func() time.Time
	DiskFree         func(path string) (uint64, error)
}

type Queue struct {
	mu       sync.Mutex
	db       *sql.DB
	path     string
	dir      string
	maxAge   time.Duration
	maxBytes int64
	reserve  uint64
	now      func() time.Time
	diskFree func(path string) (uint64, error)
	closed   bool
}

func Open(config Config) (*Queue, error) {
	if strings.TrimSpace(config.Path) == "" {
		return nil, ErrInvalidOptions
	}
	if config.MaxAge < 0 || config.MaxBytes < 0 {
		return nil, ErrInvalidOptions
	}
	if config.MaxAge == 0 {
		config.MaxAge = DefaultMaxAge
	}
	if config.MaxBytes == 0 {
		config.MaxBytes = DefaultMaxBytes
	}
	if config.DiskReserveBytes == 0 {
		config.DiskReserveBytes = DefaultDiskReserveBytes
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.DiskFree == nil {
		config.DiskFree = defaultDiskFree
	}
	absolute, err := filepath.Abs(config.Path)
	if err != nil {
		return nil, fmt.Errorf("uploadqueue: resolve path: %w", err)
	}
	dir := filepath.Dir(absolute)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("uploadqueue: create directory: %w", err)
	}
	dsn := "file:" + filepath.ToSlash(absolute) +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("uploadqueue: open database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	statements := []string{
		`CREATE TABLE IF NOT EXISTS upload_queue_items (
			instance_id TEXT NOT NULL,
			capture_generation TEXT NOT NULL,
			sequence INTEGER NOT NULL CHECK(sequence > 0),
			collected_at_ns INTEGER NOT NULL,
			lane INTEGER NOT NULL CHECK(lane IN (0, 1)),
			class INTEGER NOT NULL CHECK(class IN (0, 1)),
			encoded_batch BLOB NOT NULL,
			size_bytes INTEGER NOT NULL CHECK(size_bytes >= 0),
			enqueued_at_ns INTEGER NOT NULL,
			PRIMARY KEY (instance_id, capture_generation, sequence)
		)`,
		`CREATE INDEX IF NOT EXISTS upload_queue_priority_idx
		 ON upload_queue_items (lane DESC, class DESC, collected_at_ns DESC, sequence DESC)`,
		`CREATE INDEX IF NOT EXISTS upload_queue_age_idx
		 ON upload_queue_items (collected_at_ns)`,
		`CREATE TABLE IF NOT EXISTS upload_queue_gaps (
			reason TEXT NOT NULL,
			class INTEGER NOT NULL CHECK(class IN (0, 1)),
			count INTEGER NOT NULL,
			bytes INTEGER NOT NULL,
			first_at_ns INTEGER NOT NULL,
			last_at_ns INTEGER NOT NULL,
			PRIMARY KEY (reason, class)
		)`,
		`CREATE TABLE IF NOT EXISTS upload_queue_state (
			id INTEGER PRIMARY KEY CHECK(id = 1),
			blocked INTEGER NOT NULL CHECK(blocked IN (0, 1))
		)`,
		`INSERT OR IGNORE INTO upload_queue_state (id, blocked) VALUES (1, 0)`,
	}
	for _, statement := range statements {
		if _, err := db.Exec(statement); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("uploadqueue: initialize schema: %w", err)
		}
	}
	return &Queue{
		db:       db,
		path:     absolute,
		dir:      dir,
		maxAge:   config.MaxAge,
		maxBytes: config.MaxBytes,
		reserve:  config.DiskReserveBytes,
		now:      config.Now,
		diskFree: config.DiskFree,
	}, nil
}

func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	return q.db.Close()
}

func (q *Queue) Enqueue(
	ctx context.Context,
	batch protocol.Batch,
	options EnqueueOptions,
) (EnqueueResult, error) {
	normalizedOptions, err := normalizeOptions(options)
	if err != nil {
		return EnqueueResult{}, err
	}
	normalizedBatch, encoded, err := validateBatch(batch, q.now())
	if err != nil {
		return EnqueueResult{}, err
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return EnqueueResult{}, sql.ErrConnDone
	}
	now := q.now().UTC()
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return EnqueueResult{}, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err := q.pruneTx(ctx, tx, now); err != nil {
		return EnqueueResult{}, err
	}

	var existing []byte
	err = tx.QueryRowContext(
		ctx,
		`SELECT encoded_batch
		 FROM upload_queue_items
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		normalizedBatch.InstanceID,
		normalizedBatch.CaptureGeneration,
		normalizedBatch.Sequence,
	).Scan(&existing)
	switch {
	case err == nil:
		if !bytes.Equal(existing, encoded) {
			return EnqueueResult{}, ErrIdentityConflict
		}
		if err := tx.Commit(); err != nil {
			return EnqueueResult{}, err
		}
		return EnqueueResult{Duplicate: true}, nil
	case !errors.Is(err, sql.ErrNoRows):
		return EnqueueResult{}, err
	}

	size := int64(len(encoded))
	classRankValue := classRank(normalizedOptions.Class)
	collectedAtNS := normalizedBatch.CollectedAt.UTC().UnixNano()
	laneRankValue := laneRank(normalizedOptions.Lane)
	enqueuedAtNS := now.UnixNano()
	if normalizedBatch.CollectedAt.UTC().UnixNano() < now.Add(-q.maxAge).UnixNano() {
		if err := recordGapTx(
			ctx,
			tx,
			GapReasonMaxAge,
			classRankValue,
			1,
			size,
			now,
		); err != nil {
			return EnqueueResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return EnqueueResult{}, err
		}
		return EnqueueResult{GapReason: GapReasonMaxAge}, nil
	}
	freeBytes, diskErr := q.diskFree(q.dir)
	if diskErr != nil || freeBytes < q.reserve {
		reason := GapReasonDiskReserve
		if diskErr != nil {
			reason = GapReasonDiskUnavailable
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE upload_queue_state SET blocked = 1 WHERE id = 1`,
		); err != nil {
			return EnqueueResult{}, err
		}
		if err := recordGapTx(
			ctx,
			tx,
			reason,
			classRankValue,
			1,
			size,
			now,
		); err != nil {
			return EnqueueResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return EnqueueResult{}, err
		}
		return EnqueueResult{GapReason: reason}, ErrQueueBlocked
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE upload_queue_state SET blocked = 0 WHERE id = 1`,
	); err != nil {
		return EnqueueResult{}, err
	}
	if size > q.maxBytes {
		if err := recordGapTx(
			ctx,
			tx,
			GapReasonMaxBytes,
			classRankValue,
			1,
			size,
			now,
		); err != nil {
			return EnqueueResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return EnqueueResult{}, err
		}
		return EnqueueResult{GapReason: GapReasonMaxBytes}, nil
	}

	var summaryBytes int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COALESCE(SUM(size_bytes), 0)
		 FROM upload_queue_items
		 WHERE class = 1`,
	).Scan(&summaryBytes); err != nil {
		return EnqueueResult{}, err
	}
	if classRankValue == classRank(ClassNormal) && summaryBytes+size > q.maxBytes {
		if err := recordGapTx(
			ctx,
			tx,
			GapReasonMaxBytes,
			classRankValue,
			1,
			size,
			now,
		); err != nil {
			return EnqueueResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return EnqueueResult{}, err
		}
		return EnqueueResult{GapReason: GapReasonMaxBytes}, nil
	}

	var totalBytes int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COALESCE(SUM(size_bytes), 0) FROM upload_queue_items`,
	).Scan(&totalBytes); err != nil {
		return EnqueueResult{}, err
	}
	if totalBytes+size > q.maxBytes {
		neededBytes := totalBytes + size - q.maxBytes
		where, args := evictableWhere(
			classRankValue,
			laneRankValue,
			collectedAtNS,
			normalizedBatch.Sequence,
			enqueuedAtNS,
		)
		var evictableBytes int64
		if err := tx.QueryRowContext(
			ctx,
			`SELECT COALESCE(SUM(size_bytes), 0)
			 FROM upload_queue_items
			 WHERE `+where,
			args...,
		).Scan(&evictableBytes); err != nil {
			return EnqueueResult{}, err
		}
		if evictableBytes < neededBytes {
			if err := recordGapTx(
				ctx,
				tx,
				GapReasonMaxBytes,
				classRankValue,
				1,
				size,
				now,
			); err != nil {
				return EnqueueResult{}, err
			}
			if err := tx.Commit(); err != nil {
				return EnqueueResult{}, err
			}
			return EnqueueResult{GapReason: GapReasonMaxBytes}, nil
		}
		for totalBytes+size > q.maxBytes {
			evicted, err := oldestEvictableTx(ctx, tx, where, args)
			if err != nil {
				return EnqueueResult{}, err
			}
			if _, err := tx.ExecContext(
				ctx,
				`DELETE FROM upload_queue_items
				 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
				evicted.instanceID,
				evicted.captureGeneration,
				evicted.sequence,
			); err != nil {
				return EnqueueResult{}, err
			}
			totalBytes -= evicted.size
			if err := recordGapTx(
				ctx,
				tx,
				GapReasonMaxBytes,
				evicted.classRank,
				1,
				evicted.size,
				now,
			); err != nil {
				return EnqueueResult{}, err
			}
		}
	}

	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO upload_queue_items (
			instance_id,
			capture_generation,
			sequence,
			collected_at_ns,
			lane,
			class,
			encoded_batch,
			size_bytes,
			enqueued_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		normalizedBatch.InstanceID,
		normalizedBatch.CaptureGeneration,
		normalizedBatch.Sequence,
		collectedAtNS,
		laneRankValue,
		classRankValue,
		encoded,
		size,
		enqueuedAtNS,
	)
	if err != nil {
		return EnqueueResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return EnqueueResult{}, err
	}
	return EnqueueResult{Accepted: true}, nil
}

func (q *Queue) Next(ctx context.Context) (Item, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return Item{}, false, sql.ErrConnDone
	}
	now := q.now().UTC()
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return Item{}, false, err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err := q.pruneTx(ctx, tx, now); err != nil {
		return Item{}, false, err
	}
	var (
		instanceID        string
		captureGeneration string
		sequence          int64
		lane              int
		class             int
		encoded           []byte
		enqueuedAtNS      int64
	)
	err = tx.QueryRowContext(
		ctx,
		`SELECT instance_id,
		        capture_generation,
		        sequence,
		        lane,
		        class,
		        encoded_batch,
		        enqueued_at_ns
		 FROM upload_queue_items
		 ORDER BY lane DESC, class DESC, collected_at_ns DESC, sequence DESC, enqueued_at_ns DESC
		 LIMIT 1`,
	).Scan(
		&instanceID,
		&captureGeneration,
		&sequence,
		&lane,
		&class,
		&encoded,
		&enqueuedAtNS,
	)
	if errors.Is(err, sql.ErrNoRows) {
		if err := tx.Commit(); err != nil {
			return Item{}, false, err
		}
		return Item{}, false, nil
	}
	if err != nil {
		return Item{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Item{}, false, err
	}
	batch, err := protocol.DecodeBatch(encoded, now)
	if err != nil {
		return Item{}, false, err
	}
	return Item{
		Batch:      batch,
		Encoded:    append([]byte(nil), encoded...),
		Class:      classFromRank(class),
		Lane:       laneFromRank(lane),
		EnqueuedAt: time.Unix(0, enqueuedAtNS).UTC(),
	}, true, nil
}

func (q *Queue) Prune(ctx context.Context) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return sql.ErrConnDone
	}
	return q.pruneLocked(ctx, q.now().UTC())
}

func (q *Queue) Stats(ctx context.Context) (Stats, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return Stats{}, sql.ErrConnDone
	}
	var stats Stats
	var oldest, newest sql.NullInt64
	err := q.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*),
		        COALESCE(SUM(size_bytes), 0),
		        COALESCE(SUM(CASE WHEN class = 0 THEN 1 ELSE 0 END), 0),
		        COALESCE(SUM(CASE WHEN class = 1 THEN 1 ELSE 0 END), 0),
		        MIN(collected_at_ns),
		        MAX(collected_at_ns)
		 FROM upload_queue_items`,
	).Scan(
		&stats.Pending,
		&stats.Bytes,
		&stats.Normal,
		&stats.EventSummary,
		&oldest,
		&newest,
	)
	if err != nil {
		return Stats{}, err
	}
	if oldest.Valid {
		value := time.Unix(0, oldest.Int64).UTC()
		stats.OldestCollectedAt = &value
	}
	if newest.Valid {
		value := time.Unix(0, newest.Int64).UTC()
		stats.NewestCollectedAt = &value
	}
	var blocked int
	if err := q.db.QueryRowContext(
		ctx,
		`SELECT blocked FROM upload_queue_state WHERE id = 1`,
	).Scan(&blocked); err != nil {
		return Stats{}, err
	}
	stats.Blocked = blocked != 0
	stats.MaxAge = q.maxAge
	stats.MaxBytes = q.maxBytes
	stats.DiskReserveBytes = q.reserve
	return stats, nil
}

func (q *Queue) Gaps(ctx context.Context) ([]Gap, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil, sql.ErrConnDone
	}
	rows, err := q.db.QueryContext(
		ctx,
		`SELECT reason, class, count, bytes, first_at_ns, last_at_ns
		 FROM upload_queue_gaps
		 ORDER BY first_at_ns, reason, class`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	gaps := make([]Gap, 0)
	for rows.Next() {
		var (
			reason   string
			class    int
			firstAt  int64
			lastAt   int64
			gapCount int64
			gapBytes int64
		)
		if err := rows.Scan(
			&reason,
			&class,
			&gapCount,
			&gapBytes,
			&firstAt,
			&lastAt,
		); err != nil {
			return nil, err
		}
		gaps = append(gaps, Gap{
			Reason:  GapReason(reason),
			Class:   classFromRank(class),
			Count:   gapCount,
			Bytes:   gapBytes,
			FirstAt: time.Unix(0, firstAt).UTC(),
			LastAt:  time.Unix(0, lastAt).UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return gaps, nil
}

func (q *Queue) Acknowledge(ctx context.Context, ack protocol.Ack) (bool, error) {
	if _, err := protocol.EncodeAck(ack); err != nil {
		return false, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false, sql.ErrConnDone
	}
	result, err := q.db.ExecContext(
		ctx,
		`DELETE FROM upload_queue_items
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		ack.InstanceID,
		ack.CaptureGeneration,
		ack.Sequence,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

func (q *Queue) pruneLocked(ctx context.Context, now time.Time) error {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	if err := q.pruneTx(ctx, tx, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (q *Queue) pruneTx(ctx context.Context, tx *sql.Tx, now time.Time) error {
	cutoff := now.Add(-q.maxAge).UnixNano()
	rows, err := tx.QueryContext(
		ctx,
		`SELECT class, COUNT(*), COALESCE(SUM(size_bytes), 0)
		 FROM upload_queue_items
		 WHERE collected_at_ns < ?
		 GROUP BY class`,
		cutoff,
	)
	if err != nil {
		return err
	}
	var expired []expiredGroup
	for rows.Next() {
		var group expiredGroup
		if err := rows.Scan(&group.classRank, &group.count, &group.bytes); err != nil {
			_ = rows.Close()
			return err
		}
		expired = append(expired, group)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(expired) == 0 {
		return nil
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM upload_queue_items WHERE collected_at_ns < ?`,
		cutoff,
	); err != nil {
		return err
	}
	for _, group := range expired {
		if err := recordGapTx(
			ctx,
			tx,
			GapReasonMaxAge,
			group.classRank,
			group.count,
			group.bytes,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

type expiredGroup struct {
	classRank int
	count     int64
	bytes     int64
}

type evictCandidate struct {
	instanceID        string
	captureGeneration string
	sequence          int64
	classRank         int
	size              int64
}

func oldestEvictableTx(
	ctx context.Context,
	tx *sql.Tx,
	where string,
	args []any,
) (evictCandidate, error) {
	query := `SELECT instance_id,
	                 capture_generation,
	                 sequence,
	                 class,
	                 size_bytes
	          FROM upload_queue_items
	          WHERE ` + where + `
	          ORDER BY class ASC, lane ASC, collected_at_ns ASC, sequence ASC, enqueued_at_ns ASC,
	                   instance_id ASC, capture_generation ASC
	          LIMIT 1`
	var candidate evictCandidate
	err := tx.QueryRowContext(ctx, query, args...).Scan(
		&candidate.instanceID,
		&candidate.captureGeneration,
		&candidate.sequence,
		&candidate.classRank,
		&candidate.size,
	)
	return candidate, err
}

func evictableWhere(
	incomingClassRank int,
	incomingLaneRank int,
	incomingCollectedAtNS int64,
	incomingSequence int64,
	incomingEnqueuedAtNS int64,
) (string, []any) {
	const lowerPriority = `(lane < ? OR (lane = ? AND (collected_at_ns < ? OR (collected_at_ns = ? AND (sequence < ? OR (sequence = ? AND enqueued_at_ns < ?))))))`
	prefix := `class = 0 AND `
	if incomingClassRank == classRank(ClassEventSummary) {
		prefix = `class = 0 OR `
	}
	return prefix + lowerPriority, []any{
		incomingLaneRank,
		incomingLaneRank,
		incomingCollectedAtNS,
		incomingCollectedAtNS,
		incomingSequence,
		incomingSequence,
		incomingEnqueuedAtNS,
	}
}

func recordGapTx(
	ctx context.Context,
	tx *sql.Tx,
	reason GapReason,
	classRank int,
	count int64,
	bytes int64,
	at time.Time,
) error {
	atNS := at.UTC().UnixNano()
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO upload_queue_gaps (
			reason, class, count, bytes, first_at_ns, last_at_ns
		) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(reason, class) DO UPDATE SET
			count = upload_queue_gaps.count + excluded.count,
			bytes = upload_queue_gaps.bytes + excluded.bytes,
			first_at_ns = MIN(upload_queue_gaps.first_at_ns, excluded.first_at_ns),
			last_at_ns = MAX(upload_queue_gaps.last_at_ns, excluded.last_at_ns)`,
		string(reason),
		classRank,
		count,
		bytes,
		atNS,
		atNS,
	)
	return err
}

func validateBatch(
	batch protocol.Batch,
	now time.Time,
) (protocol.Batch, []byte, error) {
	if batch.InstanceID == "" {
		return protocol.Batch{}, nil, ErrInvalidBatch
	}
	encoded, err := protocol.EncodeBatch(batch)
	if err != nil {
		return protocol.Batch{}, nil, ErrInvalidBatch
	}
	decoded, err := protocol.DecodeBatch(encoded, now)
	if err != nil {
		return protocol.Batch{}, nil, ErrInvalidBatch
	}
	return decoded, encoded, nil
}

func normalizeOptions(options EnqueueOptions) (EnqueueOptions, error) {
	if options.Class == "" {
		options.Class = ClassNormal
	}
	if options.Lane == "" {
		options.Lane = LaneLive
	}
	switch options.Class {
	case ClassNormal, ClassEventSummary:
	default:
		return EnqueueOptions{}, ErrInvalidOptions
	}
	switch options.Lane {
	case LaneLive, LaneBackfill:
	default:
		return EnqueueOptions{}, ErrInvalidOptions
	}
	return options, nil
}

func classRank(class Class) int {
	if class == ClassEventSummary {
		return 1
	}
	return 0
}

func classFromRank(rank int) Class {
	if rank == 1 {
		return ClassEventSummary
	}
	return ClassNormal
}

func laneRank(lane Lane) int {
	if lane == LaneLive {
		return 1
	}
	return 0
}

func laneFromRank(rank int) Lane {
	if rank == 1 {
		return LaneLive
	}
	return LaneBackfill
}
