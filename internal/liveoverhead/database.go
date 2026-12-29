package liveoverhead

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/measure"
	"mysql-load-monitor/internal/mysqlro"
)

const maxLiveAuditStatements = 4_096

const (
	liveAuditBeginQuery = `SELECT CAST(COALESCE(MAX(TIMER_START), 0) AS UNSIGNED)
FROM performance_schema.events_statements_history_long`
	liveAuditEndQuery = `SELECT e.SQL_TEXT
FROM performance_schema.events_statements_history_long e
JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID
WHERE t.PROCESSLIST_USER = ?
  AND e.TIMER_START IS NOT NULL
  AND e.TIMER_START > ?
  AND e.SQL_TEXT IS NOT NULL
ORDER BY e.TIMER_START, e.EVENT_ID
LIMIT ?`
)

type sqlDatabaseService struct {
	db             *sql.DB
	targetDatabase string
	collectorUser  string
	source         *mysqlro.SourceReader
	signal         *mysqlro.SignalReader
	digest         *mysqlro.DigestReader
	auditMarker    uint64
}

func newSQLDatabaseService(
	collectorDSN string,
	targetDatabase string,
) (*sqlDatabaseService, error) {
	parsed, err := mysql.ParseDSN(collectorDSN)
	if err != nil || strings.TrimSpace(parsed.User) == "" ||
		strings.TrimSpace(targetDatabase) == "" {
		return nil, measure.ErrInvalidConfig
	}
	db, err := mysqlro.Open(collectorDSN)
	if err != nil {
		return nil, measure.ErrInvalidConfig
	}
	return &sqlDatabaseService{
		db:             db,
		targetDatabase: targetDatabase,
		collectorUser:  parsed.User,
		source:         mysqlro.NewSourceReader(db),
		signal:         mysqlro.NewSignalReader(db),
		digest:         mysqlro.NewDigestReader(db),
	}, nil
}

func (s *sqlDatabaseService) Begin(ctx context.Context) error {
	err := s.db.QueryRowContext(ctx, liveAuditBeginQuery).Scan(&s.auditMarker)
	return err
}

func (s *sqlDatabaseService) StartCapture(
	ctx context.Context,
	mode measure.Mode,
) (func() error, error) {
	if mode == measure.ModeOff {
		return func() error { return nil }, nil
	}
	intervals, ok := liveCaptureIntervals(mode)
	if !ok {
		return nil, measure.ErrInvalidConfig
	}
	captureCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- s.captureLoop(captureCtx, intervals)
	}()
	return func() error {
		cancel()
		err := <-done
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}, nil
}

type liveCaptureCadence struct {
	source time.Duration
	signal time.Duration
	digest time.Duration
}

func liveCaptureIntervals(mode measure.Mode) (liveCaptureCadence, bool) {
	switch mode {
	case measure.ModeDatabaseNormal:
		return liveCaptureCadence{
			source: time.Second,
			signal: 5 * time.Second,
			digest: 10 * time.Second,
		}, true
	case measure.ModeDatabaseHigh:
		return liveCaptureCadence{
			source: 200 * time.Millisecond,
			signal: time.Second,
			digest: 2 * time.Second,
		}, true
	default:
		return liveCaptureCadence{}, false
	}
}

func (s *sqlDatabaseService) captureLoop(
	ctx context.Context,
	cadence liveCaptureCadence,
) error {
	intervals := [3]time.Duration{
		cadence.source,
		cadence.signal,
		cadence.digest,
	}
	next := [3]time.Time{
		time.Now(),
		time.Now(),
		time.Now(),
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := earliestLiveTask(next)
		wait := time.Until(next[index])
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return ctx.Err()
			case <-timer.C:
			}
		}
		var err error
		switch index {
		case 0:
			_, err = s.source.ReadSource(ctx, s.targetDatabase)
		case 1:
			_, err = s.signal.ReadSignal(ctx)
		case 2:
			_, err = s.digest.ReadDigest(ctx, s.targetDatabase)
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		next[index] = time.Now().Add(intervals[index])
	}
}

func earliestLiveTask(values [3]time.Time) int {
	index := 0
	for candidate := 1; candidate < len(values); candidate++ {
		if values[candidate].Before(values[index]) {
			index = candidate
		}
	}
	return index
}

func (s *sqlDatabaseService) End(
	ctx context.Context,
) (measure.QueryAuditRecord, error) {
	rows, err := s.db.QueryContext(
		ctx,
		liveAuditEndQuery,
		s.collectorUser,
		s.auditMarker,
		maxLiveAuditStatements+1,
	)
	if err != nil {
		return measure.QueryAuditRecord{}, err
	}
	defer rows.Close()

	evidence := make([]measure.RawAuditLine, 0, 128)
	unique := make([]string, 0, 32)
	seen := make(map[string]struct{}, 32)
	for rows.Next() {
		var text sql.NullString
		if err := rows.Scan(&text); err != nil {
			return measure.QueryAuditRecord{}, err
		}
		if !text.Valid || strings.TrimSpace(text.String) == "" {
			continue
		}
		if len(evidence) >= maxLiveAuditStatements {
			evidence = append(evidence, measure.RawAuditLine{
				Source:    measure.AuditSourcePerformanceSchema,
				Truncated: true,
			})
			break
		}
		evidence = append(evidence, measure.RawAuditLine{
			Source: measure.AuditSourcePerformanceSchema,
			Line:   text.String,
		})
		if _, exists := seen[text.String]; !exists {
			seen[text.String] = struct{}{}
			unique = append(unique, text.String)
		}
	}
	if err := rows.Err(); err != nil {
		return measure.QueryAuditRecord{}, err
	}
	for _, fixed := range []string{liveAuditBeginQuery, liveAuditEndQuery} {
		if _, exists := seen[fixed]; exists {
			continue
		}
		seen[fixed] = struct{}{}
		unique = append(unique, fixed)
	}

	return measure.AuditQueryBatch(measure.QueryAuditInput{
		Connections:           1,
		Templates:             len(unique),
		Statements:            unique,
		Evidence:              evidence,
		RequireServerEvidence: true,
	})
}

func (s *sqlDatabaseService) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
