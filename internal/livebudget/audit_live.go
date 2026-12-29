package livebudget

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/measure"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/workload"
)

const maxAuditEvidenceRows = 4_096

const (
	liveAuditBeginQuery = `SELECT CAST(COALESCE(MAX(TIMER_START), 0) AS UNSIGNED)
FROM performance_schema.events_statements_history_long`
	liveAuditEvidenceQuery = `SELECT e.THREAD_ID, t.PROCESSLIST_USER, e.SQL_TEXT
FROM performance_schema.events_statements_history_long e
JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID
WHERE t.PROCESSLIST_USER IN (?, ?)
  AND e.TIMER_START IS NOT NULL
  AND e.TIMER_START > ?
ORDER BY e.TIMER_START, e.EVENT_ID
LIMIT ?`
)

type AuditScaleOptions struct {
	CollectorDSN     string
	LoadDSN          string
	Database         string
	SmallConnections int
	SmallTemplates   int
	LargeConnections int
	LargeTemplates   int
	PressureInterval time.Duration
	StartupTimeout   time.Duration
	Dwell            time.Duration
}

type auditScaleDependencies struct {
	openCollector func(string) (*sql.DB, error)
	newPressure   func(AuditScaleOptions, int, int) PressureController
	wait          func(context.Context, time.Duration) error
}

func RunAuditScale(
	ctx context.Context,
	options AuditScaleOptions,
) (measure.QueryAuditRecord, error) {
	return runAuditScale(ctx, options, defaultAuditScaleDependencies())
}

func defaultAuditScaleDependencies() auditScaleDependencies {
	return auditScaleDependencies{
		openCollector: mysqlro.Open,
		newPressure: func(
			options AuditScaleOptions,
			connections,
			templates int,
		) PressureController {
			return newMySQLPressure(options.LoadDSN, PressureOptions{
				Connections:    connections,
				Templates:      templates,
				Interval:       options.PressureInterval,
				StartupTimeout: options.StartupTimeout,
			})
		},
		wait: waitAuditDwell,
	}
}

func runAuditScale(
	ctx context.Context,
	options AuditScaleOptions,
	dependencies auditScaleDependencies,
) (measure.QueryAuditRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if options.SmallConnections < 2 ||
		options.SmallTemplates < 1 ||
		options.LargeConnections < options.SmallConnections*2 ||
		options.LargeTemplates < options.SmallTemplates*2 {
		return measure.QueryAuditRecord{}, ErrInvalidOptions
	}
	if options.PressureInterval <= 0 {
		options.PressureInterval = 10 * time.Millisecond
	}
	if options.StartupTimeout <= 0 {
		options.StartupTimeout = 15 * time.Second
	}
	if options.Dwell <= 0 {
		options.Dwell = 200 * time.Millisecond
	}
	collectorConfig, err := mysql.ParseDSN(options.CollectorDSN)
	if err != nil ||
		strings.TrimSpace(collectorConfig.User) == "" ||
		mysqlConfigUsesPort3306(collectorConfig) {
		return measure.QueryAuditRecord{}, ErrInvalidOptions
	}
	loadConfig, err := mysql.ParseDSN(options.LoadDSN)
	if err != nil || mysqlConfigUsesPort3306(loadConfig) {
		return measure.QueryAuditRecord{}, ErrInvalidOptions
	}
	options.Database = strings.TrimSpace(options.Database)
	if !record.ValidIdentifier(options.Database) ||
		workload.ValidateMySQLDSN(options.LoadDSN, options.Database) != nil {
		return measure.QueryAuditRecord{}, ErrInvalidOptions
	}
	target := workload.Target{Database: options.Database, Confirmed: true}
	if target.Validate() != nil {
		return measure.QueryAuditRecord{}, ErrInvalidOptions
	}

	small, smallEvidence, err := captureAuditScale(
		ctx,
		collectorConfig,
		options,
		options.SmallConnections,
		options.SmallTemplates,
		loadConfig.User,
		dependencies,
	)
	if err != nil {
		return measure.QueryAuditRecord{}, err
	}
	large, largeEvidence, err := captureAuditScale(
		ctx,
		collectorConfig,
		options,
		options.LargeConnections,
		options.LargeTemplates,
		loadConfig.User,
		dependencies,
	)
	if err != nil {
		return measure.QueryAuditRecord{}, err
	}
	evidence := append(smallEvidence, largeEvidence...)
	return measure.AuditQueryBatch(measure.QueryAuditInput{
		Connections:           large.Connections,
		Templates:             large.Templates,
		Scales:                []measure.AuditScaleSample{small, large},
		Evidence:              evidence,
		RequireServerEvidence: true,
	})
}

func captureAuditScale(
	ctx context.Context,
	collectorConfig *mysql.Config,
	options AuditScaleOptions,
	connections,
	templates int,
	loadUser string,
	dependencies auditScaleDependencies,
) (measure.AuditScaleSample, []measure.RawAuditLine, error) {
	collectorDB, err := dependencies.openCollector(configDSN(collectorConfig))
	if err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	defer collectorDB.Close()
	var marker uint64
	if err := collectorDB.QueryRowContext(ctx, liveAuditBeginQuery).Scan(&marker); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}

	pressure := dependencies.newPressure(options, connections, templates)
	if err := pressure.Start(ctx); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	defer pressure.Stop()
	if err := dependencies.wait(ctx, options.Dwell); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	stats := pressure.Stats()
	if !stats.Running || stats.ExecutedQueries == 0 {
		return measure.AuditScaleSample{}, nil, errors.New("pressure evidence incomplete")
	}

	if _, err := mysqlro.NewSourceReader(collectorDB).ReadSource(
		ctx,
		options.Database,
	); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	if _, err := mysqlro.NewDigestReader(collectorDB).ReadDigest(
		ctx,
		options.Database,
	); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	if _, err := mysqlro.SnapshotSignal(ctx, collectorDB); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}

	rows, err := collectorDB.QueryContext(
		ctx,
		liveAuditEvidenceQuery,
		collectorConfig.User,
		loadUser,
		marker,
		maxAuditEvidenceRows+1,
	)
	if err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	defer rows.Close()

	evidence := make([]measure.RawAuditLine, 0, 16)
	observed := make([]string, 0, 24)
	loadThreads := make(map[int64]struct{})
	loadTemplates := make(map[string]struct{})
	totalRows := 0
	truncated := false
	for rows.Next() {
		totalRows++
		if totalRows > maxAuditEvidenceRows {
			truncated = true
			break
		}
		var (
			threadID sql.NullInt64
			user     sql.NullString
			text     sql.NullString
		)
		if err := rows.Scan(&threadID, &user, &text); err != nil {
			return measure.AuditScaleSample{}, nil, err
		}
		if strings.EqualFold(strings.TrimSpace(user.String), collectorConfig.User) {
			if !text.Valid || strings.TrimSpace(text.String) == "" {
				evidence = append(evidence, measure.RawAuditLine{
					Source: measure.AuditSourcePerformanceSchema,
				})
				continue
			}
			evidence = append(evidence, measure.RawAuditLine{
				Source: measure.AuditSourcePerformanceSchema,
				Line:   text.String,
			})
			if strings.HasSuffix(strings.TrimSpace(text.String), "...") {
				continue
			}
			statement := canonicalSQL(text.String)
			if statement == canonicalSQL(liveAuditBeginQuery) ||
				statement == canonicalSQL(liveAuditEvidenceQuery) {
				continue
			}
			observed = append(observed, text.String)
			continue
		}
		if strings.EqualFold(strings.TrimSpace(user.String), loadUser) {
			if threadID.Valid && threadID.Int64 > 0 {
				loadThreads[threadID.Int64] = struct{}{}
			}
			if text.Valid && strings.TrimSpace(text.String) != "" {
				loadTemplates[canonicalSQL(text.String)] = struct{}{}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return measure.AuditScaleSample{}, nil, err
	}
	if truncated {
		evidence = append(evidence, measure.RawAuditLine{
			Source:    measure.AuditSourcePerformanceSchema,
			Truncated: true,
		})
	}
	if len(loadThreads) == 0 || len(loadTemplates) == 0 {
		return measure.AuditScaleSample{}, nil,
			errors.New("pressure coverage evidence incomplete")
	}

	statements := make([]string, 0, len(observed)+2)
	statements = append(statements, liveAuditBeginQuery)
	statements = append(statements, observed...)
	statements = append(statements, liveAuditEvidenceQuery)
	return measure.AuditScaleSample{
		Connections: len(loadThreads),
		Templates:   len(loadTemplates),
		Statements:  statements,
	}, evidence, nil
}

func configDSN(config *mysql.Config) string {
	clone := config.Clone()
	clone.DBName = ""
	return clone.FormatDSN()
}

func waitAuditDwell(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func canonicalSQL(value string) string {
	return strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(value))), " ")
}
