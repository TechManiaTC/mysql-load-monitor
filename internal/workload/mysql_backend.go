package workload

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/privacy"
)

var (
	ErrInvalidMySQLDSN       = errors.New("invalid MySQL DSN")
	ErrDSNDatabaseMismatch   = errors.New("MySQL DSN database does not match explicit isolated database")
	ErrBackendTargetMismatch = errors.New("workload data target does not match configured backend")
	ErrUnknownTemplate       = errors.New("unknown workload template")
)

func ValidateMySQLDSN(dsn, database string) error {
	if strings.TrimSpace(dsn) == "" {
		return ErrInvalidMySQLDSN
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return ErrInvalidMySQLDSN
	}
	database = strings.TrimSpace(database)
	if database == "" || config.DBName != database {
		return ErrDSNDatabaseMismatch
	}
	return nil
}

type MySQLBackend struct {
	db       *sql.DB
	database string
	table    string
}

func NewMySQLBackend(dsn string, target Target, cfg Config) (*MySQLBackend, error) {
	if err := target.Validate(); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := ValidateMySQLDSN(dsn, target.Database); err != nil {
		return nil, err
	}
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, ErrInvalidMySQLDSN
	}
	parsed.InterpolateParams = true
	connector, err := mysql.NewConnector(parsed)
	if err != nil {
		return nil, ErrInvalidMySQLDSN
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.Concurrency + 1)
	db.SetMaxIdleConns(cfg.Concurrency + 1)

	table := ""
	if cfg.Scenario != ScenarioLong {
		table = cfg.Table
	}
	return newMySQLBackend(db, strings.TrimSpace(target.Database), table), nil
}

func newMySQLBackend(db *sql.DB, database, table string) *MySQLBackend {
	return &MySQLBackend{db: db, database: database, table: table}
}

func (backend *MySQLBackend) Prepare(ctx context.Context, spec DataSpec) error {
	if spec.Database != backend.database || spec.Table != backend.table || spec.Rows <= 0 {
		return ErrBackendTargetMismatch
	}
	qualified := quoteIdentifier(backend.database) + "." + quoteIdentifier(backend.table)
	if _, err := backend.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+qualified); err != nil {
		return err
	}
	createSQL := "CREATE TABLE " + qualified + " (" +
		"id BIGINT NOT NULL," +
		"bucket INT NOT NULL," +
		"value BIGINT NOT NULL," +
		"payload VARCHAR(64) NOT NULL," +
		"PRIMARY KEY (id)" +
		") ENGINE=InnoDB"
	if _, err := backend.db.ExecContext(ctx, createSQL); err != nil {
		return err
	}

	const batchSize = 250
	for start := 1; start <= spec.Rows; start += batchSize {
		end := start + batchSize - 1
		if end > spec.Rows {
			end = spec.Rows
		}
		var statement strings.Builder
		statement.WriteString("INSERT INTO ")
		statement.WriteString(qualified)
		statement.WriteString(" (id, bucket, value, payload) VALUES ")
		args := make([]any, 0, (end-start+1)*4)
		for id := start; id <= end; id++ {
			if id > start {
				statement.WriteByte(',')
			}
			statement.WriteString("(?, ?, ?, ?)")
			args = append(
				args,
				int64(id),
				int64(id%64),
				int64(id)*1000,
				fmt.Sprintf("loadgen-%016x", uint64(id)*0x9e3779b97f4a7c15),
			)
		}
		if _, err := backend.db.ExecContext(ctx, statement.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

func (backend *MySQLBackend) Open(ctx context.Context) (Connection, error) {
	conn, err := backend.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &mysqlConnection{backend: backend, conn: conn}, nil
}

func (backend *MySQLBackend) Cleanup(ctx context.Context) error {
	if backend.table == "" {
		return nil
	}
	qualified := quoteIdentifier(backend.database) + "." + quoteIdentifier(backend.table)
	_, err := backend.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+qualified)
	return err
}

func (backend *MySQLBackend) Close() error {
	return backend.db.Close()
}

const (
	probeBaselineQuery = `SELECT c.EVENT_ID
FROM performance_schema.threads t
JOIN performance_schema.events_statements_current c
  ON c.THREAD_ID = t.THREAD_ID
WHERE t.PROCESSLIST_ID = ?
  AND c.END_EVENT_ID IS NOT NULL
ORDER BY c.EVENT_ID DESC
LIMIT 1`
	probeDigestBatchQuery = `SELECT e.EVENT_ID, e.END_EVENT_ID, e.DIGEST
FROM (
  SELECT h.EVENT_ID, h.END_EVENT_ID, h.DIGEST, h.NESTING_EVENT_ID
  FROM performance_schema.events_statements_history_long h
  JOIN performance_schema.threads t ON t.THREAD_ID = h.THREAD_ID
  WHERE t.PROCESSLIST_ID = ?
    AND h.EVENT_ID > ?
    AND h.END_EVENT_ID IS NOT NULL
  UNION
  SELECT h.EVENT_ID, h.END_EVENT_ID, h.DIGEST, h.NESTING_EVENT_ID
  FROM performance_schema.events_statements_history h
  JOIN performance_schema.threads t ON t.THREAD_ID = h.THREAD_ID
  WHERE t.PROCESSLIST_ID = ?
    AND h.EVENT_ID > ?
    AND h.END_EVENT_ID IS NOT NULL
  UNION
  SELECT c.EVENT_ID, c.END_EVENT_ID, c.DIGEST, c.NESTING_EVENT_ID
  FROM performance_schema.events_statements_current c
  JOIN performance_schema.threads t ON t.THREAD_ID = c.THREAD_ID
  WHERE t.PROCESSLIST_ID = ?
    AND c.EVENT_ID > ?
    AND c.END_EVENT_ID IS NOT NULL
) e
WHERE e.NESTING_EVENT_ID IS NULL OR e.NESTING_EVENT_ID = 0
ORDER BY e.EVENT_ID`
)

func (backend *MySQLBackend) ResolveTemplateDigests(
	ctx context.Context,
	templateIDs []TemplateID,
) (map[TemplateID]string, error) {
	if len(templateIDs) == 0 {
		return map[TemplateID]string{}, nil
	}
	seen := make(map[TemplateID]bool, len(templateIDs))
	for _, templateID := range templateIDs {
		if seen[templateID] {
			return nil, fmt.Errorf("duplicate workload template")
		}
		seen[templateID] = true
		if _, err := digestProbeOperation(templateID); err != nil {
			return nil, err
		}
	}

	probe, err := backend.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer probe.Close()

	var processListID int64
	if err := probe.QueryRowContext(
		ctx,
		"SELECT CONNECTION_ID()",
	).Scan(&processListID); err != nil {
		return nil, err
	}
	var baselineEventID int64
	if err := backend.db.QueryRowContext(
		ctx,
		probeBaselineQuery,
		processListID,
	).Scan(&baselineEventID); err != nil {
		return nil, err
	}

	probeConnection := &mysqlConnection{backend: backend, conn: probe}
	for _, templateID := range templateIDs {
		operation, err := digestProbeOperation(templateID)
		if err != nil {
			return nil, err
		}
		if err := probeConnection.Run(ctx, operation); err != nil {
			return nil, err
		}
	}

	rows, err := backend.db.QueryContext(
		ctx,
		probeDigestBatchQuery,
		processListID,
		baselineEventID,
		processListID,
		baselineEventID,
		processListID,
		baselineEventID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type probeEvent struct {
		eventID    int64
		endEventID sql.NullInt64
		digest     sql.NullString
	}
	events := make([]probeEvent, 0, len(templateIDs))
	for rows.Next() {
		var event probeEvent
		if err := rows.Scan(
			&event.eventID,
			&event.endEventID,
			&event.digest,
		); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(events) != len(templateIDs) {
		return nil, fmt.Errorf("probe event mapping incomplete")
	}
	result := make(map[TemplateID]string, len(templateIDs))
	previousEventID := baselineEventID
	for index, event := range events {
		if event.eventID <= previousEventID ||
			!event.endEventID.Valid ||
			event.endEventID.Int64 <= 0 ||
			!event.digest.Valid {
			return nil, fmt.Errorf("probe event mapping invalid")
		}
		digest, ok := privacy.NormalizeMySQLDigest(event.digest.String)
		if !ok {
			return nil, fmt.Errorf("probe digest invalid")
		}
		result[templateIDs[index]] = digest
		previousEventID = event.eventID
	}
	return result, nil
}

func digestProbeOperation(templateID TemplateID) (Operation, error) {
	switch templateID {
	case TemplateLongQuery:
		return Operation{
			Template: templateID,
			Parameters: Parameters{
				Iterations: 1,
				Salt:       "loadgen-probe",
			},
		}, nil
	case TemplateIndexedLookup:
		return Operation{
			Template:   templateID,
			Parameters: Parameters{RowID: 1},
		}, nil
	case TemplateAffectedScan:
		return Operation{
			Template:   templateID,
			Parameters: Parameters{Bucket: 0},
		}, nil
	case TemplateIndistinguishableA, TemplateIndistinguishableB:
		return Operation{
			Template:   templateID,
			Parameters: Parameters{Bucket: 0},
		}, nil
	default:
		return Operation{}, ErrUnknownTemplate
	}
}

type mysqlConnection struct {
	backend *MySQLBackend
	conn    *sql.Conn
}

func (connection *mysqlConnection) ID(ctx context.Context) (int64, error) {
	var id int64
	err := connection.conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id)
	return id, err
}

func (connection *mysqlConnection) Run(ctx context.Context, operation Operation) error {
	switch operation.Template {
	case TemplateLongQuery:
		var ignored int64
		return connection.conn.QueryRowContext(
			ctx,
			"SELECT BENCHMARK(?, SHA2(?, 256))",
			operation.Parameters.Iterations,
			operation.Parameters.Salt,
		).Scan(&ignored)
	case TemplateIndexedLookup:
		qualified := quoteIdentifier(connection.backend.database) + "." +
			quoteIdentifier(connection.backend.table)
		var id, value int64
		return connection.conn.QueryRowContext(
			ctx,
			"SELECT id, value FROM "+qualified+" WHERE id = ?",
			operation.Parameters.RowID,
		).Scan(&id, &value)
	case TemplateAffectedScan:
		qualified := quoteIdentifier(connection.backend.database) + "." +
			quoteIdentifier(connection.backend.table)
		var count int64
		return connection.conn.QueryRowContext(
			ctx,
			"SELECT COUNT(*) FROM "+qualified+" WHERE bucket = ?",
			operation.Parameters.Bucket,
		).Scan(&count)
	case TemplateIndistinguishableA:
		qualified := quoteIdentifier(connection.backend.database) + "." +
			quoteIdentifier(connection.backend.table)
		var count int64
		return connection.conn.QueryRowContext(
			ctx,
			"SELECT COUNT(value) FROM "+qualified+" WHERE bucket >= ?",
			operation.Parameters.Bucket,
		).Scan(&count)
	case TemplateIndistinguishableB:
		qualified := quoteIdentifier(connection.backend.database) + "." +
			quoteIdentifier(connection.backend.table)
		var count int64
		return connection.conn.QueryRowContext(
			ctx,
			"SELECT COUNT(id) FROM "+qualified+" WHERE bucket >= ?",
			operation.Parameters.Bucket,
		).Scan(&count)
	default:
		return ErrUnknownTemplate
	}
}

func (connection *mysqlConnection) Close() error {
	return connection.conn.Close()
}
