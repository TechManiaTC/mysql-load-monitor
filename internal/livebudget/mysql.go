package livebudget

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/workload"
)

const (
	taskProcessQuery = `SELECT THREAD_ID, TYPE, PROCESSLIST_ID, PROCESSLIST_USER
FROM performance_schema.threads
WHERE TYPE = 'FOREGROUND'`
	taskActivityQuery = `SELECT
  t.THREAD_ID,
  t.THREAD_OS_ID,
  e.EVENT_ID,
  e.EVENT_NAME,
  e.SQL_TEXT
FROM performance_schema.threads t
LEFT JOIN performance_schema.events_statements_current e
  ON e.THREAD_ID = t.THREAD_ID
WHERE t.TYPE = 'FOREGROUND'`
	taskGlobalQuery = `SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Uptime',
  'Threads_connected',
  'Threads_running',
  'Innodb_row_lock_current_waits',
  'Connection_errors_max_connections'
)`
	taskDigestQuery = `SELECT
  SCHEMA_NAME,
  DIGEST,
  DIGEST_TEXT,
  COUNT_STAR,
  SUM_TIMER_WAIT,
  SUM_ROWS_EXAMINED
FROM performance_schema.events_statements_summary_by_digest`
	taskHistoryQuery = `SELECT
  e.THREAD_ID,
  e.EVENT_ID,
  e.EVENT_NAME,
  e.SQL_TEXT
FROM performance_schema.events_statements_history_long e
WHERE e.SQL_TEXT IS NOT NULL
ORDER BY e.TIMER_START, e.EVENT_ID`
	taskLockQuery = `SELECT requesting_trx_id, blocking_trx_id
FROM information_schema.INNODB_LOCK_WAITS`
)

var fixedTaskQueries = map[string]string{
	model.BudgetTaskProcess:  taskProcessQuery,
	model.BudgetTaskActivity: taskActivityQuery,
	model.BudgetTaskGlobal:   taskGlobalQuery,
	model.BudgetTaskDigest:   taskDigestQuery,
	model.BudgetTaskHistory:  taskHistoryQuery,
	model.BudgetTaskLock:     taskLockQuery,
}

type mysqlTaskExecutor struct {
	db *sql.DB
}

func newMySQLTaskExecutor(config *mysql.Config) (*mysqlTaskExecutor, error) {
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, ErrInvalidOptions
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	return &mysqlTaskExecutor{db: db}, nil
}

func (e *mysqlTaskExecutor) RunTask(
	ctx context.Context,
	kind string,
) (budget.TaskResult, error) {
	query, ok := fixedTaskQueries[kind]
	if !ok {
		return budget.TaskResult{}, ErrInvalidOptions
	}
	rows, err := e.db.QueryContext(ctx, query)
	if err != nil {
		return budget.TaskResult{}, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return budget.TaskResult{}, err
	}
	raw := make([]sql.RawBytes, len(columns))
	destinations := make([]any, len(columns))
	for index := range raw {
		destinations[index] = &raw[index]
	}
	var rowCount uint64
	var byteCount uint64
	for rows.Next() {
		if err := rows.Scan(destinations...); err != nil {
			return budget.TaskResult{}, err
		}
		rowCount++
		for _, value := range raw {
			if len(value) > 0 && math.MaxUint64-byteCount > uint64(len(value)) {
				byteCount += uint64(len(value))
			}
		}
		if byteCount < math.MaxUint64 {
			byteCount++
		}
	}
	if err := rows.Err(); err != nil {
		return budget.TaskResult{}, err
	}
	return budget.TaskResult{
		Rows:         rowCount,
		Bytes:        byteCount,
		RowsPresent:  true,
		BytesPresent: true,
	}, nil
}

func (e *mysqlTaskExecutor) Close() error {
	if e == nil || e.db == nil {
		return nil
	}
	return e.db.Close()
}

type mysqlPressure struct {
	dsn       string
	options   PressureOptions
	connector driver.Connector

	mu            sync.Mutex
	cancel        context.CancelFunc
	done          chan struct{}
	db            *sql.DB
	closed        bool
	executed      atomic.Uint64
	errors        atomic.Uint64
	opened        atomic.Int64
	running       atomic.Bool
	coverageMu    sync.RWMutex
	seenTemplates map[int]struct{}
}

func newMySQLPressure(
	dsn string,
	options PressureOptions,
) *mysqlPressure {
	return &mysqlPressure{dsn: dsn, options: options}
}

func newMySQLPressureWithConnector(
	options PressureOptions,
	connector driver.Connector,
) *mysqlPressure {
	return &mysqlPressure{options: options, connector: connector}
}

func (p *mysqlPressure) Start(ctx context.Context) error {
	connector := p.connector
	if connector == nil {
		config, err := mysql.ParseDSN(p.dsn)
		if err != nil {
			return ErrInvalidOptions
		}
		connector, err = mysql.NewConnector(config)
		if err != nil {
			return ErrInvalidOptions
		}
	}
	p.executed.Store(0)
	p.errors.Store(0)
	p.opened.Store(0)
	p.coverageMu.Lock()
	p.seenTemplates = make(map[int]struct{})
	p.coverageMu.Unlock()
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(p.options.Connections)
	db.SetMaxIdleConns(p.options.Connections)
	runCtx, cancel := context.WithCancel(ctx)

	queries := make([]string, p.options.Templates)
	for index := range queries {
		queries[index] = pressureQuery(index+1, p.options.TemplateBytes)
	}
	ready := make(chan error, p.options.Connections)
	var workers sync.WaitGroup
	for slot := 0; slot < p.options.Connections; slot++ {
		slot := slot
		workers.Add(1)
		go func() {
			defer workers.Done()
			conn, openErr := db.Conn(runCtx)
			if openErr != nil {
				ready <- openErr
				return
			}
			defer conn.Close()
			p.opened.Add(1)
			ready <- nil
			for iteration := 0; ; iteration++ {
				if runCtx.Err() != nil {
					return
				}
				queryIndex := (slot + iteration*p.options.Connections) % len(queries)
				query := queries[queryIndex]
				rows, queryErr := conn.QueryContext(runCtx, query)
				if queryErr == nil {
					for rows.Next() {
					}
					queryErr = rows.Err()
					closeErr := rows.Close()
					if queryErr == nil {
						queryErr = closeErr
					}
				}
				if runCtx.Err() != nil {
					return
				}
				if queryErr != nil {
					p.errors.Add(1)
				} else {
					p.executed.Add(1)
					p.recordTemplate(queryIndex)
				}
				if p.options.Interval > 0 {
					timer := time.NewTimer(p.options.Interval)
					select {
					case <-runCtx.Done():
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						return
					case <-timer.C:
					}
				} else {
					runtime.Gosched()
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	timer := time.NewTimer(p.options.StartupTimeout)
	defer timer.Stop()
	for opened := 0; opened < p.options.Connections; opened++ {
		select {
		case openErr := <-ready:
			if openErr != nil {
				cancel()
				<-done
				_ = db.Close()
				return openErr
			}
		case <-timer.C:
			cancel()
			<-done
			_ = db.Close()
			return errors.New("pressure startup timeout")
		case <-ctx.Done():
			cancel()
			<-done
			_ = db.Close()
			return ctx.Err()
		}
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		cancel()
		<-done
		_ = db.Close()
		return ErrInvalidOptions
	}
	p.db = db
	p.cancel = cancel
	p.done = done
	p.running.Store(true)
	p.mu.Unlock()
	return nil
}

func (p *mysqlPressure) Stop() error {
	p.mu.Lock()
	if p.cancel == nil {
		p.running.Store(false)
		p.mu.Unlock()
		return nil
	}
	cancel := p.cancel
	done := p.done
	db := p.db
	p.cancel = nil
	p.done = nil
	p.db = nil
	p.mu.Unlock()

	cancel()
	<-done
	p.running.Store(false)
	if db != nil {
		return db.Close()
	}
	return nil
}

func (p *mysqlPressure) Stats() PressureStats {
	p.coverageMu.RLock()
	templateCount := len(p.seenTemplates)
	p.coverageMu.RUnlock()
	return PressureStats{
		Connections:     int(p.opened.Load()),
		Templates:       templateCount,
		IntervalNS:      int64(p.options.Interval),
		TemplateBytes:   p.options.TemplateBytes,
		ExecutedQueries: p.executed.Load(),
		QueryErrors:     p.errors.Load(),
		Running:         p.running.Load(),
	}
}

func pressureQuery(index, templateBytes int) string {
	alias := fmt.Sprintf("loadmon_%04d", index)
	if templateBytes == 0 {
		return "SELECT 1 AS " + alias
	}
	prefix := "SELECT 1 /*"
	suffix := "*/ AS " + alias
	return prefix +
		strings.Repeat("x", templateBytes-len(prefix)-len(suffix)) +
		suffix
}

func (p *mysqlPressure) recordTemplate(index int) {
	p.coverageMu.Lock()
	if p.seenTemplates == nil {
		p.seenTemplates = make(map[int]struct{})
	}
	p.seenTemplates[index] = struct{}{}
	p.coverageMu.Unlock()
}

func (p *mysqlPressure) Close() error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return p.Stop()
}

type Runtime struct {
	options     Options
	tasks       *mysqlTaskExecutor
	pressure    *mysqlPressure
	selfMetrics *linuxproc.SelfMetricsReader
}

func Open(options Options) (*Runtime, error) {
	options, err := normalizeOptions(options)
	if err != nil {
		return nil, err
	}
	collectorConfig, err := mysql.ParseDSN(options.CollectorDSN)
	if err != nil ||
		strings.TrimSpace(collectorConfig.User) == "" ||
		mysqlConfigUsesPort3306(collectorConfig) {
		return nil, ErrInvalidOptions
	}
	loadConfig, err := mysql.ParseDSN(options.LoadDSN)
	if err != nil || mysqlConfigUsesPort3306(loadConfig) {
		return nil, ErrInvalidOptions
	}
	options.Database = strings.TrimSpace(options.Database)
	if !record.ValidIdentifier(options.Database) ||
		workload.ValidateMySQLDSN(options.LoadDSN, options.Database) != nil {
		return nil, ErrInvalidOptions
	}
	target := workload.Target{
		Database:  options.Database,
		Confirmed: true,
	}
	if target.Validate() != nil {
		return nil, ErrInvalidOptions
	}
	tasks, err := newMySQLTaskExecutor(collectorConfig)
	if err != nil {
		return nil, err
	}
	return &Runtime{
		options:     options,
		tasks:       tasks,
		pressure:    newMySQLPressure(options.LoadDSN, options.Pressure),
		selfMetrics: linuxproc.NewSelfMetricsReader(),
	}, nil
}

func (r *Runtime) Run(ctx context.Context) (Result, error) {
	if r == nil || r.tasks == nil || r.pressure == nil || r.selfMetrics == nil {
		return Result{}, ErrInvalidOptions
	}
	return Run(ctx, r.options, Dependencies{
		Clock:    capture.NewSystemClock(),
		Tasks:    r.tasks,
		Pressure: r.pressure,
		AgentMetrics: func() model.BudgetAgentOverhead {
			return r.selfMetrics.Read()
		},
	})
}

func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	var err error
	if r.pressure != nil {
		err = errors.Join(err, r.pressure.Close())
	}
	if r.tasks != nil {
		err = errors.Join(err, r.tasks.Close())
	}
	return err
}

func RunLive(ctx context.Context, options Options) (Result, error) {
	runtime, err := Open(options)
	if err != nil {
		return Result{}, err
	}
	defer runtime.Close()
	return runtime.Run(ctx)
}

func mysqlConfigUsesPort3306(config *mysql.Config) bool {
	if config == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(config.Net)) {
	case "tcp", "tcp4", "tcp6":
	default:
		return false
	}
	if strings.TrimSpace(config.Addr) == "" {
		return true
	}
	_, portText, err := net.SplitHostPort(config.Addr)
	if err != nil {
		return false
	}
	port, err := strconv.Atoi(portText)
	return err == nil && port == 3306
}
