package mysqlro

const (
	metadataQuery = `SELECT VERSION(), @@server_uuid, @@performance_schema, UNIX_TIMESTAMP()`

	targetDatabaseQuery = `SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?`

	uptimeQuery = `SHOW GLOBAL STATUS LIKE 'Uptime'`

	comStmtExecuteQuery = `SHOW GLOBAL STATUS LIKE 'Com_stmt_execute'`

	consumersQuery = `SELECT NAME, ENABLED FROM performance_schema.setup_consumers
WHERE NAME IN ('statements_digest', 'events_statements_current', 'events_statements_history', 'events_statements_history_long')`

	instrumentsQuery = `SELECT
  COALESCE(SUM(ENABLED = 'YES' AND NAME LIKE 'statement/%'), 0),
  COALESCE(SUM(ENABLED = 'YES' AND TIMED = 'YES' AND NAME LIKE 'statement/%'), 0)
FROM performance_schema.setup_instruments`

	summaryQuery = `SELECT
  COALESCE(SUM(COUNT_STAR), 0),
  COALESCE(SUM(CASE WHEN SUM_TIMER_WAIT > 0 THEN 1 ELSE 0 END), 0)
FROM performance_schema.events_statements_summary_by_digest`

	currentStatementsQuery = `SELECT 1 FROM performance_schema.events_statements_current LIMIT 1`

	historyQuery = `SELECT
  COUNT(*),
  COALESCE(SUM(h.TIMER_WAIT IS NOT NULL AND h.TIMER_WAIT > 0), 0)
FROM performance_schema.events_statements_history h
JOIN performance_schema.threads t ON t.THREAD_ID = h.THREAD_ID
WHERE t.PROCESSLIST_ID = CONNECTION_ID()`

	historyLongQuery = `SELECT
  COUNT(*),
  COALESCE(SUM(h.TIMER_WAIT IS NOT NULL AND h.TIMER_WAIT > 0), 0)
FROM performance_schema.events_statements_history_long h
JOIN performance_schema.threads t ON t.THREAD_ID = h.THREAD_ID
WHERE t.PROCESSLIST_ID = CONNECTION_ID()`

	threadsQuery = `SELECT
  THREAD_OS_ID,
  INSTRUMENTED,
  HISTORY
FROM performance_schema.threads
WHERE PROCESSLIST_ID IS NULL
   OR (PROCESSLIST_ID <> CONNECTION_ID()
       AND COALESCE(PROCESSLIST_USER, '') <> SUBSTRING_INDEX(USER(), '@', 1))`

	activityStatementsQuery = `SELECT
  t.THREAD_ID,
  t.PROCESSLIST_ID,
  t.THREAD_OS_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR,
  0 AS SOURCE_ORDER,
  e.EVENT_ID,
  e.END_EVENT_ID,
  e.EVENT_NAME,
  e.DIGEST,
  e.LOCK_TIME,
	e.TIMER_WAIT,
  e.NESTING_EVENT_ID,
  e.NESTING_EVENT_TYPE
FROM performance_schema.threads t
LEFT JOIN performance_schema.events_statements_current e
  ON e.THREAD_ID = t.THREAD_ID
UNION ALL
SELECT
  t.THREAD_ID,
  t.PROCESSLIST_ID,
  t.THREAD_OS_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR,
  1 AS SOURCE_ORDER,
  h.EVENT_ID,
  h.END_EVENT_ID,
  h.EVENT_NAME,
  h.DIGEST,
  h.LOCK_TIME,
  h.TIMER_WAIT,
  h.NESTING_EVENT_ID,
  h.NESTING_EVENT_TYPE
FROM performance_schema.threads t
JOIN performance_schema.events_statements_history h
  ON h.THREAD_ID = t.THREAD_ID
WHERE h.END_EVENT_ID IS NOT NULL
  AND h.TIMER_WAIT >= 100000000000
  AND (h.NESTING_EVENT_ID IS NULL OR h.NESTING_EVENT_ID = 0)
UNION ALL
SELECT
  t.THREAD_ID,
  t.PROCESSLIST_ID,
  t.THREAD_OS_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR,
  2 AS SOURCE_ORDER,
  l.EVENT_ID,
  l.END_EVENT_ID,
  l.EVENT_NAME,
  l.DIGEST,
  l.LOCK_TIME,
  l.TIMER_WAIT,
  l.NESTING_EVENT_ID,
  l.NESTING_EVENT_TYPE
FROM performance_schema.threads t
JOIN performance_schema.events_statements_history_long l
  ON l.THREAD_ID = t.THREAD_ID
WHERE l.END_EVENT_ID IS NOT NULL
  AND l.TIMER_WAIT >= 100000000000
  AND (l.NESTING_EVENT_ID IS NULL OR l.NESTING_EVENT_ID = 0)
ORDER BY 1, 6, 7`

	activityWaitsQuery = `SELECT
  THREAD_ID,
  EVENT_ID,
  END_EVENT_ID,
  EVENT_NAME,
  TIMER_WAIT,
  NESTING_EVENT_ID,
  NESTING_EVENT_TYPE
FROM performance_schema.events_waits_current
ORDER BY THREAD_ID, EVENT_ID`

	lockWaitsQuery     = `SELECT 1 FROM information_schema.INNODB_LOCK_WAITS LIMIT 1`
	transactionsQuery  = `SELECT 1 FROM information_schema.INNODB_TRX LIMIT 1`
	metadataLocksQuery = `SELECT 1 FROM performance_schema.metadata_locks LIMIT 1`
)
