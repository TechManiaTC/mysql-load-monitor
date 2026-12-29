package mysqlro

const (
	signalMetadataQuery = `SELECT @@server_uuid, @@max_connections, @@performance_schema, UNIX_TIMESTAMP()`

	signalGlobalStatusQuery = `SHOW GLOBAL STATUS WHERE Variable_name IN (
  'Uptime',
  'Threads_connected',
  'Threads_running',
  'Innodb_row_lock_current_waits',
  'Connection_errors_max_connections',
  'Innodb_data_read',
  'Innodb_data_reads',
  'Innodb_data_written',
  'Innodb_data_writes',
  'Innodb_log_waits',
  'Innodb_log_write_requests',
  'Innodb_log_writes',
  'Innodb_buffer_pool_wait_free',
  'Innodb_buffer_pool_read_requests',
  'Innodb_buffer_pool_reads',
  'Innodb_data_pending_reads',
  'Innodb_data_pending_writes',
  'Innodb_os_log_pending_fsyncs',
  'Innodb_os_log_pending_writes'
)`

	signalTransactionsQuery = `SELECT
  trx_id,
  trx_state,
  trx_mysql_thread_id,
  CASE
    WHEN trx_wait_started IS NULL THEN NULL
    ELSE GREATEST(0, TIMESTAMPDIFF(MICROSECOND, trx_wait_started, NOW(6)))
  END
FROM information_schema.INNODB_TRX
WHERE trx_mysql_thread_id IS NULL OR trx_mysql_thread_id <> CONNECTION_ID()`

	signalLockWaitsQuery = `SELECT
  requesting_trx_id,
  blocking_trx_id
FROM information_schema.INNODB_LOCK_WAITS`

	signalProcesslistQuery = `SELECT ID, COMMAND
FROM information_schema.PROCESSLIST
WHERE ID <> CONNECTION_ID()`

	signalMetadataInstrumentQuery = `SELECT ENABLED
FROM performance_schema.setup_instruments
WHERE NAME = 'wait/lock/metadata/sql/mdl'`

	signalMetadataConsumerQuery = `SELECT NAME, ENABLED
FROM performance_schema.setup_consumers
WHERE NAME = 'global_instrumentation'`

	signalMetadataLocksQuery = `SELECT
  OBJECT_TYPE,
  OBJECT_SCHEMA,
  OBJECT_NAME,
  LOCK_TYPE,
  LOCK_DURATION,
  LOCK_STATUS,
  COUNT(*)
FROM performance_schema.metadata_locks
WHERE LOCK_STATUS IN ('PENDING', 'GRANTED')
GROUP BY
  OBJECT_TYPE,
  OBJECT_SCHEMA,
  OBJECT_NAME,
  LOCK_TYPE,
  LOCK_DURATION,
  LOCK_STATUS`
)
