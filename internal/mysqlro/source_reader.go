package mysqlro

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"sort"
	"strings"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

const sourceCollectorSQLMarker = "/*loadmon_source_collector*/"

const sourceMetadataQuery = `SELECT /*loadmon_source_collector*/
  @@server_uuid,
  CAST(UNIX_TIMESTAMP() * 1000000 AS SIGNED),
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'),
  @@performance_schema_max_sql_text_length,
  @@performance_schema_events_statements_history_size,
  @@performance_schema_events_statements_history_long_size,
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Qcache_hits'),
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Com_stmt_execute')`

const sourceConsumersQuery = `SELECT /*loadmon_source_collector*/ NAME, ENABLED
FROM performance_schema.setup_consumers
WHERE NAME IN (
  'events_statements_current',
  'events_statements_history',
  'events_statements_history_long'
)`

const sourceInstrumentsQuery = `SELECT /*loadmon_source_collector*/ NAME, ENABLED, TIMED
FROM performance_schema.setup_instruments
WHERE NAME LIKE 'statement/sql/%'
   OR NAME LIKE 'statement/abstract/%'
   OR NAME IN ('statement/com/Query', 'statement/com/Execute')`

const sourceThreadsQuery = `SELECT /*loadmon_source_collector*/
  COUNT(*),
  COALESCE(SUM(CASE WHEN INSTRUMENTED = 'YES' THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN INSTRUMENTED = 'YES' AND HISTORY = 'YES' THEN 1 ELSE 0 END), 0)
FROM performance_schema.threads
WHERE TYPE = 'FOREGROUND'
  AND PROCESSLIST_ID IS NOT NULL
  AND PROCESSLIST_ID <> CONNECTION_ID()
  AND COALESCE(PROCESSLIST_USER, '') <> SUBSTRING_INDEX(USER(), '@', 1)`

const sourceCurrentQuery = `SELECT /*loadmon_source_collector*/
  e.THREAD_ID,
  e.EVENT_ID,
  e.END_EVENT_ID,
  e.EVENT_NAME,
  e.DIGEST,
  e.SQL_TEXT,
  e.TIMER_WAIT,
  e.CURRENT_SCHEMA,
  e.NESTING_EVENT_ID,
  t.PROCESSLIST_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR
FROM performance_schema.events_statements_current e
JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID`

const sourceHistoryQuery = `SELECT /*loadmon_source_collector*/
  e.THREAD_ID,
  e.EVENT_ID,
  e.END_EVENT_ID,
  e.EVENT_NAME,
  e.DIGEST,
  e.SQL_TEXT,
  e.TIMER_WAIT,
  e.CURRENT_SCHEMA,
  e.NESTING_EVENT_ID,
  t.PROCESSLIST_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR
FROM performance_schema.events_statements_history e
JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID`

const sourceHistoryLongQuery = `SELECT /*loadmon_source_collector*/
  e.THREAD_ID,
  e.EVENT_ID,
  e.END_EVENT_ID,
  e.EVENT_NAME,
  e.DIGEST,
  e.SQL_TEXT,
  e.TIMER_WAIT,
  e.CURRENT_SCHEMA,
  e.NESTING_EVENT_ID,
  t.PROCESSLIST_ID,
  t.TYPE,
  (t.PROCESSLIST_ID = CONNECTION_ID()
    OR t.PROCESSLIST_USER = SUBSTRING_INDEX(USER(), '@', 1)) AS IS_COLLECTOR
FROM performance_schema.events_statements_history_long e
LEFT JOIN performance_schema.threads t ON t.THREAD_ID = e.THREAD_ID`

const sourceDigestTextQueryPrefix = `SELECT /*loadmon_source_collector*/
  DIGEST, DIGEST_TEXT
FROM performance_schema.events_statements_summary_by_digest
WHERE DIGEST IN (`

const sourceDigestTextBatchSize = 256

var sourceCollectorQueryFingerprints = buildSourceCollectorQueryFingerprints(
	sourceMetadataQuery,
	sourceConsumersQuery,
	sourceInstrumentsQuery,
	sourceThreadsQuery,
	sourceCurrentQuery,
	sourceHistoryQuery,
	sourceHistoryLongQuery,
)

type SourceReader struct {
	db *sql.DB
}

func NewSourceReader(db *sql.DB) *SourceReader {
	return &SourceReader{db: db}
}

type SourceCollector struct {
	dsn    string
	opener func(string) (*sql.DB, error)
	db     *sql.DB
}

func NewSourceCollector(dsn string) *SourceCollector {
	return newSourceCollectorWithOpener(dsn, Open)
}

func newSourceCollectorWithOpener(
	dsn string,
	opener func(string) (*sql.DB, error),
) *SourceCollector {
	return &SourceCollector{dsn: dsn, opener: opener}
}

func (c *SourceCollector) ReadSource(
	ctx context.Context,
	targetDatabase string,
) (model.SourceSnapshot, error) {
	db, err := c.database()
	if err != nil {
		return model.SourceSnapshot{}, err
	}
	return NewSourceReader(db).ReadSource(ctx, targetDatabase)
}

func (c *SourceCollector) database() (*sql.DB, error) {
	if c.db != nil {
		return c.db, nil
	}
	db, err := c.opener(c.dsn)
	if err != nil {
		return nil, err
	}
	c.db = db
	return db, nil
}

func (c *SourceCollector) Close() error {
	if c.db == nil {
		return nil
	}
	db := c.db
	c.db = nil
	return db.Close()
}

func (r *SourceReader) ReadSource(
	ctx context.Context,
	targetDatabase string,
) (model.SourceSnapshot, error) {
	snapshot := model.SourceSnapshot{
		Complete: true,
		Quality:  newSourceQuality(),
		Coverage: model.SourceCoverage{
			Current:               model.SourceAvailabilityUnavailable,
			History:               model.SourceAvailabilityUnavailable,
			HistoryLong:           model.SourceAvailabilityUnavailable,
			StatementInstruments:  model.SourceAvailabilityUnavailable,
			ThreadInstrumentation: model.SourceAvailabilityUnavailable,
			ThreadHistory:         model.SourceAvailabilityUnavailable,
		},
		Observations: []model.SourceObservation{},
	}

	metadata := r.readSourceMetadata(ctx)
	sourceApplyMetadata(&snapshot, metadata)

	consumers, consumersOK, err := r.readSourceConsumers(ctx)
	if err != nil {
		return model.SourceSnapshot{}, err
	}
	if !consumersOK {
		snapshot.Complete = false
		appendSourceMissing(&snapshot.Quality, model.SourceMissingConsumerStatus)
	}
	if err := r.readSourceInstruments(ctx, &snapshot); err != nil {
		return model.SourceSnapshot{}, err
	}
	if err := r.readSourceThreadCoverage(ctx, &snapshot); err != nil {
		return model.SourceSnapshot{}, err
	}

	if err := r.readSourceTable(
		ctx,
		sourceHistoryQuery,
		model.SourceOriginHistory,
		targetDatabase,
		metadata,
		consumers,
		&snapshot,
	); err != nil {
		return model.SourceSnapshot{}, err
	}
	if err := r.readSourceTable(
		ctx,
		sourceCurrentQuery,
		model.SourceOriginCurrent,
		targetDatabase,
		metadata,
		consumers,
		&snapshot,
	); err != nil {
		return model.SourceSnapshot{}, err
	}
	if err := r.readSourceTable(
		ctx,
		sourceHistoryLongQuery,
		model.SourceOriginHistoryLong,
		targetDatabase,
		metadata,
		consumers,
		&snapshot,
	); err != nil {
		return model.SourceSnapshot{}, err
	}
	r.applySourceDigestTexts(ctx, &snapshot)
	sortSourceObservations(snapshot.Observations)
	return snapshot, nil
}

type sourceDigestText struct {
	Template *string
	Status   model.DigestTemplateStatus
}

func (r *SourceReader) applySourceDigestTexts(
	ctx context.Context,
	snapshot *model.SourceSnapshot,
) {
	seen := make(map[string]struct{}, len(snapshot.Observations))
	digests := make([]string, 0, len(snapshot.Observations))
	for _, observation := range snapshot.Observations {
		if observation.DigestStatus == model.DigestTemplateAvailable &&
			observation.DigestText != nil {
			continue
		}
		digest := sourceDigestFromTemplateID(observation.TemplateID)
		if digest == "" {
			continue
		}
		if _, exists := seen[digest]; exists {
			continue
		}
		seen[digest] = struct{}{}
		digests = append(digests, digest)
	}
	sort.Strings(digests)
	texts := r.readSourceDigestTexts(ctx, snapshot, digests)
	for index := range snapshot.Observations {
		observation := &snapshot.Observations[index]
		if observation.DigestStatus == "" {
			observation.DigestStatus = model.DigestTemplateMissing
		}
		if observation.DigestStatus == model.DigestTemplateAvailable &&
			observation.DigestText != nil {
			continue
		}
		entry, found := texts[sourceDigestFromTemplateID(observation.TemplateID)]
		if !found || entry.Status != model.DigestTemplateAvailable ||
			entry.Template == nil {
			continue
		}
		text := *entry.Template
		observation.DigestText = &text
		observation.DigestStatus = model.DigestTemplateAvailable
	}
}

func (r *SourceReader) readSourceDigestTexts(
	ctx context.Context,
	snapshot *model.SourceSnapshot,
	digests []string,
) map[string]sourceDigestText {
	output := make(map[string]sourceDigestText, len(digests))
	for start := 0; start < len(digests); start += sourceDigestTextBatchSize {
		end := min(start+sourceDigestTextBatchSize, len(digests))
		placeholders := strings.TrimSuffix(strings.Repeat("?,", end-start), ",")
		args := make([]any, end-start)
		for index, digest := range digests[start:end] {
			args[index] = digest
		}
		rows, err := r.db.QueryContext(
			ctx,
			sourceDigestTextQueryPrefix+placeholders+")",
			args...,
		)
		if err != nil {
			_, fatal := classifyOptionalError(err)
			if fatal != nil {
				return map[string]sourceDigestText{}
			}
			snapshot.Complete = false
			return output
		}
		for rows.Next() {
			var rawDigest string
			var rawText sql.NullString
			if err := rows.Scan(&rawDigest, &rawText); err != nil {
				continue
			}
			digest, ok := privacy.NormalizeMySQLDigest(rawDigest)
			if !ok {
				continue
			}
			if !rawText.Valid || rawText.String == "" {
				output[digest] = sourceDigestText{Status: model.DigestTemplateMissing}
				continue
			}
			sanitized, status := privacy.SanitizeDigestText(rawText.String, 1024)
			entry := sourceDigestText{Status: status}
			if status == model.DigestTemplateAvailable {
				text := sanitized
				entry.Template = &text
			}
			if existing, found := output[digest]; found &&
				(existing.Status != entry.Status ||
					!sameSourceString(existing.Template, entry.Template)) {
				output[digest] = sourceDigestText{Status: model.DigestTemplateUnsafe}
				continue
			}
			output[digest] = entry
		}
		if rows.Err() != nil {
			snapshot.Complete = false
		}
		_ = rows.Close()
	}
	return output
}

func sourceDigestFromTemplateID(templateID string) string {
	if !strings.HasPrefix(templateID, "mysql-digest:") {
		return ""
	}
	digest, ok := privacy.NormalizeMySQLDigest(
		strings.TrimPrefix(templateID, "mysql-digest:"),
	)
	if !ok {
		return ""
	}
	return digest
}

func sameSourceString(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

type sourceMetadata struct {
	available  bool
	generation *model.SourceServerGeneration
	capacity   model.SourceCapacitySnapshot
	gapClues   model.SourceGapClues
}

func (r *SourceReader) readSourceMetadata(ctx context.Context) sourceMetadata {
	var (
		uuid                      sql.NullString
		serverTime                sql.NullInt64
		uptime                    nullableUint64
		maxSQLTextLength          nullableUint64
		historySize               nullableUint64
		historyLongSize           nullableUint64
		queryCacheHits            nullableUint64
		preparedStatementExecutes nullableUint64
	)
	err := r.db.QueryRowContext(ctx, sourceMetadataQuery).Scan(
		&uuid,
		&serverTime,
		&uptime,
		&maxSQLTextLength,
		&historySize,
		&historyLongSize,
		&queryCacheHits,
		&preparedStatementExecutes,
	)
	if err != nil {
		return sourceMetadata{}
	}
	metadata := sourceMetadata{available: true}
	if uuid.Valid && privacy.ValidServerUUID(uuid.String) &&
		serverTime.Valid && serverTime.Int64 > 0 &&
		uptime.Valid {
		startedAt := serverTime.Int64/1_000_000 - int64(uptime.Value)
		if startedAt >= 0 {
			metadata.generation = &model.SourceServerGeneration{
				UUID:                 uuid.String,
				StartedAtUnixSeconds: startedAt,
				UptimeSeconds:        uptime.Value,
			}
		}
	}
	metadata.capacity.MaxSQLTextLength = nullablePositiveSourceUint64(maxSQLTextLength)
	metadata.capacity.HistorySize = nullableSourceUint64(historySize)
	metadata.capacity.HistoryLongSize = nullableSourceUint64(historyLongSize)
	metadata.gapClues.QueryCacheHits = nullableSourceUint64(queryCacheHits)
	metadata.gapClues.PreparedStatementExecutes = readPreparedStatementExecutes(
		ctx,
		r.db,
		nullableSourceUint64(preparedStatementExecutes),
	)
	return metadata
}

func sourceApplyMetadata(
	snapshot *model.SourceSnapshot,
	metadata sourceMetadata,
) {
	if !metadata.available {
		snapshot.Complete = false
		for _, reason := range []string{
			model.SourceMissingServerGeneration,
			model.SourceMissingSQLTextLength,
			model.SourceMissingHistoryCapacity,
			model.SourceMissingHistoryLongCapacity,
			model.SourceMissingQueryCacheHits,
			model.SourceMissingPreparedStatementExecutes,
		} {
			appendSourceMissing(&snapshot.Quality, reason)
		}
		return
	}
	snapshot.ServerGeneration = cloneSourceGeneration(metadata.generation)
	snapshot.Capacity = metadata.capacity
	snapshot.GapClues = model.SourceGapClues{
		QueryCacheHits: cloneSourceUint64(metadata.gapClues.QueryCacheHits),
		PreparedStatementExecutes: cloneSourceUint64(
			metadata.gapClues.PreparedStatementExecutes,
		),
	}
	if snapshot.ServerGeneration == nil {
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingServerGeneration,
		)
	}
	if snapshot.Capacity.MaxSQLTextLength == nil {
		snapshot.Complete = false
		appendSourceMissing(&snapshot.Quality, model.SourceMissingSQLTextLength)
	}
	if sourceCapacityUnavailable(snapshot.Capacity.HistorySize) {
		snapshot.Complete = false
		appendSourceMissing(&snapshot.Quality, model.SourceMissingHistoryCapacity)
	}
	if sourceCapacityUnavailable(snapshot.Capacity.HistoryLongSize) {
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingHistoryLongCapacity,
		)
	}
	if snapshot.GapClues.QueryCacheHits == nil {
		snapshot.Complete = false
		appendSourceMissing(&snapshot.Quality, model.SourceMissingQueryCacheHits)
	}
	if snapshot.GapClues.PreparedStatementExecutes == nil {
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingPreparedStatementExecutes,
		)
	}
}

func (r *SourceReader) readSourceConsumers(
	ctx context.Context,
) (map[string]bool, bool, error) {
	rows, err := r.db.QueryContext(ctx, sourceConsumersQuery)
	if err != nil {
		_, fatal := classifyOptionalError(err)
		if fatal != nil {
			return nil, false, fatal
		}
		return nil, false, nil
	}
	defer rows.Close()

	consumers := make(map[string]bool)
	for rows.Next() {
		var name, enabled sql.NullString
		if err := rows.Scan(&name, &enabled); err != nil {
			return nil, false, nil
		}
		if !name.Valid {
			continue
		}
		consumers[name.String] = enabled.Valid &&
			strings.EqualFold(strings.TrimSpace(enabled.String), "YES")
	}
	if rows.Err() != nil {
		return nil, false, nil
	}
	for _, name := range []string{
		"events_statements_current",
		"events_statements_history",
		"events_statements_history_long",
	} {
		if _, ok := consumers[name]; !ok {
			return consumers, false, nil
		}
	}
	return consumers, true, nil
}

func (r *SourceReader) readSourceInstruments(
	ctx context.Context,
	snapshot *model.SourceSnapshot,
) error {
	rows, err := r.db.QueryContext(ctx, sourceInstrumentsQuery)
	if err != nil {
		_, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		snapshot.Coverage.StatementInstruments =
			model.SourceAvailabilityUnavailable
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingInstrumentStatus,
		)
		return nil
	}
	defer rows.Close()

	var total, covered uint64
	incomplete := false
	for rows.Next() {
		var name, enabled, timed sql.NullString
		if err := rows.Scan(&name, &enabled, &timed); err != nil {
			incomplete = true
			continue
		}
		if !name.Valid || strings.TrimSpace(name.String) == "" {
			incomplete = true
			continue
		}
		total++
		if sourceEnabledValue(enabled) && sourceEnabledValue(timed) {
			covered++
		}
	}
	if err := rows.Err(); err != nil {
		_, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		incomplete = true
	}
	availability := sourceCoverageFromCounts(total, covered)
	if incomplete && availability == model.SourceAvailabilityAvailable {
		availability = model.SourceAvailabilityPartial
	}
	snapshot.Coverage.StatementInstruments = availability
	if availability != model.SourceAvailabilityAvailable || incomplete {
		snapshot.Complete = false
		reason := model.SourceMissingStatementInstruments
		if incomplete {
			reason = model.SourceMissingInstrumentStatus
		}
		appendSourceMissing(&snapshot.Quality, reason)
	}
	return nil
}

func (r *SourceReader) readSourceThreadCoverage(
	ctx context.Context,
	snapshot *model.SourceSnapshot,
) error {
	rows, err := r.db.QueryContext(ctx, sourceThreadsQuery)
	if err != nil {
		_, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		markSourceThreadCoverageUnavailable(snapshot)
		return nil
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			_, fatal := classifyOptionalError(err)
			if fatal != nil {
				return fatal
			}
		}
		markSourceThreadCoverageUnavailable(snapshot)
		return nil
	}
	var total, instrumented, history nullableUint64
	if err := rows.Scan(&total, &instrumented, &history); err != nil ||
		!total.Valid || !instrumented.Valid || !history.Valid {
		markSourceThreadCoverageUnavailable(snapshot)
		return nil
	}
	if err := rows.Err(); err != nil {
		_, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		markSourceThreadCoverageUnavailable(snapshot)
		return nil
	}
	snapshot.Coverage.ThreadInstrumentation = sourceThreadCoverage(
		total.Value,
		instrumented.Value,
	)
	snapshot.Coverage.ThreadHistory = sourceThreadCoverage(
		total.Value,
		history.Value,
	)
	if total.Value == 0 {
		return nil
	}
	if snapshot.Coverage.ThreadInstrumentation !=
		model.SourceAvailabilityAvailable {
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingThreadInstrumentation,
		)
	}
	if snapshot.Coverage.ThreadHistory != model.SourceAvailabilityAvailable {
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingThreadHistory,
		)
	}
	return nil
}

func markSourceThreadCoverageUnavailable(snapshot *model.SourceSnapshot) {
	snapshot.Coverage.ThreadInstrumentation =
		model.SourceAvailabilityUnavailable
	snapshot.Coverage.ThreadHistory = model.SourceAvailabilityUnavailable
	snapshot.Complete = false
	appendSourceMissing(&snapshot.Quality, model.SourceMissingThreadStatus)
}

func sourceEnabledValue(value sql.NullString) bool {
	return value.Valid && strings.EqualFold(strings.TrimSpace(value.String), "YES")
}

func sourceCoverageFromCounts(total, covered uint64) model.SourceAvailability {
	if total == 0 || covered == 0 {
		return model.SourceAvailabilityUnavailable
	}
	if covered >= total {
		return model.SourceAvailabilityAvailable
	}
	return model.SourceAvailabilityPartial
}

func sourceThreadCoverage(total, covered uint64) model.SourceAvailability {
	if total == 0 {
		return model.SourceAvailabilityAvailable
	}
	return sourceCoverageFromCounts(total, covered)
}

func (r *SourceReader) readSourceTable(
	ctx context.Context,
	query string,
	origin model.SourceOrigin,
	targetDatabase string,
	metadata sourceMetadata,
	consumers map[string]bool,
	snapshot *model.SourceSnapshot,
) error {
	if origin == model.SourceOriginHistory &&
		metadata.capacity.HistorySize != nil &&
		*metadata.capacity.HistorySize == 0 {
		setSourceCoverage(snapshot, origin, model.SourceAvailabilityUnavailable)
		snapshot.Complete = false
		appendSourceMissing(&snapshot.Quality, model.SourceMissingHistoryCapacity)
		return nil
	}
	if origin == model.SourceOriginHistoryLong &&
		metadata.capacity.HistoryLongSize != nil &&
		*metadata.capacity.HistoryLongSize == 0 {
		setSourceCoverage(snapshot, origin, model.SourceAvailabilityUnavailable)
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			model.SourceMissingHistoryLongCapacity,
		)
		return nil
	}
	consumerName := sourceConsumerName(origin)
	if enabled, known := consumers[consumerName]; known && !enabled {
		setSourceCoverage(snapshot, origin, model.SourceAvailabilityDisabled)
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			sourceDisabledMissingReason(origin),
		)
		return nil
	}

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		availability := sourceAvailabilityFromAccess(access)
		setSourceCoverage(snapshot, origin, availability)
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			sourceTableMissingReason(origin, availability),
		)
		return nil
	}
	defer rows.Close()
	setSourceCoverage(snapshot, origin, model.SourceAvailabilityAvailable)

	var (
		historyThreadCounts = make(map[uint64]uint64)
		historyLongRows     uint64
	)
	for rows.Next() {
		var (
			threadID      sql.NullInt64
			eventID       sql.NullInt64
			endEventID    sql.NullInt64
			eventName     sql.NullString
			digest        sql.NullString
			sqlText       sql.NullString
			timerWaitPS   sql.NullInt64
			currentSchema sql.NullString
			nestingID     sql.NullInt64
			processListID sql.NullInt64
			threadType    sql.NullString
			collector     sql.NullBool
		)
		if err := rows.Scan(
			&threadID,
			&eventID,
			&endEventID,
			&eventName,
			&digest,
			&sqlText,
			&timerWaitPS,
			&currentSchema,
			&nestingID,
			&processListID,
			&threadType,
			&collector,
		); err != nil {
			snapshot.Complete = false
			appendSourceFlag(
				&snapshot.Quality,
				model.SourceFlagIncompleteBatch,
			)
			continue
		}
		if origin == model.SourceOriginHistoryLong {
			historyLongRows++
			if metadata.capacity.HistoryLongSize != nil &&
				*metadata.capacity.HistoryLongSize > 0 &&
				historyLongRows >= *metadata.capacity.HistoryLongSize {
				snapshot.Complete = false
				appendSourceFlag(
					&snapshot.Quality,
					model.SourceFlagHistoryLongRingFull,
				)
			}
		}
		if origin == model.SourceOriginHistory &&
			processListID.Valid && processListID.Int64 > 0 &&
			!(collector.Valid && collector.Bool) &&
			strings.EqualFold(strings.TrimSpace(threadType.String), "FOREGROUND") &&
			threadID.Valid && threadID.Int64 > 0 {
			historyThreadCounts[uint64(threadID.Int64)]++
			if metadata.capacity.HistorySize != nil &&
				*metadata.capacity.HistorySize > 0 &&
				historyThreadCounts[uint64(threadID.Int64)] >=
					*metadata.capacity.HistorySize {
				snapshot.Complete = false
				appendSourceFlag(
					&snapshot.Quality,
					model.SourceFlagHistoryRingFull,
				)
			}
		}
		if !threadID.Valid || threadID.Int64 <= 0 ||
			!eventID.Valid || eventID.Int64 <= 0 {
			snapshot.Complete = false
			appendSourceFlag(
				&snapshot.Quality,
				model.SourceFlagIncompleteBatch,
			)
			continue
		}
		if collector.Valid && collector.Bool {
			continue
		}
		if sourceIsCollectorSQLText(sqlText) {
			continue
		}
		businessThread := processListID.Valid && processListID.Int64 > 0 &&
			strings.EqualFold(strings.TrimSpace(threadType.String), "FOREGROUND")
		endedHistoryLong := origin == model.SourceOriginHistoryLong &&
			(!processListID.Valid || processListID.Int64 <= 0) &&
			(!threadType.Valid ||
				strings.TrimSpace(threadType.String) == "" ||
				strings.EqualFold(strings.TrimSpace(threadType.String), "FOREGROUND"))
		if !businessThread && !endedHistoryLong {
			continue
		}
		if nestingID.Valid && nestingID.Int64 > 0 {
			continue
		}

		observation := model.SourceObservation{
			Origin:     origin,
			ThreadID:   uint64(threadID.Int64),
			EventID:    uint64(eventID.Int64),
			TemplateID: privacy.StatementTemplate(digest.String, eventName.String),
			Scope:      sourceScopeForSchema(currentSchema, targetDatabase),
		}
		if endEventID.Valid && endEventID.Int64 > 0 {
			value := uint64(endEventID.Int64)
			observation.EndEventID = &value
		}
		if timerWaitPS.Valid && timerWaitPS.Int64 >= 0 {
			value := timerWaitPS.Int64 / 1000
			observation.ElapsedNS = &value
		}
		if !sqlText.Valid || strings.TrimSpace(sqlText.String) == "" {
			observation.Source = model.SourceIdentity{
				Kind:   model.SourceKindUnknown,
				Reason: model.SourceReasonMissingSQLText,
			}
			snapshot.Complete = false
			appendSourceFlag(&snapshot.Quality, model.SourceFlagSQLTextMissing)
		} else {
			var maxLength uint64
			if metadata.capacity.MaxSQLTextLength != nil {
				maxLength = *metadata.capacity.MaxSQLTextLength
			}
			observation.Source = privacy.ParseSource(
				sqlText.String,
				maxLength,
			)
			normalized, status := privacy.NormalizeSQLText(sqlText.String, maxLength)
			observation.DigestStatus = status
			if status == model.DigestTemplateAvailable {
				text := normalized
				observation.DigestText = &text
			}
		}
		snapshot.Observations = append(snapshot.Observations, observation)
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		availability := sourceAvailabilityFromAccess(access)
		setSourceCoverage(snapshot, origin, availability)
		snapshot.Complete = false
		appendSourceMissing(
			&snapshot.Quality,
			sourceTableMissingReason(origin, availability),
		)
	}
	return nil
}

func sourceScopeForSchema(
	schemaName sql.NullString,
	targetDatabase string,
) model.SourceScope {
	if !schemaName.Valid || strings.TrimSpace(schemaName.String) == "" {
		return model.SourceScopeUnknown
	}
	if schemaName.String == targetDatabase {
		return model.SourceScopeTargetDatabase
	}
	return model.SourceScopeOtherDatabase
}

func sourceConsumerName(origin model.SourceOrigin) string {
	switch origin {
	case model.SourceOriginCurrent:
		return "events_statements_current"
	case model.SourceOriginHistory:
		return "events_statements_history"
	default:
		return "events_statements_history_long"
	}
}

func setSourceCoverage(
	snapshot *model.SourceSnapshot,
	origin model.SourceOrigin,
	availability model.SourceAvailability,
) {
	switch origin {
	case model.SourceOriginCurrent:
		snapshot.Coverage.Current = availability
	case model.SourceOriginHistory:
		snapshot.Coverage.History = availability
	case model.SourceOriginHistoryLong:
		snapshot.Coverage.HistoryLong = availability
	}
}

func sourceAvailabilityFromAccess(
	access model.AccessState,
) model.SourceAvailability {
	switch access {
	case model.AccessOK:
		return model.SourceAvailabilityAvailable
	case model.AccessPermissionDenied:
		return model.SourceAvailabilityPermissionDenied
	case model.AccessTimeout:
		return model.SourceAvailabilityTimeout
	default:
		return model.SourceAvailabilityUnavailable
	}
}

func sourceDisabledMissingReason(origin model.SourceOrigin) string {
	switch origin {
	case model.SourceOriginCurrent:
		return model.SourceMissingCurrentDisabled
	case model.SourceOriginHistory:
		return model.SourceMissingHistoryDisabled
	default:
		return model.SourceMissingHistoryLongDisabled
	}
}

func sourceTableMissingReason(
	origin model.SourceOrigin,
	availability model.SourceAvailability,
) string {
	switch origin {
	case model.SourceOriginCurrent:
		switch availability {
		case model.SourceAvailabilityPermissionDenied:
			return model.SourceMissingCurrentPermissionDenied
		case model.SourceAvailabilityTimeout:
			return model.SourceMissingCurrentTimeout
		default:
			return model.SourceMissingCurrentUnavailable
		}
	case model.SourceOriginHistory:
		switch availability {
		case model.SourceAvailabilityPermissionDenied:
			return model.SourceMissingHistoryPermissionDenied
		case model.SourceAvailabilityTimeout:
			return model.SourceMissingHistoryTimeout
		default:
			return model.SourceMissingHistoryUnavailable
		}
	default:
		switch availability {
		case model.SourceAvailabilityPermissionDenied:
			return model.SourceMissingHistoryLongPermissionDenied
		case model.SourceAvailabilityTimeout:
			return model.SourceMissingHistoryLongTimeout
		default:
			return model.SourceMissingHistoryLongUnavailable
		}
	}
}

func newSourceQuality() model.SourceQuality {
	return model.SourceQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
}

func appendSourceMissing(quality *model.SourceQuality, reason string) {
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
	for _, existing := range quality.Missing {
		if existing == reason {
			return
		}
	}
	quality.Missing = append(quality.Missing, reason)
}

func appendSourceFlag(quality *model.SourceQuality, flag string) {
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
}

func nullableSourceUint64(value nullableUint64) *uint64 {
	if !value.Valid {
		return nil
	}
	output := value.Value
	return &output
}

func nullablePositiveSourceUint64(value nullableUint64) *uint64 {
	if !value.Valid || value.Value == 0 {
		return nil
	}
	output := value.Value
	return &output
}

func sourceCapacityUnavailable(value *uint64) bool {
	return value == nil || *value == 0
}

func cloneSourceGeneration(
	value *model.SourceServerGeneration,
) *model.SourceServerGeneration {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneSourceUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func sortSourceObservations(values []model.SourceObservation) {
	sort.Slice(values, func(i, j int) bool {
		left, right := values[i], values[j]
		if left.Origin != right.Origin {
			return sourceOriginOrder(left.Origin) < sourceOriginOrder(right.Origin)
		}
		if left.ThreadID != right.ThreadID {
			return left.ThreadID < right.ThreadID
		}
		return left.EventID < right.EventID
	})
}

func sourceOriginOrder(origin model.SourceOrigin) int {
	switch origin {
	case model.SourceOriginCurrent:
		return 0
	case model.SourceOriginHistory:
		return 1
	default:
		return 2
	}
}

func buildSourceCollectorQueryFingerprints(
	queries ...string,
) map[[sha256.Size]byte]struct{} {
	fingerprints := make(map[[sha256.Size]byte]struct{}, len(queries))
	for _, query := range queries {
		fingerprints[sha256.Sum256(
			[]byte(canonicalSourceCollectorQuery(query)),
		)] = struct{}{}
	}
	return fingerprints
}

func canonicalSourceCollectorQuery(query string) string {
	query = strings.ReplaceAll(query, sourceCollectorSQLMarker, "")
	return strings.Join(strings.Fields(query), " ")
}

func sourceIsCollectorSQLText(sqlText sql.NullString) bool {
	if !sqlText.Valid || strings.TrimSpace(sqlText.String) == "" {
		return false
	}
	if strings.Contains(sqlText.String, sourceCollectorSQLMarker) {
		return true
	}
	fingerprint := sha256.Sum256(
		[]byte(canonicalSourceCollectorQuery(sqlText.String)),
	)
	_, ok := sourceCollectorQueryFingerprints[fingerprint]
	return ok
}
