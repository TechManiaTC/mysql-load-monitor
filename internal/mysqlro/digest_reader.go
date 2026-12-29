package mysqlro

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"sync"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

const digestMetadataQuery = `SELECT
  @@server_uuid,
  CAST(UNIX_TIMESTAMP() * 1000000 AS SIGNED),
  @@performance_schema_digests_size,
  @@performance_schema_max_digest_length,
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'),
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Qcache_hits'),
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Com_stmt_execute'),
  (SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Performance_schema_digest_lost')`

const digestSummaryQuery = `SELECT
  SCHEMA_NAME,
  DIGEST,
  COUNT_STAR,
  SUM_TIMER_WAIT,
  SUM_ROWS_EXAMINED,
  SUM_ROWS_SENT,
  SUM_ROWS_AFFECTED,
  SUM_SORT_ROWS,
  SUM_CREATED_TMP_DISK_TABLES,
  SUM_NO_INDEX_USED,
  SUM_ERRORS,
  CAST(UNIX_TIMESTAMP(FIRST_SEEN) * 1000000 AS SIGNED)
FROM performance_schema.events_statements_summary_by_digest`

const digestDictionaryQuery = `SELECT DISTINCT DIGEST, DIGEST_TEXT
FROM performance_schema.events_statements_summary_by_digest
WHERE DIGEST IS NOT NULL`

type DigestReader struct {
	db         *sql.DB
	dictionary *digestDictionaryCache
}

type digestDictionaryCache struct {
	mu      sync.Mutex
	entries map[string]digestDictionaryEntry
}

type digestDictionaryEntry struct {
	Template *string
	Status   model.DigestTemplateStatus
}

func NewDigestReader(db *sql.DB) *DigestReader {
	return newDigestReaderWithCache(db, newDigestDictionaryCache())
}

func newDigestReaderWithCache(
	db *sql.DB,
	dictionary *digestDictionaryCache,
) *DigestReader {
	return &DigestReader{db: db, dictionary: dictionary}
}

func newDigestDictionaryCache() *digestDictionaryCache {
	return &digestDictionaryCache{entries: make(map[string]digestDictionaryEntry)}
}

type DigestCollector struct {
	dsn        string
	dictionary *digestDictionaryCache
}

func NewDigestCollector(dsn string) *DigestCollector {
	return &DigestCollector{dsn: dsn, dictionary: newDigestDictionaryCache()}
}

func (c *DigestCollector) ReadDigest(
	ctx context.Context,
	targetDatabase string,
) (model.DigestObservation, error) {
	db, err := Open(c.dsn)
	if err != nil {
		return model.DigestObservation{}, err
	}
	defer db.Close()
	return newDigestReaderWithCache(db, c.dictionary).ReadDigest(ctx, targetDatabase)
}

func (r *DigestReader) ReadDigest(
	ctx context.Context,
	targetDatabase string,
) (model.DigestObservation, error) {
	observation := model.DigestObservation{
		Quality: newDigestQuality(),
		Entries: []model.DigestEntry{},
	}
	before, beforeOK := r.readMetadata(ctx)
	if !beforeOK {
		appendDigestFlag(&observation, model.DigestFlagIncompleteSnapshot)
		appendDigestMissing(
			&observation,
			model.DigestReasonServerGenerationUnavailable,
		)
		return observation, nil
	}

	entries, summaryComplete := r.readSummary(ctx, targetDatabase, &observation.Quality)
	observation.Entries = entries
	observation.Complete = summaryComplete

	if before.maxDigestLength == nil {
		for index := range observation.Entries {
			if observation.Entries[index].Digest == nil {
				continue
			}
			observation.Entries[index].Template = nil
			observation.Entries[index].TemplateStatus = model.DigestTemplateTruncated
		}
		appendDigestMissing(
			&observation,
			model.DigestReasonDigestTextLimitUnavailable,
		)
	} else {
		missing := r.missingDictionaryIDs(entries)
		if len(missing) > 0 {
			dictionaryComplete := r.loadDictionary(ctx, before.maxDigestLength)
			if !dictionaryComplete {
				appendDigestMissing(
					&observation,
					model.DigestReasonTemplateDictionaryUnavailable,
				)
			}
		}
		r.applyDictionary(observation.Entries)
	}

	after, afterOK := r.readMetadata(ctx)
	if !afterOK || !sameDigestMetadata(before, after) {
		observation.Complete = false
		appendDigestFlag(&observation, model.DigestFlagIncompleteSnapshot)
		if !afterOK || after.generation == nil {
			appendDigestMissing(
				&observation,
				model.DigestReasonServerGenerationUnavailable,
			)
		} else {
			appendDigestMissing(
				&observation,
				model.DigestReasonServerGenerationChangedDuringSnapshot,
			)
		}
		return observation, nil
	}
	after.preparedStatementExecutes = readPreparedStatementExecutes(
		ctx,
		r.db,
		after.preparedStatementExecutes,
	)
	observation.ServerGeneration = after.generation
	observation.ServerTimeUnixUS = after.serverTimeUnixUS
	observation.Capacity = model.DigestCapacitySnapshot{
		DigestsSize:     cloneUint64(after.digestsSize),
		MaxDigestLength: cloneUint64(after.maxDigestLength),
	}
	observation.GapClues = model.DigestGapClueSnapshot{
		QueryCacheHits:            cloneUint64(after.queryCacheHits),
		PreparedStatementExecutes: cloneUint64(after.preparedStatementExecutes),
		DigestLost:                cloneUint64(after.digestLost),
	}
	if after.digestsSize == nil {
		appendDigestMissing(
			&observation,
			model.DigestReasonCapacityUnavailable,
		)
	}
	if after.queryCacheHits == nil {
		appendDigestMissing(
			&observation,
			model.DigestReasonQueryCacheHitsUnavailable,
		)
	}
	if after.preparedStatementExecutes == nil {
		appendDigestMissing(
			&observation,
			model.DigestReasonPreparedStatementExecutesUnavailable,
		)
	}
	if after.digestLost == nil {
		appendDigestMissing(
			&observation,
			model.DigestReasonDigestLostUnavailable,
		)
	}
	if after.digestsSize != nil && *after.digestsSize == 0 {
		observation.Complete = false
		appendDigestFlag(&observation, model.DigestFlagIncompleteSnapshot)
		appendDigestMissing(&observation, model.DigestReasonSummaryDisabled)
	}
	return observation, nil
}

func appendDigestMissing(observation *model.DigestObservation, reason string) {
	for _, existing := range observation.Quality.Missing {
		if existing == reason {
			observation.Quality.Status = model.QualityPartial
			return
		}
	}
	observation.Quality.Missing = append(observation.Quality.Missing, reason)
	observation.Quality.Status = model.QualityPartial
}

func appendDigestFlag(observation *model.DigestObservation, flag string) {
	if observation.Quality.Status != model.QualityInvalid {
		observation.Quality.Status = model.QualityPartial
	}
	for _, existing := range observation.Quality.Flags {
		if existing == flag {
			return
		}
	}
	observation.Quality.Flags = append(observation.Quality.Flags, flag)
}

func appendDigestQualityMissing(quality *model.DigestQuality, reason string) {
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

func appendDigestQualityFlag(quality *model.DigestQuality, flag string) {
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

type digestMetadata struct {
	uuid                      string
	serverTimeUnixUS          *int64
	digestsSize               *uint64
	maxDigestLength           *uint64
	generation                *model.DigestServerGeneration
	queryCacheHits            *uint64
	preparedStatementExecutes *uint64
	digestLost                *uint64
}

func (r *DigestReader) readMetadata(ctx context.Context) (digestMetadata, bool) {
	var uuid sql.NullString
	var serverTime sql.NullInt64
	var digestsSize nullableUint64
	var maxDigestLength nullableUint64
	var uptime nullableUint64
	var queryCacheHits nullableUint64
	var preparedStatementExecutes nullableUint64
	var digestLost nullableUint64
	err := r.db.QueryRowContext(ctx, digestMetadataQuery).Scan(
		&uuid,
		&serverTime,
		&digestsSize,
		&maxDigestLength,
		&uptime,
		&queryCacheHits,
		&preparedStatementExecutes,
		&digestLost,
	)
	if err != nil {
		return digestMetadata{}, false
	}
	metadata := digestMetadata{}
	if uuid.Valid && privacy.ValidServerUUID(uuid.String) {
		metadata.uuid = uuid.String
	}
	if serverTime.Valid && serverTime.Int64 > 0 {
		value := serverTime.Int64
		metadata.serverTimeUnixUS = &value
	}
	if digestsSize.Valid {
		value := digestsSize.Value
		metadata.digestsSize = &value
	}
	if maxDigestLength.Valid && maxDigestLength.Value > 0 {
		value := maxDigestLength.Value
		metadata.maxDigestLength = &value
	}
	metadata.queryCacheHits = nullableUint64Pointer(queryCacheHits)
	metadata.preparedStatementExecutes = nullableUint64Pointer(preparedStatementExecutes)
	metadata.digestLost = nullableUint64Pointer(digestLost)
	if metadata.uuid != "" &&
		metadata.serverTimeUnixUS != nil &&
		uptime.Valid {
		startedAt := *metadata.serverTimeUnixUS/1_000_000 - int64(uptime.Value)
		if startedAt >= 0 {
			metadata.generation = &model.DigestServerGeneration{
				UUID:                 metadata.uuid,
				StartedAtUnixSeconds: startedAt,
				UptimeSeconds:        uptime.Value,
			}
		}
	}
	return metadata, metadata.generation != nil
}

func sameDigestMetadata(before, after digestMetadata) bool {
	return model.SameDigestServerGeneration(
		before.generation,
		after.generation,
	)
}

func (r *DigestReader) readSummary(
	ctx context.Context,
	targetDatabase string,
	quality *model.DigestQuality,
) ([]model.DigestEntry, bool) {
	rows, err := r.db.QueryContext(ctx, digestSummaryQuery)
	if err != nil {
		appendDigestQualityFlag(quality, model.DigestFlagIncompleteSnapshot)
		appendDigestQualityMissing(quality, model.DigestReasonSummaryUnavailable)
		return []model.DigestEntry{}, false
	}
	defer rows.Close()

	aggregated := make(map[digestAggregateKey]*digestAggregate)
	complete := true
	for rows.Next() {
		var schemaName, rawDigest sql.NullString
		var countStar, timerWait nullableUint64
		var rowsExamined, rowsSent, rowsAffected nullableUint64
		var sortRows, tmpDisk, noIndex, errorsCount nullableUint64
		var firstSeen sql.NullInt64
		if err := rows.Scan(
			&schemaName,
			&rawDigest,
			&countStar,
			&timerWait,
			&rowsExamined,
			&rowsSent,
			&rowsAffected,
			&sortRows,
			&tmpDisk,
			&noIndex,
			&errorsCount,
			&firstSeen,
		); err != nil {
			complete = false
			continue
		}
		if !countStar.Valid ||
			!rowsExamined.Valid ||
			!rowsSent.Valid ||
			!rowsAffected.Valid ||
			!sortRows.Valid ||
			!tmpDisk.Valid ||
			!noIndex.Valid ||
			!errorsCount.Valid {
			complete = false
			continue
		}
		key := digestAggregateKey{}
		if rawDigest.Valid {
			normalized, ok := privacy.NormalizeMySQLDigest(rawDigest.String)
			if !ok {
				complete = false
				continue
			}
			key.digest = normalized
			scope, database := classifyDigestScope(schemaName, targetDatabase)
			key.scope = scope
			if database != nil {
				key.database = *database
			}
		} else {
			key.common = true
			key.scope = model.DigestScopeUnknown
		}
		value := aggregated[key]
		if value == nil {
			value = &digestAggregate{
				key:                   key,
				timerAllValid:         true,
				firstSeenAllAvailable: true,
			}
			aggregated[key] = value
		}
		value.add(digestRowCounters{
			counters: model.DigestCounters{
				CountStar:               countStar.Value,
				SumRowsExamined:         rowsExamined.Value,
				SumRowsSent:             rowsSent.Value,
				SumRowsAffected:         rowsAffected.Value,
				SumSortRows:             sortRows.Value,
				SumCreatedTmpDiskTables: tmpDisk.Value,
				SumNoIndexUsed:          noIndex.Value,
				SumErrors:               errorsCount.Value,
			},
			timerWait: timerWait,
			firstSeen: firstSeen,
		})
	}
	if err := rows.Err(); err != nil {
		complete = false
	}
	if !complete {
		appendDigestQualityFlag(quality, model.DigestFlagIncompleteSnapshot)
		appendDigestQualityMissing(quality, model.DigestReasonSummaryUnavailable)
	}

	entries := make([]model.DigestEntry, 0, len(aggregated))
	for _, value := range aggregated {
		entries = append(entries, value.entry())
	}
	sortDigestEntries(entries)
	return entries, complete
}

func classifyDigestScope(
	schemaName sql.NullString,
	targetDatabase string,
) (model.DigestScope, *string) {
	if !schemaName.Valid || schemaName.String == "" {
		return model.DigestScopeUnknown, nil
	}
	if schemaName.String == targetDatabase {
		return model.DigestScopeTarget, nil
	}
	if label, ok := privacy.SafeDatabaseLabel(schemaName.String); ok {
		return model.DigestScopeOther, &label
	}
	return model.DigestScopeUnknown, nil
}

type digestAggregateKey struct {
	common   bool
	scope    model.DigestScope
	database string
	digest   string
}

type digestRowCounters struct {
	counters  model.DigestCounters
	timerWait nullableUint64
	firstSeen sql.NullInt64
}

type digestAggregate struct {
	key                   digestAggregateKey
	counters              model.DigestCounters
	timerWait             uint64
	timerAllValid         bool
	firstSeen             int64
	firstSeenAllAvailable bool
}

func (a *digestAggregate) add(row digestRowCounters) {
	a.counters.CountStar += row.counters.CountStar
	a.counters.SumRowsExamined += row.counters.SumRowsExamined
	a.counters.SumRowsSent += row.counters.SumRowsSent
	a.counters.SumRowsAffected += row.counters.SumRowsAffected
	a.counters.SumSortRows += row.counters.SumSortRows
	a.counters.SumCreatedTmpDiskTables += row.counters.SumCreatedTmpDiskTables
	a.counters.SumNoIndexUsed += row.counters.SumNoIndexUsed
	a.counters.SumErrors += row.counters.SumErrors
	if !row.timerWait.Valid {
		a.timerAllValid = false
	} else {
		a.timerWait += row.timerWait.Value
	}
	if !row.firstSeen.Valid {
		a.firstSeenAllAvailable = false
	} else if a.firstSeenAllAvailable &&
		(a.firstSeen == 0 || row.firstSeen.Int64 < a.firstSeen) {
		a.firstSeen = row.firstSeen.Int64
	}
}

func (a *digestAggregate) entry() model.DigestEntry {
	if a.timerAllValid {
		value := a.timerWait
		a.counters.SumTimerWaitPS = &value
	}
	if a.firstSeenAllAvailable && a.firstSeen > 0 {
		value := a.firstSeen
		entry := baseDigestEntry(a)
		entry.FirstSeenUnixUS = &value
		return entry
	}
	return baseDigestEntry(a)
}

func baseDigestEntry(a *digestAggregate) model.DigestEntry {
	entry := model.DigestEntry{
		Scope:          a.key.scope,
		TemplateStatus: model.DigestTemplateMissing,
		Counters:       a.counters,
	}
	if a.key.common {
		entry.Scope = model.DigestScopeUnknown
		entry.TemplateStatus = model.DigestTemplateNotApplicable
		return entry
	}
	digest := a.key.digest
	entry.Digest = &digest
	if a.key.database != "" {
		database := a.key.database
		entry.Database = &database
	}
	return entry
}

func (r *DigestReader) missingDictionaryIDs(entries []model.DigestEntry) []string {
	r.dictionary.mu.Lock()
	defer r.dictionary.mu.Unlock()
	seen := make(map[string]struct{})
	for _, entry := range entries {
		if entry.Digest == nil {
			continue
		}
		if _, ok := r.dictionary.entries[*entry.Digest]; ok {
			continue
		}
		seen[*entry.Digest] = struct{}{}
	}
	output := make([]string, 0, len(seen))
	for digest := range seen {
		output = append(output, digest)
	}
	sort.Strings(output)
	return output
}

func (r *DigestReader) loadDictionary(
	ctx context.Context,
	maxDigestLength *uint64,
) bool {
	rows, err := r.db.QueryContext(ctx, digestDictionaryQuery)
	if err != nil {
		return false
	}
	defer rows.Close()

	updates := make(map[string]digestDictionaryEntry)
	complete := true
	for rows.Next() {
		var rawDigest string
		var rawText sql.NullString
		if err := rows.Scan(&rawDigest, &rawText); err != nil {
			complete = false
			continue
		}
		digest, ok := privacy.NormalizeMySQLDigest(rawDigest)
		if !ok {
			complete = false
			continue
		}
		if !rawText.Valid || rawText.String == "" {
			updates[digest] = digestDictionaryEntry{Status: model.DigestTemplateMissing}
			continue
		}
		var limit uint64
		if maxDigestLength != nil {
			limit = *maxDigestLength
		}
		sanitized, status := privacy.SanitizeDigestText(rawText.String, limit)
		entry := digestDictionaryEntry{Status: status}
		if status == model.DigestTemplateAvailable {
			value := sanitized
			entry.Template = &value
		}
		if existing, exists := updates[digest]; exists &&
			(existing.Status != entry.Status ||
				!sameOptionalString(existing.Template, entry.Template)) {
			entry = digestDictionaryEntry{Status: model.DigestTemplateUnsafe}
		}
		updates[digest] = entry
	}
	if err := rows.Err(); err != nil {
		complete = false
	}
	r.dictionary.mu.Lock()
	for digest, entry := range updates {
		if entry.Status == model.DigestTemplateMissing {
			continue
		}
		r.dictionary.entries[digest] = entry
	}
	r.dictionary.mu.Unlock()
	return complete
}

func (r *DigestReader) applyDictionary(entries []model.DigestEntry) {
	r.dictionary.mu.Lock()
	defer r.dictionary.mu.Unlock()
	for index := range entries {
		digest := entries[index].Digest
		if digest == nil {
			continue
		}
		cached, ok := r.dictionary.entries[*digest]
		if !ok {
			entries[index].Template = nil
			entries[index].TemplateStatus = model.DigestTemplateMissing
			continue
		}
		entries[index].Template = cloneString(cached.Template)
		entries[index].TemplateStatus = cached.Status
	}
}

func sortDigestEntries(entries []model.DigestEntry) {
	sort.Slice(entries, func(i, j int) bool {
		left, right := entries[i], entries[j]
		if left.Scope != right.Scope {
			return left.Scope < right.Scope
		}
		leftDB, rightDB := "", ""
		if left.Database != nil {
			leftDB = *left.Database
		}
		if right.Database != nil {
			rightDB = *right.Database
		}
		if leftDB != rightDB {
			return leftDB < rightDB
		}
		leftDigest, rightDigest := "", ""
		if left.Digest != nil {
			leftDigest = *left.Digest
		}
		if right.Digest != nil {
			rightDigest = *right.Digest
		}
		return leftDigest < rightDigest
	})
}

func newDigestQuality() model.DigestQuality {
	return model.DigestQuality{
		Status:  model.QualityOK,
		Flags:   []string{},
		Missing: []string{},
	}
}

func nullableUint64Pointer(value nullableUint64) *uint64 {
	if !value.Valid {
		return nil
	}
	output := value.Value
	return &output
}

func cloneUint64(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func cloneString(value *string) *string {
	if value == nil {
		return nil
	}
	output := *value
	return &output
}

func sameOptionalString(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

type nullableUint64 struct {
	Value uint64
	Valid bool
}

func (n *nullableUint64) Scan(source any) error {
	n.Value = 0
	n.Valid = false
	switch value := source.(type) {
	case nil:
		return nil
	case int64:
		if value < 0 {
			return fmt.Errorf("negative unsigned value")
		}
		n.Value = uint64(value)
	case uint64:
		n.Value = value
	case []byte:
		parsed, err := strconv.ParseUint(string(value), 10, 64)
		if err != nil {
			return err
		}
		n.Value = parsed
	case string:
		parsed, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return err
		}
		n.Value = parsed
	default:
		return fmt.Errorf("unsupported unsigned value")
	}
	n.Valid = true
	return nil
}
