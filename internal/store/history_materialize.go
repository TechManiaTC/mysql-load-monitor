package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/protocol"
)

const historyLookback = 10 * time.Minute

type historyGauge struct {
	min   float64
	max   float64
	sum   float64
	last  float64
	count int64
}

type historyAccumulator struct {
	bucketStart     time.Time
	category        HistoryCategory
	objectKey       string
	dimensions      map[string]string
	templateID      sql.NullInt64
	sourceID        sql.NullInt64
	sampleCount     int64
	validDurationNS int64
	gapCount        int64
	incomplete      bool
	quality         string
	flags           map[string]struct{}
	missing         map[string]struct{}
	gauges          map[string]*historyGauge
	metrics         map[string]float64
}

type historyEntry struct {
	bucketStart     time.Time
	category        HistoryCategory
	objectKey       string
	dimensions      map[string]string
	templateID      sql.NullInt64
	sourceID        sql.NullInt64
	sampleCount     int64
	validDurationNS int64
	gapCount        int64
	incomplete      bool
	quality         string
	flags           []string
	missing         []string
	metrics         map[string]float64
}

type lateHistoryContribution struct {
	Layer           HistoryLayer       `json:"layer"`
	Category        HistoryCategory    `json:"category"`
	ObjectKey       string             `json:"object_key"`
	Dimensions      map[string]string  `json:"dimensions"`
	TemplateID      *int64             `json:"template_id,omitempty"`
	SourceID        *int64             `json:"source_id,omitempty"`
	SampleCount     int64              `json:"sample_count"`
	ValidDurationNS int64              `json:"valid_duration_ns"`
	GapCount        int64              `json:"gap_count"`
	Incomplete      bool               `json:"incomplete"`
	QualityStatus   string             `json:"quality_status"`
	Flags           []string           `json:"flags"`
	Missing         []string           `json:"missing"`
	Metrics         map[string]float64 `json:"metrics"`
}

type rawHistoryRecord struct {
	captureGeneration string
	sequence          int64
	collectedAt       time.Time
	batchMonotonicNS  int64
	quality           protocol.Quality
	observations      *protocol.Observations
}

type historyPrevious struct {
	record          rawHistoryRecord
	sampleMonotonic int64
	cpu             *model.CPUSample
	digest          *model.DigestSample
	source          *model.SourceSample
	signal          *model.SignalSample
	application     *protocol.AppObservation
}

type historyContinuity struct {
	hasPrevious bool
	valid       bool
	reasons     []string
	durationNS  int64
}

func (s *Store) materializeRawBatchTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	batch protocol.Batch,
	now time.Time,
) error {
	if batch.Observations == nil {
		return nil
	}
	for _, layer := range []HistoryLayer{
		HistoryMinute,
		HistoryFiveMinute,
	} {
		bucketDuration := historyBucketDuration(layer)
		bucketStart := batch.CollectedAt.UTC().Truncate(bucketDuration)
		if err := s.materializeRawBucketTx(
			ctx,
			tx,
			instanceID,
			targetDatabase,
			bucketStart,
			layer,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) materializeLateBatchTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	batch protocol.Batch,
	now time.Time,
) ([]lateHistoryContribution, error) {
	if batch.Observations == nil {
		return []lateHistoryContribution{}, nil
	}
	age := now.UTC().Sub(batch.CollectedAt.UTC())
	layers := []HistoryLayer{}
	if age <= EventRetention {
		layers = append(layers, HistoryFiveMinute)
	}
	if age <= MinuteSummaryRetention {
		layers = append(layers, HistoryMinute)
	}
	contributions := []lateHistoryContribution{}
	for _, layer := range layers {
		bucketDuration := historyBucketDuration(layer)
		bucketStart := batch.CollectedAt.UTC().Truncate(bucketDuration)
		accumulators := make(map[string]*historyAccumulator)
		states := make(map[string]*historyPrevious)
		record := rawHistoryRecord{
			captureGeneration: batch.CaptureGeneration,
			sequence:          batch.Sequence,
			collectedAt:       batch.CollectedAt.UTC(),
			batchMonotonicNS:  batch.MonotonicNS,
			quality:           batch.Quality,
			observations:      batch.Observations,
		}
		if err := s.processHistoryRecordTx(
			ctx,
			tx,
			instanceID,
			targetDatabase,
			record,
			bucketStart,
			bucketStart.Add(bucketDuration),
			true,
			now,
			states,
			accumulators,
			true,
		); err != nil {
			return nil, err
		}
		entries := finalizeHistoryAccumulators(accumulators)
		if err := mergeHistoryEntriesTx(
			ctx,
			tx,
			historyTable(layer),
			instanceID,
			bucketStart,
			entries,
			now,
		); err != nil {
			return nil, err
		}
		for _, entry := range entries {
			contributions = append(
				contributions,
				lateHistoryContributionFromEntry(layer, entry),
			)
		}
	}
	return contributions, nil
}

func saveLateHistoryContributionsTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	batch protocol.Batch,
	contributions []lateHistoryContribution,
) error {
	if len(contributions) == 0 {
		return nil
	}
	encoded, err := json.Marshal(contributions)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx,
		`UPDATE ingest_gaps
		 SET late_history_json = ?
		 WHERE instance_id = ? AND capture_generation = ? AND sequence = ?`,
		string(encoded),
		instanceID,
		batch.CaptureGeneration,
		batch.Sequence,
	)
	return err
}

func (s *Store) materializeRawBucketTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	bucketStart time.Time,
	layer HistoryLayer,
	now time.Time,
) error {
	bucketStart = bucketStart.UTC()
	bucketDuration := historyBucketDuration(layer)
	rangeStart := bucketStart.Add(-historyLookback)
	records, err := readRawHistoryRecords(
		ctx,
		tx,
		instanceID,
		rangeStart,
		bucketStart.Add(bucketDuration),
	)
	if err != nil {
		return err
	}
	previous, err := readPreviousRawHistoryRecords(
		ctx,
		tx,
		instanceID,
		rangeStart,
	)
	if err != nil {
		return err
	}
	if len(previous) > 0 {
		records = append(previous, records...)
	}
	accumulators := make(map[string]*historyAccumulator)
	states := make(map[string]*historyPrevious)
	for _, record := range records {
		if err := s.processHistoryRecordTx(
			ctx,
			tx,
			instanceID,
			targetDatabase,
			record,
			bucketStart,
			bucketStart.Add(bucketDuration),
			false,
			now,
			states,
			accumulators,
			false,
		); err != nil {
			return err
		}
	}
	entries := finalizeHistoryAccumulators(accumulators)
	entries, err = s.mergeStoredLateHistoryTx(
		ctx,
		tx,
		instanceID,
		layer,
		bucketStart,
		entries,
	)
	if err != nil {
		return err
	}
	table := historyTable(layer)
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM `+table+`
		 WHERE instance_id = ? AND bucket_start = ? AND category <> ?`,
		instanceID,
		bucketStart.UnixNano(),
		string(HistoryEvent),
	); err != nil {
		return fmt.Errorf("replace history bucket: %w", err)
	}
	for _, entry := range entries {
		if err := upsertHistoryEntryTx(
			ctx,
			tx,
			table,
			instanceID,
			bucketStart,
			entry,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func lateHistoryContributionFromEntry(
	layer HistoryLayer,
	entry historyEntry,
) lateHistoryContribution {
	contribution := lateHistoryContribution{
		Layer:           layer,
		Category:        entry.category,
		ObjectKey:       entry.objectKey,
		Dimensions:      cloneStringValues(entry.dimensions),
		SampleCount:     entry.sampleCount,
		ValidDurationNS: entry.validDurationNS,
		GapCount:        entry.gapCount,
		Incomplete:      entry.incomplete,
		QualityStatus:   entry.quality,
		Flags:           append([]string{}, entry.flags...),
		Missing:         append([]string{}, entry.missing...),
		Metrics:         make(map[string]float64, len(entry.metrics)),
	}
	if entry.templateID.Valid {
		value := entry.templateID.Int64
		contribution.TemplateID = &value
	}
	if entry.sourceID.Valid {
		value := entry.sourceID.Int64
		contribution.SourceID = &value
	}
	for key, value := range entry.metrics {
		contribution.Metrics[key] = value
	}
	return contribution
}

func (c lateHistoryContribution) historyEntry(bucketStart time.Time) historyEntry {
	entry := historyEntry{
		bucketStart:     bucketStart.UTC(),
		category:        c.Category,
		objectKey:       c.ObjectKey,
		dimensions:      cloneStringValues(c.Dimensions),
		sampleCount:     c.SampleCount,
		validDurationNS: c.ValidDurationNS,
		gapCount:        c.GapCount,
		incomplete:      c.Incomplete,
		quality:         c.QualityStatus,
		flags:           append([]string{}, c.Flags...),
		missing:         append([]string{}, c.Missing...),
		metrics:         make(map[string]float64, len(c.Metrics)),
	}
	if c.TemplateID != nil {
		entry.templateID = sql.NullInt64{Int64: *c.TemplateID, Valid: true}
	}
	if c.SourceID != nil {
		entry.sourceID = sql.NullInt64{Int64: *c.SourceID, Valid: true}
	}
	for key, value := range c.Metrics {
		entry.metrics[key] = value
	}
	return entry
}

func (s *Store) mergeStoredLateHistoryTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	layer HistoryLayer,
	bucketStart time.Time,
	entries []historyEntry,
) ([]historyEntry, error) {
	bucketEnd := bucketStart.Add(historyBucketDuration(layer))
	rows, err := tx.QueryContext(
		ctx,
		`SELECT late_history_json
		 FROM ingest_gaps
		 WHERE instance_id = ?
		   AND collected_at >= ?
		   AND collected_at < ?
		   AND late_history_json IS NOT NULL
		   AND late_history_json <> ''
		 ORDER BY collected_at, capture_generation, sequence`,
		instanceID,
		bucketStart.UTC().UnixNano(),
		bucketEnd.UTC().UnixNano(),
	)
	if err != nil {
		return nil, err
	}
	encodedContributions := []string{}
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			_ = rows.Close()
			return nil, err
		}
		encodedContributions = append(encodedContributions, encoded)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(encodedContributions) == 0 {
		return entries, nil
	}

	byKey := make(map[string]historyEntry, len(entries))
	for _, entry := range entries {
		key := string(entry.category) + "\x00" + entry.objectKey
		byKey[key] = entry
	}
	for _, encoded := range encodedContributions {
		var contributions []lateHistoryContribution
		if err := json.Unmarshal([]byte(encoded), &contributions); err != nil {
			return nil, fmt.Errorf("decode late history contribution: %w", err)
		}
		for _, contribution := range contributions {
			if contribution.Layer != layer {
				continue
			}
			entry := contribution.historyEntry(bucketStart)
			key := string(entry.category) + "\x00" + entry.objectKey
			if existing, exists := byKey[key]; exists {
				byKey[key] = mergeHistoryEntry(existing, entry)
			} else {
				byKey[key] = entry
			}
		}
	}
	merged := make([]historyEntry, 0, len(byKey))
	for _, entry := range byKey {
		merged = append(merged, entry)
	}
	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].category != merged[j].category {
			return merged[i].category < merged[j].category
		}
		return merged[i].objectKey < merged[j].objectKey
	})
	return merged, nil
}

func readPreviousRawHistoryRecords(
	ctx context.Context,
	queryer historyQueryer,
	instanceID string,
	before time.Time,
) ([]rawHistoryRecord, error) {
	var timestamp sql.NullInt64
	err := queryer.QueryRowContext(
		ctx,
		`SELECT MAX(b.collected_at)
		 FROM batches b
		 JOIN batch_observations bo
		   ON bo.instance_id = b.instance_id
		  AND bo.capture_generation = b.capture_generation
		  AND bo.sequence = b.sequence
		 WHERE b.instance_id = ?
		   AND b.collected_at < ?`,
		instanceID,
		before.UTC().UnixNano(),
	).Scan(&timestamp)
	if err != nil {
		return nil, err
	}
	if !timestamp.Valid {
		return nil, nil
	}
	at := time.Unix(0, timestamp.Int64).UTC()
	records, err := readRawHistoryRecords(
		ctx,
		queryer,
		instanceID,
		at,
		at.Add(time.Nanosecond),
	)
	if err != nil || len(records) == 0 {
		return nil, err
	}
	return records, nil
}

func readRawHistoryRecords(
	ctx context.Context,
	queryer historyQueryer,
	instanceID string,
	start time.Time,
	end time.Time,
) ([]rawHistoryRecord, error) {
	rows, err := queryer.QueryContext(
		ctx,
		`SELECT b.capture_generation,
		        b.sequence,
		        b.collected_at,
		        b.monotonic_ns,
		        b.quality_status,
		        b.quality_flags,
		        bo.collected_at,
		        bo.server_generation,
		        bo.cpu_json,
		        bo.digest_json,
		        bo.source_json,
		        bo.signal_json,
		        bo.attribution_json,
		        bo.application_json
		 FROM batches b
		 LEFT JOIN batch_observations bo
		   ON bo.instance_id = b.instance_id
		  AND bo.capture_generation = b.capture_generation
		  AND bo.sequence = b.sequence
		 WHERE b.instance_id = ?
		   AND b.collected_at >= ?
		   AND b.collected_at < ?
		 ORDER BY b.collected_at, b.monotonic_ns,
		          b.capture_generation, b.sequence`,
		instanceID,
		start.UTC().UnixNano(),
		end.UTC().UnixNano(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []rawHistoryRecord{}
	for rows.Next() {
		var record rawHistoryRecord
		var collectedAt int64
		var qualityStatus, qualityFlags string
		var observationCollected sql.NullInt64
		var serverGeneration, cpuJSON, digestJSON, sourceJSON sql.NullString
		var signalJSON, attributionJSON, applicationJSON sql.NullString
		if err := rows.Scan(
			&record.captureGeneration,
			&record.sequence,
			&collectedAt,
			&record.batchMonotonicNS,
			&qualityStatus,
			&qualityFlags,
			&observationCollected,
			&serverGeneration,
			&cpuJSON,
			&digestJSON,
			&sourceJSON,
			&signalJSON,
			&attributionJSON,
			&applicationJSON,
		); err != nil {
			return nil, err
		}
		record.collectedAt = time.Unix(0, collectedAt).UTC()
		record.quality.Status = qualityStatus
		if record.quality.Flags, err = decodeJSONStringList(qualityFlags); err != nil {
			return nil, err
		}
		if !observationCollected.Valid {
			result = append(result, record)
			continue
		}
		observations := &protocol.Observations{
			ServerGeneration: serverGeneration.String,
		}
		if err := decodeObservationJSON(cpuJSON, &observations.CPU); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(digestJSON, &observations.Digest); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(sourceJSON, &observations.Source); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(signalJSON, &observations.Signal); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(attributionJSON, &observations.Attribution); err != nil {
			return nil, err
		}
		if err := decodeObservationJSON(applicationJSON, &observations.Application); err != nil {
			return nil, err
		}
		record.observations = observations
		result = append(result, record)
	}
	return result, rows.Err()
}

func (s *Store) processHistoryRecordTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	targetDatabase string,
	record rawHistoryRecord,
	bucketStart time.Time,
	bucketEnd time.Time,
	forceInBucket bool,
	now time.Time,
	states map[string]*historyPrevious,
	accumulators map[string]*historyAccumulator,
	late bool,
) error {
	inBucket := forceInBucket ||
		(!record.collectedAt.Before(bucketStart) &&
			record.collectedAt.Before(bucketEnd))
	if record.observations == nil {
		return nil
	}
	observations := record.observations
	if observations.CPU != nil {
		previous := states["cpu"]
		if inBucket {
			s.accumulateCPUHistory(
				accumulators,
				bucketStart,
				targetDatabase,
				record,
				observations.CPU,
				previous,
			)
		}
		states["cpu"] = &historyPrevious{
			record:          record,
			sampleMonotonic: observations.CPU.MonotonicNS,
			cpu:             observations.CPU,
		}
	}
	if observations.Signal != nil {
		previous := states["signal"]
		if inBucket {
			s.accumulateSignalHistory(
				accumulators,
				bucketStart,
				targetDatabase,
				record,
				observations.Signal,
				previous,
			)
		}
		states["signal"] = &historyPrevious{
			record:          record,
			sampleMonotonic: observations.Signal.MonotonicNS,
			signal:          observations.Signal,
		}
	}
	if observations.Digest != nil {
		previous := states["digest"]
		if inBucket {
			if err := s.accumulateDigestHistoryTx(
				ctx,
				tx,
				instanceID,
				bucketStart,
				record,
				observations.Digest,
				previous,
				now,
				accumulators,
			); err != nil {
				return err
			}
		}
		states["digest"] = &historyPrevious{
			record:          record,
			sampleMonotonic: observations.Digest.MonotonicNS,
			digest:          observations.Digest,
		}
	}
	if observations.Source != nil {
		previous := states["source"]
		if inBucket {
			if err := s.accumulateSourceHistoryTx(
				ctx,
				tx,
				instanceID,
				bucketStart,
				record,
				observations.Source,
				previous,
				now,
				accumulators,
			); err != nil {
				return err
			}
		}
		states["source"] = &historyPrevious{
			record:          record,
			sampleMonotonic: observations.Source.MonotonicNS,
			source:          observations.Source,
		}
	}
	if observations.Application != nil {
		previous := states["application"]
		if inBucket {
			accumulatorsForApplication(
				accumulators,
				bucketStart,
				record,
				observations.Application,
				previous,
			)
		}
		states["application"] = &historyPrevious{
			record:          record,
			sampleMonotonic: observations.Application.MonotonicNS,
			application:     observations.Application,
		}
	}
	if late {
		for _, accumulator := range accumulators {
			accumulator.addFlag("late_upload")
			accumulator.addFlag("unpaired_sample")
			accumulator.incomplete = true
		}
	}
	return nil
}

func (s *Store) accumulateCPUHistory(
	accumulators map[string]*historyAccumulator,
	bucketStart time.Time,
	targetDatabase string,
	record rawHistoryRecord,
	sample *model.CPUSample,
	previous *historyPrevious,
) {
	accumulator := historyAccumulatorFor(
		accumulators,
		bucketStart,
		HistoryDatabase,
		"target_database",
		map[string]string{
			"scope":    "target_database",
			"database": targetDatabase,
		},
		sql.NullInt64{},
		sql.NullInt64{},
	)
	accumulator.sampleCount++
	accumulator.addQuality(
		string(sample.Quality.Status),
		append(append([]string{}, record.quality.Flags...), sample.Quality.Flags...),
		sample.Quality.Missing,
	)
	continuity := historyContinuityFor(
		previous,
		record,
		sample.MonotonicNS,
		5*time.Second,
	)
	if previous != nil && previous.cpu != nil {
		continuity = mergeCPUContinuity(
			*previous.cpu,
			*sample,
			continuity,
		)
	}
	if continuity.hasPrevious && !continuity.valid {
		accumulator.addGapReasons(continuity.reasons)
	}
	if continuity.valid {
		accumulator.validDurationNS += continuity.durationNS
	}
	if sample.Host.LogicalCPUs != nil {
		accumulator.addGauge("logical_cpus", float64(*sample.Host.LogicalCPUs))
	}
	if sample.Capacity.QuotaCores != nil {
		accumulator.addGauge("quota_cores", *sample.Capacity.QuotaCores)
	}
	if !continuity.valid || previous == nil || previous.cpu == nil {
		return
	}
	prev := previous.cpu
	if prev.Host.ClockTicksPerSecond == nil ||
		sample.Host.ClockTicksPerSecond == nil ||
		*prev.Host.ClockTicksPerSecond == 0 ||
		continuity.durationNS <= 0 {
		return
	}
	seconds := float64(continuity.durationNS) / float64(time.Second)
	ticksPerSecond := float64(*sample.Host.ClockTicksPerSecond)
	if prev.Target.CPUTicks != nil && sample.Target.CPUTicks != nil {
		if *sample.Target.CPUTicks < *prev.Target.CPUTicks {
			accumulator.addGap("process_counter_regression")
		} else {
			ticks := float64(*sample.Target.CPUTicks - *prev.Target.CPUTicks)
			accumulator.addGauge("mysql_cores", ticks/ticksPerSecond/seconds)
		}
	}
	if prev.Host.BusyTicks != nil && sample.Host.BusyTicks != nil {
		if *sample.Host.BusyTicks < *prev.Host.BusyTicks {
			accumulator.addGap("host_counter_regression")
		} else {
			ticks := float64(*sample.Host.BusyTicks - *prev.Host.BusyTicks)
			accumulator.addGauge("host_busy_cores", ticks/ticksPerSecond/seconds)
		}
	}
}

func (s *Store) accumulateSignalHistory(
	accumulators map[string]*historyAccumulator,
	bucketStart time.Time,
	targetDatabase string,
	record rawHistoryRecord,
	sample *model.SignalSample,
	previous *historyPrevious,
) {
	accumulator := historyAccumulatorFor(
		accumulators,
		bucketStart,
		HistoryDatabase,
		"target_database",
		map[string]string{
			"scope":    "target_database",
			"database": targetDatabase,
		},
		sql.NullInt64{},
		sql.NullInt64{},
	)
	accumulator.sampleCount++
	accumulator.addQuality(
		string(sample.Quality.Status),
		append(append([]string{}, record.quality.Flags...), sample.Quality.Flags...),
		sample.Quality.Missing,
	)
	continuity := historyContinuityFor(
		previous,
		record,
		sample.MonotonicNS,
		10*time.Second,
	)
	if previous != nil && previous.signal != nil &&
		previous.signal.ServerGeneration != "" &&
		sample.ServerGeneration != "" &&
		previous.signal.ServerGeneration != sample.ServerGeneration {
		continuity.valid = false
		continuity.reasons = append(continuity.reasons, "server_generation_changed")
	}
	if previous != nil && previous.signal != nil &&
		previous.signal.Global.UptimeSeconds != nil &&
		sample.Global.UptimeSeconds != nil &&
		*sample.Global.UptimeSeconds < *previous.signal.Global.UptimeSeconds {
		continuity.valid = false
		continuity.reasons = append(continuity.reasons, "server_generation_changed")
	}
	continuity.reasons = uniqueSortedStrings(continuity.reasons)
	if continuity.hasPrevious && !continuity.valid {
		accumulator.addGapReasons(continuity.reasons)
	}
	if continuity.valid {
		accumulator.validDurationNS += continuity.durationNS
	}
	addUintGauge := func(name string, value *uint64) {
		if value != nil {
			accumulator.addGauge(name, float64(*value))
		}
	}
	addUintGauge("threads_connected", sample.Global.ThreadsConnected)
	addUintGauge("threads_running", sample.Global.ThreadsRunning)
	addUintGauge("max_connections", sample.Global.MaxConnections)
	addUintGauge("row_lock_current_waits", sample.Global.RowLockCurrentWaits)
	addUintGauge("connection_refusal_total", sample.Global.ConnectionRefusalTotal)
	addUintGauge("innodb_data_read", sample.Global.InnodbDataRead)
	addUintGauge("innodb_data_reads", sample.Global.InnodbDataReads)
	addUintGauge("innodb_data_written", sample.Global.InnodbDataWritten)
	addUintGauge("innodb_data_writes", sample.Global.InnodbDataWrites)
	addUintGauge("innodb_log_waits", sample.Global.InnodbLogWaits)
	addUintGauge("innodb_log_write_requests", sample.Global.InnodbLogWriteRequests)
	addUintGauge("innodb_log_writes", sample.Global.InnodbLogWrites)
	addUintGauge("innodb_buffer_pool_wait_free", sample.Global.InnodbBufferPoolWaitFree)
	addUintGauge("innodb_buffer_pool_read_requests", sample.Global.InnodbBufferPoolReadRequests)
	addUintGauge("innodb_buffer_pool_reads", sample.Global.InnodbBufferPoolReads)
	addUintGauge("innodb_data_pending_reads", sample.Global.InnodbDataPendingReads)
	addUintGauge("innodb_data_pending_writes", sample.Global.InnodbDataPendingWrites)
	addUintGauge("innodb_os_log_pending_fsyncs", sample.Global.InnodbOSLogPendingFsyncs)
	addUintGauge("innodb_os_log_pending_writes", sample.Global.InnodbOSLogPendingWrites)
	if sample.Global.ThreadsConnected != nil &&
		sample.Global.MaxConnections != nil &&
		*sample.Global.MaxConnections > 0 {
		accumulator.addGauge(
			"connection_utilization",
			float64(*sample.Global.ThreadsConnected)/float64(*sample.Global.MaxConnections),
		)
	}
	if continuity.valid && previous != nil && previous.signal != nil &&
		previous.signal.Global.ConnectionRefusalTotal != nil &&
		sample.Global.ConnectionRefusalTotal != nil {
		if *sample.Global.ConnectionRefusalTotal <
			*previous.signal.Global.ConnectionRefusalTotal {
			accumulator.addGap("connection_refusal_counter_regression")
		} else {
			accumulator.addMetric(
				"connection_refusal_delta",
				float64(*sample.Global.ConnectionRefusalTotal-
					*previous.signal.Global.ConnectionRefusalTotal),
			)
		}
	}
	if continuity.valid && previous != nil && previous.signal != nil {
		regressed := historySignalIOCounterRegressed(
			previous.signal.Global,
			sample.Global,
		)
		if regressed {
			accumulator.addGap(model.FlagInnodbIOCounterRegression)
		} else {
			addSignalIODelta := func(name string, current, prior *uint64) {
				if current != nil && prior != nil && *current >= *prior {
					accumulator.addMetric(name, float64(*current-*prior))
				}
			}
			addSignalIODelta(
				"innodb_data_read_delta",
				sample.Global.InnodbDataRead,
				previous.signal.Global.InnodbDataRead,
			)
			addSignalIODelta(
				"innodb_data_reads_delta",
				sample.Global.InnodbDataReads,
				previous.signal.Global.InnodbDataReads,
			)
			addSignalIODelta(
				"innodb_data_written_delta",
				sample.Global.InnodbDataWritten,
				previous.signal.Global.InnodbDataWritten,
			)
			addSignalIODelta(
				"innodb_data_writes_delta",
				sample.Global.InnodbDataWrites,
				previous.signal.Global.InnodbDataWrites,
			)
			addSignalIODelta(
				"innodb_log_waits_delta",
				sample.Global.InnodbLogWaits,
				previous.signal.Global.InnodbLogWaits,
			)
			addSignalIODelta(
				"innodb_log_write_requests_delta",
				sample.Global.InnodbLogWriteRequests,
				previous.signal.Global.InnodbLogWriteRequests,
			)
			addSignalIODelta(
				"innodb_log_writes_delta",
				sample.Global.InnodbLogWrites,
				previous.signal.Global.InnodbLogWrites,
			)
			addSignalIODelta(
				"innodb_buffer_pool_wait_free_delta",
				sample.Global.InnodbBufferPoolWaitFree,
				previous.signal.Global.InnodbBufferPoolWaitFree,
			)
			addSignalIODelta(
				"innodb_buffer_pool_read_requests_delta",
				sample.Global.InnodbBufferPoolReadRequests,
				previous.signal.Global.InnodbBufferPoolReadRequests,
			)
			addSignalIODelta(
				"innodb_buffer_pool_reads_delta",
				sample.Global.InnodbBufferPoolReads,
				previous.signal.Global.InnodbBufferPoolReads,
			)
		}
	}
}

func historySignalIOCounterRegressed(
	previous model.SignalGlobalSnapshot,
	current model.SignalGlobalSnapshot,
) bool {
	for _, pair := range [][2]*uint64{
		{current.InnodbDataRead, previous.InnodbDataRead},
		{current.InnodbDataReads, previous.InnodbDataReads},
		{current.InnodbDataWritten, previous.InnodbDataWritten},
		{current.InnodbDataWrites, previous.InnodbDataWrites},
		{current.InnodbLogWaits, previous.InnodbLogWaits},
		{current.InnodbLogWriteRequests, previous.InnodbLogWriteRequests},
		{current.InnodbLogWrites, previous.InnodbLogWrites},
		{current.InnodbBufferPoolWaitFree, previous.InnodbBufferPoolWaitFree},
		{
			current.InnodbBufferPoolReadRequests,
			previous.InnodbBufferPoolReadRequests,
		},
		{current.InnodbBufferPoolReads, previous.InnodbBufferPoolReads},
	} {
		if pair[0] != nil && pair[1] != nil && *pair[0] < *pair[1] {
			return true
		}
	}
	return false
}

func (s *Store) accumulateDigestHistoryTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	bucketStart time.Time,
	record rawHistoryRecord,
	sample *model.DigestSample,
	previous *historyPrevious,
	now time.Time,
	accumulators map[string]*historyAccumulator,
) error {
	continuity := historyContinuityFor(
		previous,
		record,
		sample.MonotonicNS,
		20*time.Second,
	)
	continuity.reasons = append(
		continuity.reasons,
		sample.Quality.Flags...,
	)
	if !sample.Complete {
		continuity.reasons = append(
			continuity.reasons,
			"incomplete_snapshot",
		)
	}
	if previous != nil && previous.digest != nil {
		if previous.digest.ServerGeneration != nil ||
			sample.ServerGeneration != nil {
			if !model.SameDigestServerGeneration(
				previous.digest.ServerGeneration,
				sample.ServerGeneration,
			) {
				continuity.reasons = append(
					continuity.reasons,
					model.DigestFlagServerGenerationChanged,
				)
			}
		}
	}
	continuity.reasons = uniqueSortedStrings(continuity.reasons)
	if len(continuity.reasons) > 0 {
		continuity.valid = false
	}
	previousEntries := map[string]model.DigestEntry{}
	if previous != nil && previous.digest != nil {
		for _, entry := range previous.digest.Entries {
			key, ok := digestEntryKey(entry)
			if ok {
				previousEntries[key] = entry
			}
		}
	}
	for _, entry := range sample.Entries {
		key, ok := digestEntryKey(entry)
		if !ok {
			continue
		}
		dimensions := map[string]string{
			"scope":           string(entry.Scope),
			"database":        digestEntryDatabase(entry),
			"digest":          *entry.Digest,
			"template_status": string(entry.TemplateStatus),
		}
		var templateID sql.NullInt64
		if entry.Template != nil && strings.TrimSpace(*entry.Template) != "" {
			var err error
			templateID, err = ensureTemplateDictionaryTx(
				ctx,
				tx,
				now,
				record.collectedAt,
				string(entry.Scope),
				digestEntryDatabase(entry),
				*entry.Digest,
				*entry.Template,
			)
			if err != nil {
				return err
			}
		}
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistorySQL,
			key,
			dimensions,
			templateID,
			sql.NullInt64{},
		)
		accumulator.sampleCount++
		accumulator.addQuality(
			string(sample.Quality.Status),
			append(append([]string{}, record.quality.Flags...), sample.Quality.Flags...),
			sample.Quality.Missing,
		)
		if !sample.Complete {
			accumulator.addFlag("incomplete_snapshot")
			accumulator.incomplete = true
		}
		if continuity.hasPrevious && !continuity.valid {
			accumulator.addGapReasons(continuity.reasons)
		} else if continuity.valid {
			accumulator.validDurationNS += continuity.durationNS
		}
		if previous == nil || previous.digest == nil {
			continue
		}
		prior, exists := previousEntries[key]
		if !exists {
			accumulator.addFlag("unpaired_sample")
			continue
		}
		if !continuity.valid {
			continue
		}
		delta, regressed := digestCounterDelta(prior.Counters, entry.Counters)
		if regressed {
			accumulator.addGap(model.DigestFlagCounterRegression)
			continue
		}
		accumulator.addMetric("completions_total", float64(delta.CountStar))
		accumulator.addMetric(
			"timer_wait_ps_total",
			float64(valueOrZero(delta.SumTimerWaitPS)),
		)
		accumulator.addMetric("rows_examined_total", float64(delta.SumRowsExamined))
		accumulator.addMetric("rows_sent_total", float64(delta.SumRowsSent))
		accumulator.addMetric("rows_affected_total", float64(delta.SumRowsAffected))
		accumulator.addMetric("sort_rows_total", float64(delta.SumSortRows))
		accumulator.addMetric(
			"tmp_disk_tables_total",
			float64(delta.SumCreatedTmpDiskTables),
		)
		accumulator.addMetric("no_index_used_total", float64(delta.SumNoIndexUsed))
		accumulator.addMetric("errors_total", float64(delta.SumErrors))
		if continuity.durationNS > 0 {
			seconds := float64(continuity.durationNS) / float64(time.Second)
			accumulator.addGauge(
				"completions_per_second",
				float64(delta.CountStar)/seconds,
			)
			accumulator.addGauge(
				"rows_examined_per_second",
				float64(delta.SumRowsExamined)/seconds,
			)
		}
	}
	return nil
}

func (s *Store) accumulateSourceHistoryTx(
	ctx context.Context,
	tx *sql.Tx,
	instanceID string,
	bucketStart time.Time,
	record rawHistoryRecord,
	sample *model.SourceSample,
	previous *historyPrevious,
	now time.Time,
	accumulators map[string]*historyAccumulator,
) error {
	continuity := historyContinuityFor(
		previous,
		record,
		sample.MonotonicNS,
		5*time.Second,
	)
	continuity.reasons = append(continuity.reasons, sample.Quality.Flags...)
	if !sample.Complete {
		continuity.reasons = append(
			continuity.reasons,
			model.SourceFlagCoverageIncomplete,
		)
	}
	continuity.reasons = uniqueSortedStrings(continuity.reasons)
	if len(continuity.reasons) > 0 {
		continuity.valid = false
	}
	for _, observation := range sample.Observations {
		key, dimensions, sourceID, err := ensureSourceDictionaryTx(
			ctx,
			tx,
			now,
			record.collectedAt,
			observation.Source,
		)
		if err != nil {
			return err
		}
		dimensions["scope"] = string(observation.Scope)
		dimensions["template_id"] = observation.TemplateID
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistorySource,
			key,
			dimensions,
			sql.NullInt64{},
			sourceID,
		)
		accumulator.sampleCount++
		accumulator.addMetric("observed_entries", 1)
		accumulator.addQuality(
			string(sample.Quality.Status),
			append(append([]string{}, record.quality.Flags...), sample.Quality.Flags...),
			sample.Quality.Missing,
		)
		if !sample.Complete {
			accumulator.addFlag("source_coverage_incomplete")
			accumulator.incomplete = true
		}
		if continuity.hasPrevious && !continuity.valid {
			accumulator.addGapReasons(continuity.reasons)
		} else if continuity.valid {
			accumulator.validDurationNS += continuity.durationNS
		}
	}
	return nil
}

func accumulatorsForApplication(
	accumulators map[string]*historyAccumulator,
	bucketStart time.Time,
	record rawHistoryRecord,
	app *protocol.AppObservation,
	previous *historyPrevious,
) {
	if !app.Enabled || app.Status == protocol.AppStatusDisabled {
		return
	}
	continuity := historyContinuityFor(
		previous,
		record,
		app.MonotonicNS,
		30*time.Second,
	)
	if previous != nil && previous.application != nil &&
		previous.application.Generation != "" &&
		app.Generation != "" &&
		previous.application.Generation != app.Generation {
		continuity.valid = false
		continuity.reasons = append(
			continuity.reasons,
			"application_generation_changed",
		)
	}
	continuity.reasons = uniqueSortedStrings(continuity.reasons)
	appStatus := applicationQualityStatus(app.Status)
	groups := []struct {
		name  string
		group protocol.AppGroupSummary
	}{
		{"hikaricp", app.Groups.HikariCP},
		{"tomcat", app.Groups.Tomcat},
		{"jvm", app.Groups.JVM},
		{"http", app.Groups.HTTP},
	}
	for _, item := range groups {
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistoryApplicationGroup,
			item.name,
			map[string]string{
				"application":     app.Application,
				"target_database": app.TargetDatabase,
				"status":          item.group.Status,
				"freshness":       item.group.Freshness,
			},
			sql.NullInt64{},
			sql.NullInt64{},
		)
		accumulator.sampleCount++
		accumulator.addQuality(appStatus, record.quality.Flags, nil)
		if item.group.Status != protocol.AppGroupAvailable {
			accumulator.addFlag("application_group_" + item.group.Status)
			if item.group.Status != protocol.AppGroupPartial {
				accumulator.incomplete = true
			}
		}
		if item.group.Freshness != protocol.AppFreshnessCurrent {
			accumulator.addFlag("application_" + item.group.Freshness)
			accumulator.incomplete = true
		}
		if continuity.hasPrevious && !continuity.valid {
			accumulator.addGapReasons(continuity.reasons)
		} else if continuity.valid {
			accumulator.validDurationNS += continuity.durationNS
		}
		if item.group.Status == protocol.AppGroupAvailable ||
			item.group.Status == protocol.AppGroupPartial {
			accumulator.addMetric("available_samples", 1)
		}
		if item.group.Freshness == protocol.AppFreshnessCurrent {
			accumulator.addMetric("current_samples", 1)
		}
	}
	previousPools := map[string]protocol.AppPoolObservation{}
	if previous != nil && previous.application != nil {
		for _, pool := range previous.application.Pools {
			previousPools[pool.Alias] = pool
		}
	}
	for _, pool := range app.Pools {
		key := app.Application + "|" + pool.Alias + "|" + pool.TargetDatabase
		accumulator := historyAccumulatorFor(
			accumulators,
			bucketStart,
			HistoryApplicationPool,
			key,
			map[string]string{
				"application":     app.Application,
				"alias":           pool.Alias,
				"target_database": pool.TargetDatabase,
				"mapping":         pool.Mapping,
				"status":          pool.Status,
				"generation":      app.Generation,
			},
			sql.NullInt64{},
			sql.NullInt64{},
		)
		accumulator.sampleCount++
		accumulator.addQuality(appStatus, record.quality.Flags, nil)
		if pool.Mapping != protocol.AppPoolMappingMatched {
			accumulator.addFlag("application_pool_mapping_" + pool.Mapping)
			accumulator.incomplete = true
		}
		if pool.Status != protocol.AppGroupAvailable {
			accumulator.addFlag("application_pool_" + pool.Status)
			if pool.Status != protocol.AppGroupPartial {
				accumulator.incomplete = true
			}
		}
		if continuity.hasPrevious && !continuity.valid {
			accumulator.addGapReasons(continuity.reasons)
		} else if continuity.valid {
			accumulator.validDurationNS += continuity.durationNS
		}
		addFloatGauge := func(name string, value *float64) {
			if value != nil {
				accumulator.addGauge(name, *value)
			}
		}
		addFloatGauge("active", pool.Active)
		addFloatGauge("idle", pool.Idle)
		addFloatGauge("max", pool.Max)
		addFloatGauge("pending", pool.Pending)
		prior, exists := previousPools[pool.Alias]
		if continuity.valid && exists {
			addAppCounterDelta(
				accumulator,
				"timeout_total_delta",
				prior.TimeoutTotal,
				pool.TimeoutTotal,
			)
			addAppCounterDelta(
				accumulator,
				"acquire_count_delta",
				prior.AcquireCount,
				pool.AcquireCount,
			)
			addAppCounterDelta(
				accumulator,
				"acquire_seconds_delta",
				prior.AcquireSeconds,
				pool.AcquireSeconds,
			)
			addAppCounterDelta(
				accumulator,
				"usage_count_delta",
				prior.UsageCount,
				pool.UsageCount,
			)
			addAppCounterDelta(
				accumulator,
				"usage_seconds_delta",
				prior.UsageSeconds,
				pool.UsageSeconds,
			)
		}
	}
	threadGroup := app.Groups.Tomcat
	key := app.Application + "|tomcat"
	threadAccumulator := historyAccumulatorFor(
		accumulators,
		bucketStart,
		HistoryApplicationThread,
		key,
		map[string]string{
			"application": app.Application,
			"connector":   "tomcat",
			"status":      threadGroup.Status,
			"freshness":   threadGroup.Freshness,
		},
		sql.NullInt64{},
		sql.NullInt64{},
	)
	threadAccumulator.sampleCount++
	threadAccumulator.addQuality(appStatus, record.quality.Flags, nil)
	if threadGroup.Status != protocol.AppGroupAvailable {
		threadAccumulator.addFlag(
			"application_thread_" + threadGroup.Status,
		)
		if threadGroup.Status != protocol.AppGroupPartial {
			threadAccumulator.incomplete = true
		}
	} else {
		threadAccumulator.addMetric("available_samples", 1)
	}
	if threadGroup.Freshness != protocol.AppFreshnessCurrent {
		threadAccumulator.addFlag("application_" + threadGroup.Freshness)
		threadAccumulator.incomplete = true
	} else {
		threadAccumulator.addMetric("current_samples", 1)
	}
	if app.Tomcat != nil {
		if app.Tomcat.BusyThreads != nil {
			threadAccumulator.addGauge("busy_threads", *app.Tomcat.BusyThreads)
		}
		if app.Tomcat.MaxThreads != nil {
			threadAccumulator.addGauge("max_threads", *app.Tomcat.MaxThreads)
		}
	}
	if continuity.hasPrevious && !continuity.valid {
		threadAccumulator.addGapReasons(continuity.reasons)
	} else if continuity.valid {
		threadAccumulator.validDurationNS += continuity.durationNS
	}
}

func historyContinuityFor(
	previous *historyPrevious,
	record rawHistoryRecord,
	sampleMonotonicNS int64,
	maxGap time.Duration,
) historyContinuity {
	result := historyContinuity{}
	if previous == nil {
		return result
	}
	result.hasPrevious = true
	result.valid = true
	if previous.record.captureGeneration != record.captureGeneration {
		result.reasons = append(
			result.reasons,
			"capture_generation_changed",
		)
	} else if record.sequence != previous.record.sequence+1 {
		result.reasons = append(result.reasons, "sampling_gap")
	}
	if sampleMonotonicNS <= previous.sampleMonotonic {
		result.reasons = append(result.reasons, "monotonic_regression")
	} else {
		result.durationNS = sampleMonotonicNS - previous.sampleMonotonic
		if time.Duration(result.durationNS) > maxGap {
			result.reasons = append(result.reasons, "sampling_gap")
		}
	}
	previousGeneration := ""
	currentGeneration := ""
	if previous.record.observations != nil {
		previousGeneration = previous.record.observations.ServerGeneration
	}
	if record.observations != nil {
		currentGeneration = record.observations.ServerGeneration
	}
	if previousGeneration != "" &&
		currentGeneration != "" &&
		previousGeneration != currentGeneration {
		result.reasons = append(
			result.reasons,
			"server_generation_changed",
		)
	}
	for _, flag := range append(
		append([]string{}, previous.record.quality.Flags...),
		record.quality.Flags...,
	) {
		if historyBreakFlag(flag) {
			result.reasons = append(result.reasons, flag)
		}
	}
	result.reasons = uniqueSortedStrings(result.reasons)
	if len(result.reasons) > 0 {
		result.valid = false
	}
	return result
}

func mergeCPUContinuity(
	previous model.CPUSample,
	current model.CPUSample,
	continuity historyContinuity,
) historyContinuity {
	if !sameStringValue(previous.Host.BootID, current.Host.BootID) {
		continuity.reasons = append(
			continuity.reasons,
			model.FlagBootGenerationChanged,
		)
	}
	if previous.Target.PID != current.Target.PID ||
		!sameUint64Value(
			previous.Target.StartTimeTicks,
			current.Target.StartTimeTicks,
		) {
		continuity.reasons = append(
			continuity.reasons,
			model.FlagProcessRestarted,
		)
	}
	if previous.Target.CPUTicks != nil &&
		current.Target.CPUTicks != nil &&
		*current.Target.CPUTicks < *previous.Target.CPUTicks {
		continuity.reasons = append(
			continuity.reasons,
			model.FlagProcessCounterRegression,
		)
	}
	if previous.Host.BusyTicks != nil &&
		current.Host.BusyTicks != nil &&
		*current.Host.BusyTicks < *previous.Host.BusyTicks {
		continuity.reasons = append(
			continuity.reasons,
			model.FlagHostCounterRegression,
		)
	}
	continuity.reasons = uniqueSortedStrings(continuity.reasons)
	continuity.valid = len(continuity.reasons) == 0
	return continuity
}

func historyBreakFlag(flag string) bool {
	switch flag {
	case "sampling_gap",
		"monotonic_regression",
		"clock_uncertain",
		"collection_failed",
		"database_disconnected",
		"server_generation_changed",
		model.DigestFlagCounterRegression,
		model.DigestFlagIncompleteSnapshot,
		model.SourceFlagCoverageIncomplete,
		model.FlagBootGenerationChanged,
		model.FlagProcessRestarted,
		model.FlagProcessCounterRegression,
		model.FlagHostCounterRegression,
		model.FlagConnectionRefusalRegression,
		model.FlagInnodbIOCounterRegression,
		model.AttributionFlagThreadCounterRegression,
		"application_generation_changed",
		"application_counter_regression":
		return true
	default:
		return false
	}
}

func (a *historyAccumulator) addQuality(
	status string,
	flags []string,
	missing []string,
) {
	if a.quality == "" {
		a.quality = "ok"
	}
	if status != "" {
		if worseHistoryQuality(a.quality, status) == status &&
			status != a.quality {
			a.quality = status
		}
		if status != "ok" {
			a.incomplete = true
		}
	}
	for _, flag := range flags {
		a.addFlag(flag)
	}
	for _, value := range missing {
		a.addMissing(value)
	}
}

func (a *historyAccumulator) addGap(reason string) {
	if reason == "" {
		return
	}
	a.gapCount++
	a.incomplete = true
	a.addFlag(reason)
}

func (a *historyAccumulator) addGapReasons(reasons []string) {
	if len(reasons) == 0 {
		a.addGap("sampling_gap")
		return
	}
	a.gapCount++
	a.incomplete = true
	for _, reason := range reasons {
		a.addFlag(reason)
	}
}

func (a *historyAccumulator) addFlag(flag string) {
	if flag == "" {
		return
	}
	if a.flags == nil {
		a.flags = map[string]struct{}{}
	}
	a.flags[flag] = struct{}{}
}

func (a *historyAccumulator) addMissing(value string) {
	if value == "" {
		return
	}
	if a.missing == nil {
		a.missing = map[string]struct{}{}
	}
	a.missing[value] = struct{}{}
}

func (a *historyAccumulator) addGauge(name string, value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	if a.gauges == nil {
		a.gauges = map[string]*historyGauge{}
	}
	gauge := a.gauges[name]
	if gauge == nil {
		a.gauges[name] = &historyGauge{
			min:   value,
			max:   value,
			sum:   value,
			last:  value,
			count: 1,
		}
		return
	}
	if value < gauge.min {
		gauge.min = value
	}
	if value > gauge.max {
		gauge.max = value
	}
	gauge.sum += value
	gauge.last = value
	gauge.count++
}

func (a *historyAccumulator) addMetric(name string, value float64) {
	if name == "" || math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	if a.metrics == nil {
		a.metrics = map[string]float64{}
	}
	a.metrics[name] += value
}

func historyAccumulatorFor(
	accumulators map[string]*historyAccumulator,
	bucketStart time.Time,
	category HistoryCategory,
	objectKey string,
	dimensions map[string]string,
	templateID sql.NullInt64,
	sourceID sql.NullInt64,
) *historyAccumulator {
	key := string(category) + "\x00" + objectKey
	accumulator := accumulators[key]
	if accumulator == nil {
		accumulator = &historyAccumulator{
			bucketStart: bucketStart.UTC(),
			category:    category,
			objectKey:   objectKey,
			dimensions:  map[string]string{},
			flags:       map[string]struct{}{},
			missing:     map[string]struct{}{},
			gauges:      map[string]*historyGauge{},
			metrics:     map[string]float64{},
			quality:     "ok",
		}
		accumulators[key] = accumulator
	}
	for key, value := range dimensions {
		if value != "" {
			accumulator.dimensions[key] = value
		}
	}
	if templateID.Valid {
		accumulator.templateID = templateID
	}
	if sourceID.Valid {
		accumulator.sourceID = sourceID
	}
	return accumulator
}

func finalizeHistoryAccumulators(
	accumulators map[string]*historyAccumulator,
) []historyEntry {
	entries := make([]historyEntry, 0, len(accumulators))
	for _, accumulator := range accumulators {
		entries = append(entries, accumulator.entry())
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].category != entries[j].category {
			return entries[i].category < entries[j].category
		}
		return entries[i].objectKey < entries[j].objectKey
	})
	return entries
}

func (a *historyAccumulator) entry() historyEntry {
	flags := sortedStringSet(a.flags)
	missing := sortedStringSet(a.missing)
	metrics := map[string]float64{}
	for key, value := range a.metrics {
		metrics[key] = value
	}
	metrics["samples"] = float64(a.sampleCount)
	for name, gauge := range a.gauges {
		if gauge.count == 0 {
			continue
		}
		metrics[name+"_peak"] = gauge.max
		metrics[name+"_last"] = gauge.last
		metrics[name+"_average"] = gauge.sum / float64(gauge.count)
	}
	if count := metrics["completions_total"]; count > 0 {
		if timerWaitPS, exists := metrics["timer_wait_ps_total"]; exists {
			metrics["average_duration_ms"] =
				(timerWaitPS * 1e-9) / count
		}
	}
	quality := a.quality
	if quality == "" {
		quality = "ok"
	}
	if a.incomplete && quality == "ok" {
		quality = "partial"
	}
	return historyEntry{
		bucketStart:     a.bucketStart.UTC(),
		category:        a.category,
		objectKey:       a.objectKey,
		dimensions:      cloneStringValues(a.dimensions),
		templateID:      a.templateID,
		sourceID:        a.sourceID,
		sampleCount:     a.sampleCount,
		validDurationNS: a.validDurationNS,
		gapCount:        a.gapCount,
		incomplete:      a.incomplete,
		quality:         quality,
		flags:           flags,
		missing:         missing,
		metrics:         metrics,
	}
}

func upsertHistoryEntryTx(
	ctx context.Context,
	tx *sql.Tx,
	table string,
	instanceID string,
	bucketStart time.Time,
	entry historyEntry,
	now time.Time,
) error {
	dimensionsJSON, err := json.Marshal(entry.dimensions)
	if err != nil {
		return err
	}
	flagsJSON, err := json.Marshal(entry.flags)
	if err != nil {
		return err
	}
	missingJSON, err := json.Marshal(entry.missing)
	if err != nil {
		return err
	}
	metricsJSON, err := json.Marshal(entry.metrics)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO `+table+` (
			instance_id, bucket_start, category, object_key,
			dimensions_json, template_id, source_id,
			sample_count, valid_duration_ns, gap_count,
			incomplete, quality_status, flags_json, missing_json,
			metrics_json, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(instance_id, bucket_start, category, object_key)
		DO UPDATE SET
			dimensions_json = excluded.dimensions_json,
			template_id = excluded.template_id,
			source_id = excluded.source_id,
			sample_count = excluded.sample_count,
			valid_duration_ns = excluded.valid_duration_ns,
			gap_count = excluded.gap_count,
			incomplete = excluded.incomplete,
			quality_status = excluded.quality_status,
			flags_json = excluded.flags_json,
			missing_json = excluded.missing_json,
			metrics_json = excluded.metrics_json,
			updated_at = excluded.updated_at`,
		instanceID,
		bucketStart.UTC().UnixNano(),
		string(entry.category),
		entry.objectKey,
		string(dimensionsJSON),
		nullableID(entry.templateID),
		nullableID(entry.sourceID),
		entry.sampleCount,
		entry.validDurationNS,
		entry.gapCount,
		boolInt(entry.incomplete),
		entry.quality,
		string(flagsJSON),
		string(missingJSON),
		string(metricsJSON),
		now.UTC().UnixNano(),
	)
	if err != nil {
		return fmt.Errorf("upsert history row: %w", err)
	}
	return nil
}

func mergeHistoryEntriesTx(
	ctx context.Context,
	tx *sql.Tx,
	table string,
	instanceID string,
	bucketStart time.Time,
	entries []historyEntry,
	now time.Time,
) error {
	for _, entry := range entries {
		existing, exists, err := readHistoryEntryTx(
			ctx,
			tx,
			table,
			instanceID,
			bucketStart,
			entry.category,
			entry.objectKey,
		)
		if err != nil {
			return err
		}
		if exists {
			entry = mergeHistoryEntry(existing, entry)
		}
		if err := upsertHistoryEntryTx(
			ctx,
			tx,
			table,
			instanceID,
			bucketStart,
			entry,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func readHistoryEntryTx(
	ctx context.Context,
	tx *sql.Tx,
	table string,
	instanceID string,
	bucketStart time.Time,
	category HistoryCategory,
	objectKey string,
) (historyEntry, bool, error) {
	var entry historyEntry
	var dimensionsJSON, flagsJSON, missingJSON, metricsJSON string
	var templateID, sourceID sql.NullInt64
	var incomplete int
	err := tx.QueryRowContext(
		ctx,
		`SELECT dimensions_json, template_id, source_id,
		        sample_count, valid_duration_ns, gap_count,
		        incomplete, quality_status, flags_json,
		        missing_json, metrics_json
		 FROM `+table+`
		 WHERE instance_id = ? AND bucket_start = ?
		   AND category = ? AND object_key = ?`,
		instanceID,
		bucketStart.UTC().UnixNano(),
		string(category),
		objectKey,
	).Scan(
		&dimensionsJSON,
		&templateID,
		&sourceID,
		&entry.sampleCount,
		&entry.validDurationNS,
		&entry.gapCount,
		&incomplete,
		&entry.quality,
		&flagsJSON,
		&missingJSON,
		&metricsJSON,
	)
	if err == sql.ErrNoRows {
		return historyEntry{}, false, nil
	}
	if err != nil {
		return historyEntry{}, false, err
	}
	entry.bucketStart = bucketStart.UTC()
	entry.category = category
	entry.objectKey = objectKey
	entry.templateID = templateID
	entry.sourceID = sourceID
	entry.incomplete = incomplete != 0
	if err := json.Unmarshal([]byte(dimensionsJSON), &entry.dimensions); err != nil {
		return historyEntry{}, false, err
	}
	if err := json.Unmarshal([]byte(flagsJSON), &entry.flags); err != nil {
		return historyEntry{}, false, err
	}
	if err := json.Unmarshal([]byte(missingJSON), &entry.missing); err != nil {
		return historyEntry{}, false, err
	}
	if err := json.Unmarshal([]byte(metricsJSON), &entry.metrics); err != nil {
		return historyEntry{}, false, err
	}
	return entry, true, nil
}

func mergeHistoryEntry(existing historyEntry, update historyEntry) historyEntry {
	oldSamples := existing.sampleCount
	newSamples := update.sampleCount
	result := existing
	if result.dimensions == nil {
		result.dimensions = map[string]string{}
	}
	for key, value := range update.dimensions {
		if value != "" {
			result.dimensions[key] = value
		}
	}
	if !result.templateID.Valid {
		result.templateID = update.templateID
	}
	if !result.sourceID.Valid {
		result.sourceID = update.sourceID
	}
	result.sampleCount += update.sampleCount
	result.validDurationNS += update.validDurationNS
	result.gapCount += update.gapCount
	result.incomplete = result.incomplete || update.incomplete
	if worseHistoryQuality(result.quality, update.quality) == update.quality {
		result.quality = update.quality
	}
	result.flags = sortedUnion(result.flags, update.flags)
	result.missing = sortedUnion(result.missing, update.missing)
	result.metrics = map[string]float64{}
	for key, value := range existing.metrics {
		result.metrics[key] = value
	}
	for key, value := range update.metrics {
		if key == "samples" {
			continue
		}
		oldValue, exists := result.metrics[key]
		if !exists {
			result.metrics[key] = value
			continue
		}
		switch {
		case strings.HasSuffix(key, "_peak"):
			result.metrics[key] = math.Max(oldValue, value)
		case strings.HasSuffix(key, "_last"):
			result.metrics[key] = oldValue
		case strings.HasSuffix(key, "_average") &&
			oldSamples+newSamples > 0:
			result.metrics[key] = (oldValue*float64(oldSamples) +
				value*float64(newSamples)) /
				float64(oldSamples+newSamples)
		default:
			result.metrics[key] = oldValue + value
		}
	}
	result.metrics["samples"] = float64(result.sampleCount)
	return result
}

func (s *Store) garbageCollectDictionariesTx(
	ctx context.Context,
	tx *sql.Tx,
	limit int,
) (int64, int64, error) {
	if limit <= 0 {
		limit = DefaultMaintenanceBatchSize
	}
	templateResult, err := tx.ExecContext(
		ctx,
		`DELETE FROM templates
		 WHERE id IN (
		   SELECT candidate.id
		   FROM templates candidate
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
		   ORDER BY candidate.id
		   LIMIT ?
		 )`,
		limit,
	)
	if err != nil {
		return 0, 0, err
	}
	templates, err := templateResult.RowsAffected()
	if err != nil {
		return 0, 0, err
	}
	sourceResult, err := tx.ExecContext(
		ctx,
		`DELETE FROM sources
		 WHERE id IN (
		   SELECT candidate.id
		   FROM sources candidate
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
		   ORDER BY candidate.id
		   LIMIT ?
		 )`,
		limit,
	)
	if err != nil {
		return 0, 0, err
	}
	sources, err := sourceResult.RowsAffected()
	if err != nil {
		return 0, 0, err
	}
	return templates, sources, nil
}

func ensureTemplateDictionaryTx(
	ctx context.Context,
	tx *sql.Tx,
	now time.Time,
	collectedAt time.Time,
	scope string,
	databaseName string,
	digest string,
	template string,
) (sql.NullInt64, error) {
	if collectedAt.UTC().Before(now.UTC().Add(-EventRetention)) {
		return sql.NullInt64{}, nil
	}
	hash := sha256.Sum256([]byte(scope + "\x00" + databaseName + "\x00" +
		digest + "\x00" + template))
	key := "tmpl:" + hex.EncodeToString(hash[:])
	collectedNS := collectedAt.UTC().UnixNano()
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO templates (
			template_key, scope, database_name, digest, template,
			first_collected_at, last_collected_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(template_key) DO UPDATE SET
			first_collected_at = MIN(first_collected_at, excluded.first_collected_at),
			last_collected_at = MAX(last_collected_at, excluded.last_collected_at)`,
		key,
		scope,
		databaseName,
		digest,
		template,
		collectedNS,
		collectedNS,
	)
	if err != nil {
		return sql.NullInt64{}, fmt.Errorf("upsert template dictionary: %w", err)
	}
	var id int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT id FROM templates WHERE template_key = ?`,
		key,
	).Scan(&id); err != nil {
		return sql.NullInt64{}, err
	}
	return sql.NullInt64{Int64: id, Valid: true}, nil
}

func ensureSourceDictionaryTx(
	ctx context.Context,
	tx *sql.Tx,
	now time.Time,
	collectedAt time.Time,
	identity model.SourceIdentity,
) (string, map[string]string, sql.NullInt64, error) {
	app := optionalString(identity.App)
	method := optionalString(identity.Method)
	route := optionalString(identity.Route)
	task := optionalString(identity.Task)
	reason := string(identity.Reason)
	key := strings.Join([]string{
		string(identity.Kind),
		app,
		method,
		route,
		task,
		reason,
	}, "|")
	dimensions := map[string]string{
		"kind":   string(identity.Kind),
		"app":    app,
		"method": method,
		"route":  route,
		"task":   task,
		"reason": reason,
	}
	if collectedAt.UTC().Before(now.UTC().Add(-EventRetention)) {
		return key, dimensions, sql.NullInt64{}, nil
	}
	encoded, _ := json.Marshal([]string{
		string(identity.Kind),
		app,
		method,
		route,
		task,
		reason,
	})
	digest := sha256.Sum256(encoded)
	sourceKey := "src:" + hex.EncodeToString(digest[:])
	collectedNS := collectedAt.UTC().UnixNano()
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO sources (
			source_key, kind, app, method, route, task, reason,
			first_collected_at, last_collected_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(source_key) DO UPDATE SET
			first_collected_at = MIN(first_collected_at, excluded.first_collected_at),
			last_collected_at = MAX(last_collected_at, excluded.last_collected_at)`,
		sourceKey,
		string(identity.Kind),
		app,
		method,
		route,
		task,
		reason,
		collectedNS,
		collectedNS,
	)
	if err != nil {
		return "", nil, sql.NullInt64{}, fmt.Errorf("upsert source dictionary: %w", err)
	}
	var id int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT id FROM sources WHERE source_key = ?`,
		sourceKey,
	).Scan(&id); err != nil {
		return "", nil, sql.NullInt64{}, err
	}
	return key, dimensions, sql.NullInt64{Int64: id, Valid: true}, nil
}

func digestEntryKey(entry model.DigestEntry) (string, bool) {
	if entry.Digest == nil || *entry.Digest == "" {
		return "", false
	}
	return string(entry.Scope) + "|" + digestEntryDatabase(entry) + "|" + *entry.Digest, true
}

func digestEntryDatabase(entry model.DigestEntry) string {
	if entry.Database == nil {
		return ""
	}
	return *entry.Database
}

func digestCounterDelta(
	previous model.DigestCounters,
	current model.DigestCounters,
) (model.DigestCounters, bool) {
	if current.CountStar < previous.CountStar ||
		current.SumRowsExamined < previous.SumRowsExamined ||
		current.SumRowsSent < previous.SumRowsSent ||
		current.SumRowsAffected < previous.SumRowsAffected ||
		current.SumSortRows < previous.SumSortRows ||
		current.SumCreatedTmpDiskTables < previous.SumCreatedTmpDiskTables ||
		current.SumNoIndexUsed < previous.SumNoIndexUsed ||
		current.SumErrors < previous.SumErrors {
		return model.DigestCounters{}, true
	}
	var timer *uint64
	if previous.SumTimerWaitPS != nil && current.SumTimerWaitPS != nil {
		if *current.SumTimerWaitPS < *previous.SumTimerWaitPS {
			return model.DigestCounters{}, true
		}
		value := *current.SumTimerWaitPS - *previous.SumTimerWaitPS
		timer = &value
	}
	return model.DigestCounters{
		CountStar:               current.CountStar - previous.CountStar,
		SumTimerWaitPS:          timer,
		SumRowsExamined:         current.SumRowsExamined - previous.SumRowsExamined,
		SumRowsSent:             current.SumRowsSent - previous.SumRowsSent,
		SumRowsAffected:         current.SumRowsAffected - previous.SumRowsAffected,
		SumSortRows:             current.SumSortRows - previous.SumSortRows,
		SumCreatedTmpDiskTables: current.SumCreatedTmpDiskTables - previous.SumCreatedTmpDiskTables,
		SumNoIndexUsed:          current.SumNoIndexUsed - previous.SumNoIndexUsed,
		SumErrors:               current.SumErrors - previous.SumErrors,
	}, false
}

func addAppCounterDelta(
	accumulator *historyAccumulator,
	name string,
	previous *float64,
	current *float64,
) {
	if previous == nil || current == nil {
		return
	}
	if *current < *previous {
		accumulator.addGap("application_counter_regression")
		return
	}
	accumulator.addMetric(name, *current-*previous)
}

func applicationQualityStatus(status string) string {
	switch status {
	case protocol.AppStatusAvailable:
		return "ok"
	case protocol.AppStatusPartial, protocol.AppStatusHealthOnly:
		return "partial"
	case protocol.AppStatusDisabled:
		return "disabled"
	case protocol.AppStatusUnavailable, protocol.AppStatusTimeout,
		protocol.AppStatusPermissionDenied, protocol.AppStatusResponseTooLarge,
		protocol.AppStatusRedirectBlocked:
		return "unavailable"
	default:
		return "unknown"
	}
}

func historyBucketDuration(layer HistoryLayer) time.Duration {
	if layer == HistoryFiveMinute {
		return 5 * time.Minute
	}
	return time.Minute
}

func historyTable(layer HistoryLayer) string {
	if layer == HistoryFiveMinute {
		return "history_five_minute_trends"
	}
	return "history_minute_summaries"
}

func worseHistoryQuality(left string, right string) string {
	rank := func(value string) int {
		switch value {
		case "", "ok":
			return 0
		case "partial":
			return 1
		case "degraded", "disabled":
			return 2
		case "unknown", "unavailable":
			return 3
		case "invalid":
			return 4
		default:
			return 2
		}
	}
	if rank(right) >= rank(left) {
		return right
	}
	return left
}

func sortedStringSet(values map[string]struct{}) []string {
	result := make([]string, 0, len(values))
	for value := range values {
		if value != "" {
			result = append(result, value)
		}
	}
	sort.Strings(result)
	return result
}

func sortedUnion(left []string, right []string) []string {
	set := map[string]struct{}{}
	for _, value := range left {
		if value != "" {
			set[value] = struct{}{}
		}
	}
	for _, value := range right {
		if value != "" {
			set[value] = struct{}{}
		}
	}
	return sortedStringSet(set)
}

func uniqueSortedStrings(values []string) []string {
	set := map[string]struct{}{}
	for _, value := range values {
		if value != "" {
			set[value] = struct{}{}
		}
	}
	return sortedStringSet(set)
}

func cloneStringValues(values map[string]string) map[string]string {
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func nullableID(value sql.NullInt64) any {
	if !value.Valid {
		return nil
	}
	return value.Int64
}

func sameStringValue(left *string, right *string) bool {
	if left == nil || right == nil {
		return true
	}
	return *left == *right
}

func sameUint64Value(left *uint64, right *uint64) bool {
	if left == nil || right == nil {
		return true
	}
	return *left == *right
}

func valueOrZero(value *uint64) uint64 {
	if value == nil {
		return 0
	}
	return *value
}

func optionalString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func parseHistoryBucket(value string) (time.Time, error) {
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, parsed).UTC(), nil
}
