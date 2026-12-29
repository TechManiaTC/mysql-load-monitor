package mysqlro

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

func SnapshotSignal(
	ctx context.Context,
	db *sql.DB,
) (model.SignalObservation, error) {
	observation := model.SignalObservation{
		Sources: model.SignalSources{
			GlobalStatus:  model.SignalSourceUnavailable,
			InnodbIO:      model.SignalSourceUnavailable,
			Transactions:  model.SignalSourceUnavailable,
			LockWaits:     model.SignalSourceUnavailable,
			Processlist:   model.SignalSourceUnavailable,
			MetadataLocks: model.SignalSourceUnavailable,
		},
		Global:        model.SignalGlobalSnapshot{},
		Transactions:  []model.SignalTransaction{},
		RowLockWaits:  []model.SignalLockWait{},
		MetadataLocks: []model.SignalMetadataObject{},
		Missing:       []string{},
	}

	serverUUID, unixTime, performanceSchemaEnabled, maxConnections, err := readSignalMetadata(
		ctx,
		db,
	)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.Global.MaxConnections = maxConnections

	globalMissing, globalState, err := readSignalGlobalStatus(ctx, db, &observation)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.Sources.GlobalStatus = globalState
	observation.Missing = append(observation.Missing, globalMissing...)
	if maxConnections == nil {
		observation.Missing = append(observation.Missing, model.ReasonMaxConnectionsUnavailable)
		observation.Sources.GlobalStatus = weakerSignalSource(
			observation.Sources.GlobalStatus,
			model.SignalSourcePartial,
		)
	}
	observation.ServerGeneration = signalServerGeneration(
		serverUUID,
		unixTime,
		observation.Global.UptimeSeconds,
	)
	if observation.ServerGeneration == "" {
		observation.Missing = append(
			observation.Missing,
			model.ReasonServerGenerationUnavailable,
		)
	}

	processStates, processState, err := readSignalProcesslist(ctx, db)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.Sources.Processlist = processState
	appendSignalSourceMissing(
		&observation.Missing,
		processState,
		signalSourceProcesslist,
	)

	rawTransactions, transactionState, err := readSignalTransactions(ctx, db)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.Sources.Transactions = transactionState
	appendSignalSourceMissing(
		&observation.Missing,
		transactionState,
		signalSourceTransactions,
	)

	rawEdges, lockWaitState, err := readSignalLockWaits(ctx, db)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.Sources.LockWaits = lockWaitState
	appendSignalSourceMissing(
		&observation.Missing,
		lockWaitState,
		signalSourceLockWaits,
	)

	transactionIDs := buildSafeTransactionIDs(rawTransactions, rawEdges)
	observation.Transactions = buildSignalTransactions(
		rawTransactions,
		processStates,
		processState,
		transactionIDs,
		&observation.Missing,
	)
	observation.RowLockWaits = buildSignalLockWaits(rawEdges, transactionIDs)

	metadataObjects, metadataState, metadataMissing, err := readSignalMetadataLocks(
		ctx,
		db,
		performanceSchemaEnabled,
	)
	if err != nil {
		return model.SignalObservation{}, err
	}
	observation.MetadataLocks = metadataObjects
	observation.Sources.MetadataLocks = metadataState
	observation.Missing = append(observation.Missing, metadataMissing...)
	observation.Missing = normalizeSignalStrings(observation.Missing)
	return observation, nil
}

func readSignalMetadata(
	ctx context.Context,
	db *sql.DB,
) (
	string,
	int64,
	*bool,
	*uint64,
	error,
) {
	var serverUUID sql.NullString
	var maxConnections sql.NullInt64
	var performanceSchema sql.NullInt64
	var unixTime sql.NullInt64
	err := db.QueryRowContext(ctx, signalMetadataQuery).Scan(
		&serverUUID,
		&maxConnections,
		&performanceSchema,
		&unixTime,
	)
	if err != nil {
		_, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return "", 0, nil, nil, fatal
		}
		return "", 0, nil, nil, nil
	}
	var maxValue *uint64
	if maxConnections.Valid && maxConnections.Int64 > 0 {
		value := uint64(maxConnections.Int64)
		maxValue = &value
	}
	var performanceSchemaValue *bool
	if performanceSchema.Valid {
		value := performanceSchema.Int64 != 0
		performanceSchemaValue = &value
	}
	var unixValue int64
	if unixTime.Valid {
		unixValue = unixTime.Int64
	}
	return serverUUID.String, unixValue, performanceSchemaValue, maxValue, nil
}

func readSignalGlobalStatus(
	ctx context.Context,
	db *sql.DB,
	observation *model.SignalObservation,
) ([]string, model.SignalSourceState, error) {
	rows, err := db.QueryContext(ctx, signalGlobalStatusQuery)
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []string{}, "", fatal
		}
		observation.Sources.InnodbIO = state
		return append(
				signalSourceMissing(state, signalSourceGlobalStatus),
				signalSourceMissing(state, signalSourceInnodbIO)...,
			),
			state,
			nil
	}
	defer rows.Close()

	values := make(map[string]string)
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			state, fatal := classifySignalSourceError(ctx, err)
			if fatal != nil {
				return []string{}, "", fatal
			}
			observation.Sources.InnodbIO = state
			return append(
					signalSourceMissing(state, signalSourceGlobalStatus),
					signalSourceMissing(state, signalSourceInnodbIO)...,
				),
				state,
				nil
		}
		values[strings.ToLower(name)] = value
	}
	if err := rows.Err(); err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []string{}, "", fatal
		}
		observation.Sources.InnodbIO = state
		return append(
				signalSourceMissing(state, signalSourceGlobalStatus),
				signalSourceMissing(state, signalSourceInnodbIO)...,
			),
			state,
			nil
	}

	state := model.SignalSourceAvailable
	missing := []string{}
	parse := func(name, reason string) *uint64 {
		raw, ok := values[strings.ToLower(name)]
		if !ok {
			state = weakerSignalSource(state, model.SignalSourcePartial)
			missing = append(missing, reason)
			return nil
		}
		value, err := parseSignalCounter(raw)
		if err != nil {
			state = weakerSignalSource(state, model.SignalSourcePartial)
			missing = append(missing, reason)
			return nil
		}
		return &value
	}
	observation.Global.UptimeSeconds = parse("Uptime", model.ReasonUptimeUnavailable)
	observation.Global.ThreadsConnected = parse(
		"Threads_connected",
		model.ReasonThreadsConnectedUnavailable,
	)
	observation.Global.ThreadsRunning = parse(
		"Threads_running",
		model.ReasonThreadsRunningUnavailable,
	)
	observation.Global.RowLockCurrentWaits = parse(
		"Innodb_row_lock_current_waits",
		model.ReasonRowLockCurrentWaitsUnavailable,
	)
	observation.Global.ConnectionRefusalTotal = parse(
		"Connection_errors_max_connections",
		model.ReasonConnectionRefusalCounterUnavailable,
	)
	ioFields := []struct {
		name   string
		reason string
		target **uint64
	}{
		{"Innodb_data_read", model.ReasonInnodbDataReadUnavailable, &observation.Global.InnodbDataRead},
		{"Innodb_data_reads", model.ReasonInnodbDataReadsUnavailable, &observation.Global.InnodbDataReads},
		{"Innodb_data_written", model.ReasonInnodbDataWrittenUnavailable, &observation.Global.InnodbDataWritten},
		{"Innodb_data_writes", model.ReasonInnodbDataWritesUnavailable, &observation.Global.InnodbDataWrites},
		{"Innodb_log_waits", model.ReasonInnodbLogWaitsUnavailable, &observation.Global.InnodbLogWaits},
		{"Innodb_log_write_requests", model.ReasonInnodbLogWriteRequestsUnavailable, &observation.Global.InnodbLogWriteRequests},
		{"Innodb_log_writes", model.ReasonInnodbLogWritesUnavailable, &observation.Global.InnodbLogWrites},
		{"Innodb_buffer_pool_wait_free", model.ReasonInnodbBufferPoolWaitFreeUnavailable, &observation.Global.InnodbBufferPoolWaitFree},
		{"Innodb_buffer_pool_read_requests", model.ReasonInnodbBufferPoolReadRequestsUnavailable, &observation.Global.InnodbBufferPoolReadRequests},
		{"Innodb_buffer_pool_reads", model.ReasonInnodbBufferPoolReadsUnavailable, &observation.Global.InnodbBufferPoolReads},
		{"Innodb_data_pending_reads", model.ReasonInnodbDataPendingReadsUnavailable, &observation.Global.InnodbDataPendingReads},
		{"Innodb_data_pending_writes", model.ReasonInnodbDataPendingWritesUnavailable, &observation.Global.InnodbDataPendingWrites},
		{"Innodb_os_log_pending_fsyncs", model.ReasonInnodbOSLogPendingFsyncsUnavailable, &observation.Global.InnodbOSLogPendingFsyncs},
		{"Innodb_os_log_pending_writes", model.ReasonInnodbOSLogPendingWritesUnavailable, &observation.Global.InnodbOSLogPendingWrites},
	}
	ioObserved := 0
	for _, field := range ioFields {
		*field.target = parse(field.name, field.reason)
		if *field.target != nil {
			ioObserved++
		}
	}
	switch {
	case ioObserved == 0:
		observation.Sources.InnodbIO = model.SignalSourceUnavailable
		missing = append(missing, model.ReasonInnodbIOUnavailable)
	case ioObserved < len(ioFields):
		observation.Sources.InnodbIO = model.SignalSourcePartial
	default:
		observation.Sources.InnodbIO = model.SignalSourceAvailable
	}
	return missing, state, nil
}

func readSignalProcesslist(
	ctx context.Context,
	db *sql.DB,
) (map[int64]model.TransactionConnectionState, model.SignalSourceState, error) {
	rows, err := db.QueryContext(ctx, signalProcesslistQuery)
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return map[int64]model.TransactionConnectionState{}, "", fatal
		}
		return map[int64]model.TransactionConnectionState{}, state, nil
	}
	defer rows.Close()

	states := make(map[int64]model.TransactionConnectionState)
	for rows.Next() {
		var id sql.NullInt64
		var command sql.NullString
		if err := rows.Scan(&id, &command); err != nil {
			state, fatal := classifySignalSourceError(ctx, err)
			if fatal != nil {
				return map[int64]model.TransactionConnectionState{}, "", fatal
			}
			return map[int64]model.TransactionConnectionState{}, state, nil
		}
		if !id.Valid || id.Int64 <= 0 {
			continue
		}
		commandValue := strings.TrimSpace(command.String)
		switch {
		case strings.EqualFold(commandValue, "Sleep"):
			states[id.Int64] = model.ConnectionIdle
		case command.Valid && commandValue != "":
			states[id.Int64] = model.ConnectionActive
		default:
			states[id.Int64] = model.ConnectionUnknown
		}
	}
	if err := rows.Err(); err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return map[int64]model.TransactionConnectionState{}, "", fatal
		}
		return map[int64]model.TransactionConnectionState{}, state, nil
	}
	return states, model.SignalSourceAvailable, nil
}

type rawSignalTransaction struct {
	id       string
	state    string
	threadID sql.NullInt64
	waitUS   sql.NullInt64
}

func readSignalTransactions(
	ctx context.Context,
	db *sql.DB,
) ([]rawSignalTransaction, model.SignalSourceState, error) {
	rows, err := db.QueryContext(ctx, signalTransactionsQuery)
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []rawSignalTransaction{}, "", fatal
		}
		return []rawSignalTransaction{}, state, nil
	}
	defer rows.Close()

	transactions := make([]rawSignalTransaction, 0)
	for rows.Next() {
		var value rawSignalTransaction
		var trxID, trxState sql.NullString
		if err := rows.Scan(&trxID, &trxState, &value.threadID, &value.waitUS); err != nil {
			state, fatal := classifySignalSourceError(ctx, err)
			if fatal != nil {
				return []rawSignalTransaction{}, "", fatal
			}
			return []rawSignalTransaction{}, state, nil
		}
		value.id = trxID.String
		value.state = trxState.String
		transactions = append(transactions, value)
	}
	if err := rows.Err(); err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []rawSignalTransaction{}, "", fatal
		}
		return []rawSignalTransaction{}, state, nil
	}
	return transactions, model.SignalSourceAvailable, nil
}

type rawSignalLockWait struct {
	waiting  string
	blocking string
}

func readSignalLockWaits(
	ctx context.Context,
	db *sql.DB,
) ([]rawSignalLockWait, model.SignalSourceState, error) {
	rows, err := db.QueryContext(ctx, signalLockWaitsQuery)
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []rawSignalLockWait{}, "", fatal
		}
		return []rawSignalLockWait{}, state, nil
	}
	defer rows.Close()

	edges := make([]rawSignalLockWait, 0)
	for rows.Next() {
		var waiting, blocking sql.NullString
		if err := rows.Scan(&waiting, &blocking); err != nil {
			state, fatal := classifySignalSourceError(ctx, err)
			if fatal != nil {
				return []rawSignalLockWait{}, "", fatal
			}
			return []rawSignalLockWait{}, state, nil
		}
		if waiting.String == "" || blocking.String == "" {
			continue
		}
		edges = append(edges, rawSignalLockWait{
			waiting:  waiting.String,
			blocking: blocking.String,
		})
	}
	if err := rows.Err(); err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []rawSignalLockWait{}, "", fatal
		}
		return []rawSignalLockWait{}, state, nil
	}
	return edges, model.SignalSourceAvailable, nil
}

func buildSafeTransactionIDs(
	transactions []rawSignalTransaction,
	edges []rawSignalLockWait,
) map[string]string {
	rawIDs := make(map[string]struct{}, len(transactions)+2*len(edges))
	for _, transaction := range transactions {
		rawIDs[transaction.id] = struct{}{}
	}
	for _, edge := range edges {
		rawIDs[edge.waiting] = struct{}{}
		rawIDs[edge.blocking] = struct{}{}
	}
	output := make(map[string]string, len(rawIDs))
	used := make(map[string]struct{}, len(rawIDs))
	for rawID := range rawIDs {
		if safeSignalIdentifier(rawID) {
			output[rawID] = rawID
			used[rawID] = struct{}{}
		}
	}
	rawList := make([]string, 0, len(rawIDs))
	for rawID := range rawIDs {
		rawList = append(rawList, rawID)
	}
	sort.Strings(rawList)
	next := 1
	for _, rawID := range rawList {
		if _, ok := output[rawID]; ok {
			continue
		}
		for {
			candidate := "opaque-trx-" + strconv.Itoa(next)
			next++
			if _, exists := used[candidate]; exists {
				continue
			}
			output[rawID] = candidate
			used[candidate] = struct{}{}
			break
		}
	}
	return output
}

func buildSignalTransactions(
	rawTransactions []rawSignalTransaction,
	processStates map[int64]model.TransactionConnectionState,
	processState model.SignalSourceState,
	idMap map[string]string,
	missing *[]string,
) []model.SignalTransaction {
	output := make([]model.SignalTransaction, 0, len(rawTransactions))
	for _, raw := range rawTransactions {
		connectionState := model.ConnectionUnknown
		if raw.threadID.Valid && raw.threadID.Int64 > 0 {
			if mapped, ok := processStates[raw.threadID.Int64]; ok {
				connectionState = mapped
			} else if processState == model.SignalSourceAvailable {
				*missing = append(*missing, model.ReasonConnectionMappingIncomplete)
			}
		}
		var waitNS *int64
		if raw.waitUS.Valid {
			value := raw.waitUS.Int64
			if value < 0 {
				value = 0
			}
			if value > (int64(^uint64(0)>>1))/1000 {
				value = (int64(^uint64(0) >> 1)) / 1000
			}
			nanoseconds := value * 1000
			waitNS = &nanoseconds
		}
		output = append(output, model.SignalTransaction{
			ID:              idMap[raw.id],
			State:           normalizeTransactionState(raw.state),
			ConnectionState: connectionState,
			WaitDurationNS:  waitNS,
		})
	}
	sort.Slice(output, func(i, j int) bool {
		return output[i].ID < output[j].ID
	})
	return output
}

func buildSignalLockWaits(
	rawEdges []rawSignalLockWait,
	idMap map[string]string,
) []model.SignalLockWait {
	output := make([]model.SignalLockWait, 0, len(rawEdges))
	for _, edge := range rawEdges {
		output = append(output, model.SignalLockWait{
			WaitingTransactionID:  idMap[edge.waiting],
			BlockingTransactionID: idMap[edge.blocking],
		})
	}
	sort.Slice(output, func(i, j int) bool {
		if output[i].WaitingTransactionID != output[j].WaitingTransactionID {
			return output[i].WaitingTransactionID < output[j].WaitingTransactionID
		}
		return output[i].BlockingTransactionID < output[j].BlockingTransactionID
	})
	unique := make([]model.SignalLockWait, 0, len(output))
	for _, value := range output {
		if len(unique) > 0 &&
			unique[len(unique)-1].WaitingTransactionID == value.WaitingTransactionID &&
			unique[len(unique)-1].BlockingTransactionID == value.BlockingTransactionID {
			continue
		}
		unique = append(unique, value)
	}
	return unique
}

type rawMetadataKey struct {
	objectType string
	schema     string
	name       string
}

type rawMetadataAggregate struct {
	pending map[metadataCountKey]uint64
	granted map[metadataCountKey]uint64
}

type metadataCountKey struct {
	lockType     string
	lockDuration string
}

func readSignalMetadataLocks(
	ctx context.Context,
	db *sql.DB,
	performanceSchemaEnabled *bool,
) ([]model.SignalMetadataObject, model.SignalSourceState, []string, error) {
	state := model.SignalSourceAvailable
	missing := make([]string, 0)
	if performanceSchemaEnabled != nil && !*performanceSchemaEnabled {
		state = model.SignalSourceDisabled
		missing = append(missing, model.ReasonMetadataLocksDisabled)
	}

	consumerState, consumerMissing, err := readSignalMetadataConsumer(ctx, db)
	if err != nil {
		return []model.SignalMetadataObject{}, "", nil, err
	}
	state = weakerSignalSource(state, consumerState)
	missing = append(missing, consumerMissing...)

	instrumentState, instrumentMissing, err := readSignalMetadataInstrument(ctx, db)
	if err != nil {
		return []model.SignalMetadataObject{}, "", nil, err
	}
	state = weakerSignalSource(state, instrumentState)
	missing = append(missing, instrumentMissing...)

	objects, tableState, tableMissing, err := readSignalMetadataLockRows(ctx, db)
	if err != nil {
		return []model.SignalMetadataObject{}, "", nil, err
	}
	state = weakerSignalSource(state, tableState)
	missing = append(missing, tableMissing...)
	if state == model.SignalSourceDisabled || state == model.SignalSourceUnavailable ||
		state == model.SignalSourcePermissionDenied || state == model.SignalSourceTimeout {
		return []model.SignalMetadataObject{}, state, normalizeSignalStrings(missing), nil
	}
	return objects, state, normalizeSignalStrings(missing), nil
}

func readSignalMetadataConsumer(
	ctx context.Context,
	db *sql.DB,
) (model.SignalSourceState, []string, error) {
	var name, enabled sql.NullString
	err := db.QueryRowContext(ctx, signalMetadataConsumerQuery).Scan(&name, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SignalSourceUnavailable,
			[]string{model.ReasonMetadataLocksUnavailable},
			nil
	}
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return "", nil, fatal
		}
		return state, signalSourceMissing(state, signalSourceMetadata), nil
	}
	if !strings.EqualFold(strings.TrimSpace(enabled.String), "YES") {
		return model.SignalSourceDisabled,
			[]string{model.ReasonMetadataLocksDisabled},
			nil
	}
	return model.SignalSourceAvailable, []string{}, nil
}

func readSignalMetadataInstrument(
	ctx context.Context,
	db *sql.DB,
) (model.SignalSourceState, []string, error) {
	var enabled sql.NullString
	err := db.QueryRowContext(ctx, signalMetadataInstrumentQuery).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return model.SignalSourceUnavailable,
			[]string{model.ReasonMetadataLocksUnavailable},
			nil
	}
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return "", nil, fatal
		}
		return state, signalSourceMissing(state, signalSourceMetadata), nil
	}
	if !strings.EqualFold(strings.TrimSpace(enabled.String), "YES") {
		return model.SignalSourceDisabled,
			[]string{model.ReasonMetadataLocksDisabled},
			nil
	}
	return model.SignalSourceAvailable, []string{}, nil
}

func readSignalMetadataLockRows(
	ctx context.Context,
	db *sql.DB,
) ([]model.SignalMetadataObject, model.SignalSourceState, []string, error) {
	rows, err := db.QueryContext(ctx, signalMetadataLocksQuery)
	if err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []model.SignalMetadataObject{}, "", nil, fatal
		}
		return []model.SignalMetadataObject{},
			state,
			signalSourceMissing(state, signalSourceMetadata),
			nil
	}
	defer rows.Close()

	aggregates := make(map[rawMetadataKey]*rawMetadataAggregate)
	for rows.Next() {
		var objectType, schema, name, lockType, duration, status sql.NullString
		var count int64
		if err := rows.Scan(
			&objectType,
			&schema,
			&name,
			&lockType,
			&duration,
			&status,
			&count,
		); err != nil {
			state, fatal := classifySignalSourceError(ctx, err)
			if fatal != nil {
				return []model.SignalMetadataObject{}, "", nil, fatal
			}
			return []model.SignalMetadataObject{},
				state,
				signalSourceMissing(state, signalSourceMetadata),
				nil
		}
		if count <= 0 {
			continue
		}
		key := rawMetadataKey{
			objectType: objectType.String,
			schema:     schema.String,
			name:       name.String,
		}
		aggregate := aggregates[key]
		if aggregate == nil {
			aggregate = &rawMetadataAggregate{
				pending: make(map[metadataCountKey]uint64),
				granted: make(map[metadataCountKey]uint64),
			}
			aggregates[key] = aggregate
		}
		countValue := uint64(count)
		countKey := metadataCountKey{
			lockType:     normalizeMetadataLockValue(lockType.String, allowedMetadataLockTypes),
			lockDuration: normalizeMetadataLockValue(duration.String, allowedMetadataLockDurations),
		}
		switch strings.ToUpper(strings.TrimSpace(status.String)) {
		case "PENDING":
			aggregate.pending[countKey] += countValue
		case "GRANTED":
			aggregate.granted[countKey] += countValue
		}
	}
	if err := rows.Err(); err != nil {
		state, fatal := classifySignalSourceError(ctx, err)
		if fatal != nil {
			return []model.SignalMetadataObject{}, "", nil, fatal
		}
		return []model.SignalMetadataObject{},
			state,
			signalSourceMissing(state, signalSourceMetadata),
			nil
	}

	keys := make([]rawMetadataKey, 0, len(aggregates))
	for key, aggregate := range aggregates {
		if len(aggregate.pending) == 0 {
			continue
		}
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].objectType != keys[j].objectType {
			return keys[i].objectType < keys[j].objectType
		}
		if keys[i].schema != keys[j].schema {
			return keys[i].schema < keys[j].schema
		}
		return keys[i].name < keys[j].name
	})

	output := make([]model.SignalMetadataObject, 0, len(keys))
	nextOpaque := 1
	for _, key := range keys {
		aggregate := aggregates[key]
		object := model.SignalMetadataObject{
			ObjectType: normalizeMetadataLockValue(
				key.objectType,
				allowedMetadataObjectTypes,
			),
			Schema:  key.schema,
			Name:    key.name,
			Pending: metadataCountsFromMap(aggregate.pending),
			Granted: metadataCountsFromMap(aggregate.granted),
		}
		if (object.Schema != "" && !safeSignalIdentifier(object.Schema)) ||
			(object.Name != "" && !safeSignalIdentifier(object.Name)) {
			object.Schema = ""
			object.Name = ""
			object.OpaqueID = "opaque-object-" + strconv.Itoa(nextOpaque)
			nextOpaque++
		}
		output = append(output, object)
	}
	sort.Slice(output, func(i, j int) bool {
		if output[i].ObjectType != output[j].ObjectType {
			return output[i].ObjectType < output[j].ObjectType
		}
		if output[i].Schema != output[j].Schema {
			return output[i].Schema < output[j].Schema
		}
		if output[i].Name != output[j].Name {
			return output[i].Name < output[j].Name
		}
		return output[i].OpaqueID < output[j].OpaqueID
	})
	return output, model.SignalSourceAvailable, []string{}, nil
}

func metadataCountsFromMap(
	values map[metadataCountKey]uint64,
) []model.SignalMetadataLockCount {
	output := make([]model.SignalMetadataLockCount, 0, len(values))
	for key, count := range values {
		output = append(output, model.SignalMetadataLockCount{
			LockType:     key.lockType,
			LockDuration: key.lockDuration,
			Count:        count,
		})
	}
	sort.Slice(output, func(i, j int) bool {
		if output[i].LockType != output[j].LockType {
			return output[i].LockType < output[j].LockType
		}
		return output[i].LockDuration < output[j].LockDuration
	})
	return output
}

const (
	signalSourceGlobalStatus = "global_status"
	signalSourceInnodbIO     = "innodb_io"
	signalSourceTransactions = "transactions"
	signalSourceLockWaits    = "lock_waits"
	signalSourceProcesslist  = "processlist"
	signalSourceMetadata     = "metadata_locks"
)

func classifySignalSourceError(
	ctx context.Context,
	err error,
) (model.SignalSourceState, error) {
	if err == nil {
		return model.SignalSourceAvailable, nil
	}
	access, fatal := classifyOptionalError(err)
	if fatal != nil {
		var toolErr *Error
		if errors.As(fatal, &toolErr) &&
			toolErr.Code == ErrorTimeout &&
			ctx.Err() == nil {
			return model.SignalSourceTimeout, nil
		}
		return "", fatal
	}
	switch access {
	case model.AccessPermissionDenied:
		return model.SignalSourcePermissionDenied, nil
	case model.AccessUnavailable:
		return model.SignalSourceUnavailable, nil
	case model.AccessTimeout:
		return model.SignalSourceTimeout, nil
	default:
		return model.SignalSourceAvailable, nil
	}
}

func signalSourceMissing(
	state model.SignalSourceState,
	source string,
) []string {
	if state == model.SignalSourceAvailable || state == model.SignalSourcePartial {
		return []string{}
	}
	var reason string
	switch source {
	case signalSourceGlobalStatus:
		reason = sourceReason(
			state,
			model.ReasonGlobalStatusUnavailable,
			model.ReasonGlobalStatusPermissionDenied,
			model.ReasonGlobalStatusTimeout,
		)
	case signalSourceInnodbIO:
		reason = sourceReason(
			state,
			model.ReasonInnodbIOUnavailable,
			model.ReasonInnodbIOPermissionDenied,
			model.ReasonInnodbIOTimeout,
		)
	case signalSourceTransactions:
		reason = sourceReason(
			state,
			model.ReasonTransactionsUnavailable,
			model.ReasonTransactionsPermissionDenied,
			model.ReasonTransactionsTimeout,
		)
	case signalSourceLockWaits:
		reason = sourceReason(
			state,
			model.ReasonLockWaitsUnavailable,
			model.ReasonLockWaitsPermissionDenied,
			model.ReasonLockWaitsTimeout,
		)
	case signalSourceProcesslist:
		reason = sourceReason(
			state,
			model.ReasonProcesslistUnavailable,
			model.ReasonProcesslistPermissionDenied,
			model.ReasonProcesslistTimeout,
		)
	case signalSourceMetadata:
		reason = sourceReason(
			state,
			model.ReasonMetadataLocksUnavailable,
			model.ReasonMetadataLocksPermissionDenied,
			model.ReasonMetadataLocksTimeout,
		)
		if state == model.SignalSourceDisabled {
			reason = model.ReasonMetadataLocksDisabled
		}
	}
	if reason == "" {
		return []string{}
	}
	return []string{reason}
}

func sourceReason(
	state model.SignalSourceState,
	unavailable string,
	permissionDenied string,
	timeout string,
) string {
	switch state {
	case model.SignalSourcePermissionDenied:
		return permissionDenied
	case model.SignalSourceTimeout:
		return timeout
	case model.SignalSourceDisabled:
		return unavailable
	case model.SignalSourceUnavailable:
		return unavailable
	default:
		return ""
	}
}

func appendSignalSourceMissing(
	missing *[]string,
	state model.SignalSourceState,
	source string,
) {
	*missing = append(*missing, signalSourceMissing(state, source)...)
}

func weakerSignalSource(
	current model.SignalSourceState,
	next model.SignalSourceState,
) model.SignalSourceState {
	severity := func(state model.SignalSourceState) int {
		switch state {
		case model.SignalSourceAvailable:
			return 0
		case model.SignalSourcePartial:
			return 1
		case model.SignalSourceDisabled:
			return 2
		case model.SignalSourceUnavailable:
			return 3
		case model.SignalSourceTimeout:
			return 4
		case model.SignalSourcePermissionDenied:
			return 5
		default:
			return 6
		}
	}
	if severity(next) > severity(current) {
		return next
	}
	return current
}

func signalServerGeneration(
	serverUUID string,
	unixTime int64,
	uptime *uint64,
) string {
	if !safeSignalIdentifier(serverUUID) || unixTime <= 0 || uptime == nil ||
		*uptime > uint64(unixTime) {
		return ""
	}
	startedAt := unixTime - int64(*uptime)
	value := serverUUID + ":" + strconv.FormatInt(startedAt, 10)
	if !safeSignalIdentifier(value) {
		return ""
	}
	return value
}

func parseSignalCounter(raw string) (uint64, error) {
	value := strings.TrimSpace(raw)
	return strconv.ParseUint(value, 10, 64)
}

func normalizeTransactionState(raw string) model.TransactionLockState {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "RUNNING":
		return model.TransactionRunning
	case "LOCK WAIT":
		return model.TransactionLockWait
	case "ROLLING BACK":
		return model.TransactionRollingBack
	case "COMMITTING":
		return model.TransactionCommitting
	default:
		return model.TransactionOther
	}
}

func safeSignalIdentifier(value string) bool {
	if value == "" || len(value) > 128 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func normalizeMetadataLockValue(value string, allowed map[string]struct{}) string {
	normalized := strings.ToUpper(strings.TrimSpace(value))
	if _, ok := allowed[normalized]; ok {
		return normalized
	}
	return "OTHER"
}

var allowedMetadataObjectTypes = map[string]struct{}{
	"GLOBAL":          {},
	"SCHEMA":          {},
	"TABLE":           {},
	"FUNCTION":        {},
	"PROCEDURE":       {},
	"USER_LEVEL_LOCK": {},
	"COMMIT":          {},
	"OTHER":           {},
}

var allowedMetadataLockTypes = map[string]struct{}{
	"SHARED_READ":          {},
	"SHARED_WRITE":         {},
	"SHARED_READ_ONLY":     {},
	"SHARED_NO_WRITE":      {},
	"SHARED_NO_READ_WRITE": {},
	"EXCLUSIVE":            {},
	"INTENTION_EXCLUSIVE":  {},
	"OTHER":                {},
}

var allowedMetadataLockDurations = map[string]struct{}{
	"STATEMENT":   {},
	"TRANSACTION": {},
	"EXPLICIT":    {},
	"SESSION":     {},
	"OTHER":       {},
}

func normalizeSignalStrings(values []string) []string {
	output := append([]string{}, values...)
	sort.Strings(output)
	unique := make([]string, 0, len(output))
	for _, value := range output {
		if value == "" {
			continue
		}
		if len(unique) > 0 && unique[len(unique)-1] == value {
			continue
		}
		unique = append(unique, value)
	}
	return unique
}
