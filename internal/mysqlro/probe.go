package mysqlro

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"

	"mysql-load-monitor/internal/model"
)

type ThreadVisibilityChecker interface {
	CheckThreadVisibility(osTIDs []uint64) model.ThreadVisibility
}

func Probe(
	ctx context.Context,
	db *sql.DB,
	targetDatabase string,
	visibility ThreadVisibilityChecker,
) (model.ProbeSnapshot, error) {
	var snapshot model.ProbeSnapshot

	server, err := probeServer(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.Server = server

	targetExists, err := probeTargetDatabase(ctx, db, targetDatabase)
	if err != nil {
		return snapshot, err
	}
	snapshot.TargetDatabaseExists = targetExists

	uptime, err := probeUptime(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.Server.UptimeSeconds = uptime

	snapshot.Consumers, err = probeConsumers(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.Instruments, err = probeInstruments(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.Summary, err = probeSummary(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.History, err = probeHistory(ctx, db)
	if err != nil {
		return snapshot, err
	}
	snapshot.Threads, err = probeThreads(ctx, db, visibility)
	if err != nil {
		return snapshot, err
	}
	snapshot.Locks, err = probeLocks(ctx, db)
	if err != nil {
		return snapshot, err
	}
	return snapshot, nil
}

func probeServer(ctx context.Context, db *sql.DB) (model.ServerProbe, error) {
	var version, uuid sql.NullString
	var performanceSchema int64
	var unixTime int64
	err := db.QueryRowContext(ctx, metadataQuery).Scan(&version, &uuid, &performanceSchema, &unixTime)
	if err != nil {
		return model.ServerProbe{}, sanitizeFatal(err)
	}
	return model.ServerProbe{
		Version:                  version.String,
		UUID:                     uuid.String,
		PerformanceSchemaEnabled: performanceSchema != 0,
		DatabaseUnixTime:         unixTime,
	}, nil
}

func probeTargetDatabase(ctx context.Context, db *sql.DB, targetDatabase string) (bool, error) {
	var schema string
	err := db.QueryRowContext(ctx, targetDatabaseQuery, targetDatabase).Scan(&schema)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, sanitizeFatal(err)
	}
	return true, nil
}

func probeUptime(ctx context.Context, db *sql.DB) (uint64, error) {
	rows, err := db.QueryContext(ctx, uptimeQuery)
	if err != nil {
		return 0, sanitizeFatal(err)
	}
	defer rows.Close()

	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return 0, sanitizeFatal(err)
		}
		if strings.EqualFold(name, "Uptime") {
			uptime, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return 0, &Error{Code: ErrorProbeFailed}
			}
			return uptime, nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, sanitizeFatal(err)
	}
	return 0, &Error{Code: ErrorProbeFailed}
}

func probeConsumers(ctx context.Context, db *sql.DB) (model.ConsumerProbe, error) {
	probe := model.ConsumerProbe{Access: model.AccessOK}
	rows, err := db.QueryContext(ctx, consumersQuery)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return model.ConsumerProbe{}, fatal
		}
		probe.Access = access
		return probe, nil
	}
	defer rows.Close()

	for rows.Next() {
		var name, enabled string
		if err := rows.Scan(&name, &enabled); err != nil {
			return model.ConsumerProbe{}, sanitizeFatal(err)
		}
		on := strings.EqualFold(enabled, "YES")
		switch strings.ToLower(name) {
		case "statements_digest":
			probe.StatementsDigestEnabled = on
		case "events_statements_current":
			probe.EventsStatementsCurrentEnabled = on
		case "events_statements_history":
			probe.EventsStatementsHistoryEnabled = on
		case "events_statements_history_long":
			probe.EventsStatementsHistoryLongEnabled = on
		}
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return model.ConsumerProbe{}, fatal
		}
		probe.Access = access
	}
	return probe, nil
}

func probeInstruments(ctx context.Context, db *sql.DB) (model.InstrumentProbe, error) {
	enabled, timed, access, err := queryTwoCounts(ctx, db, instrumentsQuery)
	if err != nil {
		return model.InstrumentProbe{}, err
	}
	return model.InstrumentProbe{
		Access:           access,
		StatementEnabled: enabled,
		StatementTimed:   timed,
	}, nil
}

func probeSummary(ctx context.Context, db *sql.DB) (model.SummaryProbe, error) {
	before, beforeTimed, beforeAccess, err := queryTwoCounts(ctx, db, summaryQuery)
	if err != nil {
		return model.SummaryProbe{}, err
	}
	after, afterTimed, afterAccess, err := queryTwoCounts(ctx, db, summaryQuery)
	if err != nil {
		return model.SummaryProbe{}, err
	}
	timedRows := beforeTimed
	if afterTimed > timedRows {
		timedRows = afterTimed
	}
	return model.SummaryProbe{
		Access:      combineAccess(beforeAccess, afterAccess),
		CountBefore: before,
		CountAfter:  after,
		TimedRows:   timedRows,
	}, nil
}

func probeHistory(ctx context.Context, db *sql.DB) (model.HistoryProbe, error) {
	currentAccess, err := queryAccessOnly(ctx, db, currentStatementsQuery)
	if err != nil {
		return model.HistoryProbe{}, err
	}
	records, timedRecords, historyAccess, err := queryTwoCounts(ctx, db, historyQuery)
	if err != nil {
		return model.HistoryProbe{}, err
	}
	longRecords, longTimedRecords, longAccess, err := queryTwoCounts(ctx, db, historyLongQuery)
	if err != nil {
		return model.HistoryProbe{}, err
	}
	return model.HistoryProbe{
		CurrentAccess:    currentAccess,
		HistoryAccess:    historyAccess,
		LongAccess:       longAccess,
		Records:          records,
		TimedRecords:     timedRecords,
		LongRecords:      longRecords,
		LongTimedRecords: longTimedRecords,
	}, nil
}

func probeThreads(
	ctx context.Context,
	db *sql.DB,
	visibility ThreadVisibilityChecker,
) (model.ThreadProbe, error) {
	probe := model.ThreadProbe{Access: model.AccessOK}
	rows, err := db.QueryContext(ctx, threadsQuery)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return model.ThreadProbe{}, fatal
		}
		probe.Access = access
		return probe, nil
	}
	defer rows.Close()

	var osTIDs []uint64
	for rows.Next() {
		var osID sql.NullInt64
		var instrumented, history sql.NullString
		if err := rows.Scan(&osID, &instrumented, &history); err != nil {
			return model.ThreadProbe{}, sanitizeFatal(err)
		}
		probe.Total++
		if strings.EqualFold(instrumented.String, "YES") {
			probe.Instrumented++
		}
		if strings.EqualFold(history.String, "YES") {
			probe.HistoryEnabled++
		}
		if osID.Valid && osID.Int64 > 0 {
			probe.Mapped++
			osTIDs = append(osTIDs, uint64(osID.Int64))
		}
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return model.ThreadProbe{}, fatal
		}
		probe.Access = access
		return probe, nil
	}
	if len(osTIDs) == 0 {
		return probe, nil
	}
	threadVisibility := visibility.CheckThreadVisibility(osTIDs)
	probe.PIDNamespace = threadVisibility.PIDNamespace
	probe.Visible = threadVisibility.Visible
	return probe, nil
}

func probeLocks(ctx context.Context, db *sql.DB) (model.LockProbe, error) {
	lockWaitsAccess, err := queryAccessOnly(ctx, db, lockWaitsQuery)
	if err != nil {
		return model.LockProbe{}, err
	}
	trxAccess, err := queryAccessOnly(ctx, db, transactionsQuery)
	if err != nil {
		return model.LockProbe{}, err
	}
	metadataLocksAccess, err := queryAccessOnly(ctx, db, metadataLocksQuery)
	if err != nil {
		return model.LockProbe{}, err
	}
	return model.LockProbe{
		LockWaitsAccess:     lockWaitsAccess,
		TrxAccess:           trxAccess,
		MetadataLocksAccess: metadataLocksAccess,
	}, nil
}

func queryTwoCounts(
	ctx context.Context,
	db *sql.DB,
	query string,
) (uint64, uint64, model.AccessState, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		return 0, 0, access, fatal
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			access, fatal := classifyOptionalError(err)
			return 0, 0, access, fatal
		}
		return 0, 0, model.AccessUnavailable, &Error{Code: ErrorProbeFailed}
	}
	var first, second uint64
	if err := rows.Scan(&first, &second); err != nil {
		return 0, 0, model.AccessUnavailable, sanitizeFatal(err)
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		return first, second, access, fatal
	}
	return first, second, model.AccessOK, nil
}

func queryAccessOnly(ctx context.Context, db *sql.DB, query string) (model.AccessState, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return classifyOptionalError(err)
	}
	defer rows.Close()

	for rows.Next() {
		var ignored int64
		if err := rows.Scan(&ignored); err != nil {
			return model.AccessUnavailable, sanitizeFatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		return classifyOptionalError(err)
	}
	return model.AccessOK, nil
}
