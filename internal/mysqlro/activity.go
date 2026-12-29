package mysqlro

import (
	"context"
	"database/sql"
	"sort"
	"strings"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

type ActivityReader struct {
	db *sql.DB
}

func NewActivityReader(db *sql.DB) *ActivityReader {
	return &ActivityReader{db: db}
}

func (r *ActivityReader) ReadActivity(ctx context.Context) (model.ActivitySnapshot, error) {
	return ReadActivitySnapshot(ctx, r.db)
}

func ReadActivitySnapshot(ctx context.Context, db *sql.DB) (model.ActivitySnapshot, error) {
	snapshot := model.ActivitySnapshot{
		Access:     model.AccessOK,
		WaitAccess: model.AccessUnavailable,
		Threads:    []model.ActivityThread{},
		Quality: model.AttributionQuality{
			Status:  model.QualityOK,
			Flags:   []string{},
			Missing: []string{},
		},
	}
	if err := readActivityStatements(ctx, db, &snapshot); err != nil {
		return model.ActivitySnapshot{}, err
	}
	if snapshot.Access != model.AccessOK {
		return snapshot, nil
	}
	if err := readActivityWaits(ctx, db, &snapshot); err != nil {
		return model.ActivitySnapshot{}, err
	}
	return snapshot, nil
}

func readActivityStatements(
	ctx context.Context,
	db *sql.DB,
	snapshot *model.ActivitySnapshot,
) error {
	rows, err := db.QueryContext(ctx, activityStatementsQuery)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		snapshot.Access = access
		snapshot.Complete = false
		snapshot.Quality.Status = model.QualityUnavailable
		snapshot.Quality.Missing = appendUniqueReason(
			snapshot.Quality.Missing,
			activityAccessReason(access),
		)
		return nil
	}
	defer rows.Close()

	byThread := make(map[uint64]*model.ActivityThread)
	historySeen := make(map[uint64]map[uint64]struct{})
	for rows.Next() {
		var (
			threadID      sql.NullInt64
			processListID sql.NullInt64
			osTID         sql.NullInt64
			threadType    sql.NullString
			collector     sql.NullBool
			sourceOrder   sql.NullInt64
			eventID       sql.NullInt64
			endEventID    sql.NullInt64
			eventName     sql.NullString
			digest        sql.NullString
			lockTimePS    sql.NullInt64
			timerWaitPS   sql.NullInt64
			nestingID     sql.NullInt64
			nestingType   sql.NullString
		)
		if err := rows.Scan(
			&threadID,
			&processListID,
			&osTID,
			&threadType,
			&collector,
			&sourceOrder,
			&eventID,
			&endEventID,
			&eventName,
			&digest,
			&lockTimePS,
			&timerWaitPS,
			&nestingID,
			&nestingType,
		); err != nil {
			return sanitizeFatal(err)
		}
		if !threadID.Valid || threadID.Int64 <= 0 {
			continue
		}
		id := uint64(threadID.Int64)
		thread := byThread[id]
		if thread == nil {
			thread = &model.ActivityThread{
				ThreadID:   id,
				Type:       activityThreadType(threadType.String),
				Collector:  collector.Valid && collector.Bool,
				Statements: []model.StatementActivity{},
				Wait:       model.WaitActivity{State: model.WaitStateUnknown},
			}
			if processListID.Valid && processListID.Int64 > 0 {
				value := uint64(processListID.Int64)
				thread.ProcessListID = &value
			}
			if osTID.Valid && osTID.Int64 > 0 && osTID.Int64 <= int64(^uint(0)>>1) {
				value := int(osTID.Int64)
				thread.OSTID = &value
			}
			byThread[id] = thread
		}
		if eventID.Valid && eventID.Int64 > 0 {
			statement := model.StatementActivity{
				EventID:    uint64(eventID.Int64),
				TemplateID: privacy.StatementTemplate(digest.String, eventName.String),
				Nested: (nestingID.Valid && nestingID.Int64 > 0) ||
					strings.TrimSpace(nestingType.String) != "",
			}
			if endEventID.Valid && endEventID.Int64 > 0 {
				value := uint64(endEventID.Int64)
				statement.EndEventID = &value
			}
			if lockTimePS.Valid && lockTimePS.Int64 > 0 {
				value := uint64(lockTimePS.Int64) / 1000
				statement.LockWaitNS = &value
			}
			if timerWaitPS.Valid && timerWaitPS.Int64 >= 0 {
				value := timerWaitPS.Int64 / 1000
				statement.ElapsedNS = &value
			}
			if sourceOrder.Valid && sourceOrder.Int64 > 0 {
				if statement.EndEventID == nil {
					continue
				}
				if historySeen[id] == nil {
					historySeen[id] = map[uint64]struct{}{}
				}
				if _, duplicate := historySeen[id][statement.EventID]; duplicate {
					continue
				}
				historySeen[id][statement.EventID] = struct{}{}
				thread.History = append(thread.History, statement)
			} else {
				thread.Statements = append(thread.Statements, statement)
			}
		}
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		snapshot.Access = access
		snapshot.Complete = false
		snapshot.Quality.Status = model.QualityUnavailable
		snapshot.Quality.Missing = appendUniqueReason(
			snapshot.Quality.Missing,
			activityAccessReason(access),
		)
		return nil
	}
	snapshot.Complete = true
	snapshot.Threads = flattenActivityThreads(byThread)
	return nil
}

func readActivityWaits(
	ctx context.Context,
	db *sql.DB,
	snapshot *model.ActivitySnapshot,
) error {
	rows, err := db.QueryContext(ctx, activityWaitsQuery)
	if err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		markWaitSnapshotUnavailable(snapshot, access)
		return nil
	}
	defer rows.Close()

	type waitObservation struct {
		count   int
		eventID uint64
		event   string
	}
	activeWaits := make(map[uint64]waitObservation)
	for rows.Next() {
		var (
			threadID    sql.NullInt64
			eventID     sql.NullInt64
			endEventID  sql.NullInt64
			eventName   sql.NullString
			timerWait   sql.NullInt64
			nestingID   sql.NullInt64
			nestingType sql.NullString
		)
		if err := rows.Scan(
			&threadID,
			&eventID,
			&endEventID,
			&eventName,
			&timerWait,
			&nestingID,
			&nestingType,
		); err != nil {
			return sanitizeFatal(err)
		}
		if !threadID.Valid || threadID.Int64 <= 0 || !eventID.Valid || eventID.Int64 <= 0 {
			continue
		}
		if endEventID.Valid && endEventID.Int64 > 0 {
			continue
		}
		id := uint64(threadID.Int64)
		observation := activeWaits[id]
		observation.count++
		if observation.count == 1 {
			observation.eventID = uint64(eventID.Int64)
			observation.event = privacy.WaitEventTemplate(eventName.String)
		}
		activeWaits[id] = observation
	}
	if err := rows.Err(); err != nil {
		access, fatal := classifyOptionalError(err)
		if fatal != nil {
			return fatal
		}
		markWaitSnapshotUnavailable(snapshot, access)
		return nil
	}

	for index := range snapshot.Threads {
		thread := &snapshot.Threads[index]
		observation := activeWaits[thread.ThreadID]
		switch observation.count {
		case 0:
			thread.Wait = model.WaitActivity{State: model.WaitStateNotWaiting}
		case 1:
			thread.Wait = model.WaitActivity{
				State:         model.WaitStateWaiting,
				EventTemplate: observation.event,
			}
		default:
			thread.Wait = model.WaitActivity{State: model.WaitStateUnknown}
			snapshot.Quality.Flags = appendUniqueReason(
				snapshot.Quality.Flags,
				model.AttributionFlagWaitAmbiguity,
			)
			snapshot.Quality.Status = model.QualityPartial
		}
	}
	snapshot.WaitAccess = model.AccessOK
	return nil
}

func flattenActivityThreads(byThread map[uint64]*model.ActivityThread) []model.ActivityThread {
	ids := make([]uint64, 0, len(byThread))
	for id := range byThread {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	threads := make([]model.ActivityThread, 0, len(ids))
	for _, id := range ids {
		thread := byThread[id]
		sort.Slice(thread.Statements, func(i, j int) bool {
			return thread.Statements[i].EventID < thread.Statements[j].EventID
		})
		sort.Slice(thread.History, func(i, j int) bool {
			return thread.History[i].EventID < thread.History[j].EventID
		})
		threads = append(threads, *thread)
	}
	return threads
}

func activityThreadType(value string) string {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "FOREGROUND":
		return model.ActivityThreadForeground
	case "BACKGROUND":
		return model.ActivityThreadBackground
	default:
		return model.ActivityThreadUnknown
	}
}

func activityAccessReason(access model.AccessState) string {
	if access == model.AccessPermissionDenied {
		return model.ReasonActivityPermissionDenied
	}
	return model.ReasonActivityUnavailable
}

func markWaitSnapshotUnavailable(snapshot *model.ActivitySnapshot, access model.AccessState) {
	snapshot.WaitAccess = access
	reason := model.ReasonWaitUnavailable
	if access == model.AccessPermissionDenied {
		reason = model.ReasonWaitPermissionDenied
	}
	snapshot.Quality.Flags = appendUniqueReason(
		snapshot.Quality.Flags,
		model.AttributionFlagWaitSnapshotMissing,
	)
	snapshot.Quality.Missing = appendUniqueReason(snapshot.Quality.Missing, reason)
	snapshot.Quality.Status = model.QualityPartial
	for index := range snapshot.Threads {
		snapshot.Threads[index].Wait = model.WaitActivity{State: model.WaitStateUnknown}
	}
}

func appendUniqueReason(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
