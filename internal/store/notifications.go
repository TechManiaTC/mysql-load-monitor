package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mysql-load-monitor/internal/lifecycle"
)

const (
	NotificationStatusPending = "pending"
	NotificationStatusSending = "sending"
	NotificationStatusFailed  = "failed"
	NotificationStatusSent    = "sent"
)

var ErrNotificationClaimLost = errors.New("store: notification claim lost")

type NotificationJob struct {
	EventID       string
	InstanceID    string
	InstanceAlias string
	Kind          string
	ObservedAt    time.Time
	Attempt       int
	Event         lifecycle.Event
}

type NotificationOutboxStatus struct {
	Pending       int64      `json:"pending"`
	Sending       int64      `json:"sending"`
	Failed        int64      `json:"failed"`
	Sent          int64      `json:"sent"`
	Due           int64      `json:"due"`
	OldestDueAt   *time.Time `json:"oldest_due_at,omitempty"`
	LastErrorCode string     `json:"last_error_code,omitempty"`
}

func (s *Store) ClaimNotification(
	ctx context.Context,
	now time.Time,
	lease time.Duration,
) (NotificationJob, bool, error) {
	if now.IsZero() {
		now = s.now()
	}
	now = now.UTC()
	if lease <= 0 {
		return NotificationJob{}, false, errors.New("invalid notification lease")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return NotificationJob{}, false, fmt.Errorf("begin notification claim: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	nowNS := now.UnixNano()
	var job NotificationJob
	var observedAt int64
	var alias, detailJSON, currentStatus string
	var previousAttempt int
	err = tx.QueryRowContext(
		ctx,
		`SELECT i.event_id,
		        i.instance_id,
		        inst.alias,
		        i.kind,
		        i.observed_at,
		        i.attempt_count,
		        i.status,
		        e.detail_json
		 FROM event_notification_intents i
		 JOIN instances inst ON inst.id = i.instance_id
		 JOIN events e ON e.id = i.event_id AND e.instance_id = i.instance_id
		 WHERE (
		   (i.status IN (?, ?) AND i.next_attempt_at <= ?)
		   OR (i.status = ?
		       AND (i.lease_until IS NULL OR i.lease_until <= ?))
		 )
		 ORDER BY CASE i.status WHEN ? THEN 0 ELSE 1 END,
		          i.observed_at,
		          i.created_at,
		          i.event_id,
		          i.kind
		 LIMIT 1`,
		NotificationStatusPending,
		NotificationStatusFailed,
		nowNS,
		NotificationStatusSending,
		nowNS,
		NotificationStatusSending,
	).Scan(
		&job.EventID,
		&job.InstanceID,
		&alias,
		&job.Kind,
		&observedAt,
		&previousAttempt,
		&currentStatus,
		&detailJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return NotificationJob{}, false, nil
	}
	if err != nil {
		return NotificationJob{}, false, fmt.Errorf("read due notification: %w", err)
	}
	if err := json.Unmarshal([]byte(detailJSON), &job.Event); err != nil {
		return NotificationJob{}, false, fmt.Errorf("decode notification event: %w", err)
	}
	job.InstanceAlias = alias
	job.ObservedAt = time.Unix(0, observedAt).UTC()
	job.Attempt = previousAttempt + 1
	result, err := tx.ExecContext(
		ctx,
		`UPDATE event_notification_intents
		 SET status = ?,
		     attempt_count = ?,
		     last_attempt_at = ?,
		     lease_until = ?,
		     updated_at = ?
		 WHERE event_id = ?
		   AND kind = ?
		   AND status = ?
		   AND attempt_count = ?`,
		NotificationStatusSending,
		job.Attempt,
		nowNS,
		now.Add(lease).UnixNano(),
		nowNS,
		job.EventID,
		job.Kind,
		currentStatus,
		previousAttempt,
	)
	if err != nil {
		return NotificationJob{}, false, fmt.Errorf("claim notification: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return NotificationJob{}, false, err
	}
	if affected != 1 {
		return NotificationJob{}, false, ErrNotificationClaimLost
	}
	if err := tx.Commit(); err != nil {
		return NotificationJob{}, false, fmt.Errorf("commit notification claim: %w", err)
	}
	return job, true, nil
}

func (s *Store) CompleteNotification(
	ctx context.Context,
	eventID string,
	kind string,
	attempt int,
	at time.Time,
) error {
	if strings.TrimSpace(eventID) == "" ||
		!validNotificationKind(kind) ||
		attempt <= 0 ||
		at.IsZero() {
		return errors.New("invalid notification completion")
	}
	at = at.UTC()
	result, err := s.db.ExecContext(
		ctx,
		`UPDATE event_notification_intents
		 SET status = ?,
		     sent_at = ?,
		     lease_until = NULL,
		     last_error_code = '',
		     updated_at = ?
		 WHERE event_id = ?
		   AND kind = ?
		   AND status = ?
		   AND attempt_count = ?`,
		NotificationStatusSent,
		at.UnixNano(),
		at.UnixNano(),
		eventID,
		kind,
		NotificationStatusSending,
		attempt,
	)
	if err != nil {
		return fmt.Errorf("complete notification: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrNotificationClaimLost
	}
	return nil
}

func (s *Store) FailNotification(
	ctx context.Context,
	eventID string,
	kind string,
	attempt int,
	at time.Time,
	nextAttemptAt time.Time,
	errorCode string,
) error {
	if strings.TrimSpace(eventID) == "" ||
		!validNotificationKind(kind) ||
		attempt <= 0 ||
		at.IsZero() ||
		nextAttemptAt.IsZero() {
		return errors.New("invalid notification failure")
	}
	at = at.UTC()
	nextAttemptAt = nextAttemptAt.UTC()
	if nextAttemptAt.Before(at) {
		nextAttemptAt = at
	}
	result, err := s.db.ExecContext(
		ctx,
		`UPDATE event_notification_intents
		 SET status = ?,
		     next_attempt_at = ?,
		     lease_until = NULL,
		     last_error_code = ?,
		     updated_at = ?
		 WHERE event_id = ?
		   AND kind = ?
		   AND status = ?
		   AND attempt_count = ?`,
		NotificationStatusFailed,
		nextAttemptAt.UnixNano(),
		safeNotificationErrorCode(errorCode),
		at.UnixNano(),
		eventID,
		kind,
		NotificationStatusSending,
		attempt,
	)
	if err != nil {
		return fmt.Errorf("fail notification: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrNotificationClaimLost
	}
	return nil
}

func (s *Store) NotificationOutboxStatus(
	ctx context.Context,
	now time.Time,
) (NotificationOutboxStatus, error) {
	if now.IsZero() {
		now = s.now()
	}
	now = now.UTC()
	var result NotificationOutboxStatus
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT i.status, COUNT(*)
		 FROM event_notification_intents i
		 JOIN events e
		   ON e.id = i.event_id
		  AND e.instance_id = i.instance_id
		 GROUP BY i.status`,
	)
	if err != nil {
		return NotificationOutboxStatus{}, err
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			_ = rows.Close()
			return NotificationOutboxStatus{}, err
		}
		switch status {
		case NotificationStatusPending:
			result.Pending = count
		case NotificationStatusSending:
			result.Sending = count
		case NotificationStatusFailed:
			result.Failed = count
		case NotificationStatusSent:
			result.Sent = count
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return NotificationOutboxStatus{}, err
	}
	if err := rows.Close(); err != nil {
		return NotificationOutboxStatus{}, err
	}

	nowNS := now.UnixNano()
	var oldestDue sql.NullInt64
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*), MIN(i.observed_at)
		 FROM event_notification_intents i
		 JOIN events e
		   ON e.id = i.event_id
		  AND e.instance_id = i.instance_id
		 WHERE (
		   i.status IN (?, ?) AND i.next_attempt_at <= ?
		 ) OR (
		   i.status = ? AND (i.lease_until IS NULL OR i.lease_until <= ?)
		 )`,
		NotificationStatusPending,
		NotificationStatusFailed,
		nowNS,
		NotificationStatusSending,
		nowNS,
	).Scan(&result.Due, &oldestDue); err != nil {
		return NotificationOutboxStatus{}, err
	}
	if oldestDue.Valid {
		value := time.Unix(0, oldestDue.Int64).UTC()
		result.OldestDueAt = &value
	}
	var lastError string
	err = s.db.QueryRowContext(
		ctx,
		`SELECT i.last_error_code
		 FROM event_notification_intents i
		 JOIN events e
		   ON e.id = i.event_id
		  AND e.instance_id = i.instance_id
		 WHERE i.status <> ?
		   AND i.last_error_code <> ''
		 ORDER BY COALESCE(i.last_attempt_at, i.updated_at, i.created_at) DESC
		 LIMIT 1`,
		NotificationStatusSent,
	).Scan(&lastError)
	if err == nil {
		result.LastErrorCode = lastError
	} else if !errors.Is(err, sql.ErrNoRows) {
		return NotificationOutboxStatus{}, err
	}
	return result, nil
}

func validNotificationKind(kind string) bool {
	return kind == lifecycle.NotificationIntentStarted ||
		kind == lifecycle.NotificationIntentRecovered
}

func safeNotificationErrorCode(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" || len(value) > 64 {
		return "provider_error"
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		allowed := (current >= 'a' && current <= 'z') ||
			(current >= '0' && current <= '9') ||
			current == '_' || current == '-' || current == ':'
		if !allowed {
			return "provider_error"
		}
	}
	return value
}
