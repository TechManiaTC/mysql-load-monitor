package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type HistoryLayer string

const (
	HistoryMinute     HistoryLayer = "minute"
	HistoryFiveMinute HistoryLayer = "five_minute"
)

type HistoryCategory string

const (
	HistoryDatabase          HistoryCategory = "database"
	HistorySQL               HistoryCategory = "sql"
	HistorySource            HistoryCategory = "source"
	HistoryApplicationGroup  HistoryCategory = "application_group"
	HistoryApplicationPool   HistoryCategory = "application_pool"
	HistoryApplicationThread HistoryCategory = "application_thread"
	HistoryEvent             HistoryCategory = "event"
)

var (
	ErrInvalidHistoryQuery = errors.New("store: invalid history query")
)

type HistoryQuery struct {
	InstanceID string
	Layer      HistoryLayer
	Category   HistoryCategory
	ObjectKey  string
	From       *time.Time
	To         *time.Time
	Limit      int
	Offset     int
}

type HistoryPoint struct {
	Layer           HistoryLayer       `json:"layer"`
	InstanceID      string             `json:"instance_id"`
	BucketStart     time.Time          `json:"bucket_start"`
	BucketEnd       time.Time          `json:"bucket_end"`
	Category        HistoryCategory    `json:"category"`
	ObjectKey       string             `json:"object_key"`
	Dimensions      map[string]string  `json:"dimensions"`
	SampleCount     int64              `json:"sample_count"`
	ValidDurationNS int64              `json:"valid_duration_ns"`
	GapCount        int64              `json:"gap_count"`
	Incomplete      bool               `json:"incomplete"`
	QualityStatus   string             `json:"quality_status"`
	Flags           []string           `json:"flags"`
	Missing         []string           `json:"missing"`
	Metrics         map[string]float64 `json:"metrics"`
}

type HistoryPage struct {
	Points []HistoryPoint `json:"points"`
	Total  int            `json:"total"`
}

func (s *Store) QueryHistory(
	ctx context.Context,
	query HistoryQuery,
) (HistoryPage, error) {
	if query.Layer != HistoryMinute &&
		query.Layer != HistoryFiveMinute {
		return HistoryPage{}, ErrInvalidHistoryQuery
	}
	if query.From != nil && query.To != nil &&
		!query.From.Before(*query.To) {
		return HistoryPage{}, ErrInvalidHistoryQuery
	}
	if query.Offset < 0 {
		return HistoryPage{}, ErrInvalidHistoryQuery
	}
	limit := query.Limit
	if limit <= 0 {
		limit = 500
	}
	if limit > 5000 {
		limit = 5000
	}
	if query.Category != "" && !validHistoryCategory(query.Category) {
		return HistoryPage{}, ErrInvalidHistoryQuery
	}
	table := "history_minute_summaries"
	bucketDuration := time.Minute
	if query.Layer == HistoryFiveMinute {
		table = "history_five_minute_trends"
		bucketDuration = 5 * time.Minute
	}
	where, args := historyWhere(query)
	var total int
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM `+table+where,
		args...,
	).Scan(&total); err != nil {
		return HistoryPage{}, err
	}
	argsWithPage := append(append([]any{}, args...), limit, query.Offset)
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT instance_id, bucket_start, category, object_key,
		        dimensions_json, sample_count, valid_duration_ns,
		        gap_count, incomplete, quality_status,
		        flags_json, missing_json, metrics_json
		 FROM `+table+where+`
		 ORDER BY bucket_start, category, object_key
		 LIMIT ? OFFSET ?`,
		argsWithPage...,
	)
	if err != nil {
		return HistoryPage{}, err
	}
	defer rows.Close()
	page := HistoryPage{
		Points: []HistoryPoint{},
		Total:  total,
	}
	for rows.Next() {
		var point HistoryPoint
		var bucketStart int64
		var dimensionsJSON, flagsJSON, missingJSON, metricsJSON string
		var incomplete int
		if err := rows.Scan(
			&point.InstanceID,
			&bucketStart,
			&point.Category,
			&point.ObjectKey,
			&dimensionsJSON,
			&point.SampleCount,
			&point.ValidDurationNS,
			&point.GapCount,
			&incomplete,
			&point.QualityStatus,
			&flagsJSON,
			&missingJSON,
			&metricsJSON,
		); err != nil {
			return HistoryPage{}, err
		}
		point.Layer = query.Layer
		point.BucketStart = time.Unix(0, bucketStart).UTC()
		point.BucketEnd = point.BucketStart.Add(bucketDuration)
		point.Incomplete = incomplete != 0
		if err := json.Unmarshal([]byte(dimensionsJSON), &point.Dimensions); err != nil {
			return HistoryPage{}, fmt.Errorf("decode history dimensions: %w", err)
		}
		if err := json.Unmarshal([]byte(flagsJSON), &point.Flags); err != nil {
			return HistoryPage{}, fmt.Errorf("decode history flags: %w", err)
		}
		if err := json.Unmarshal([]byte(missingJSON), &point.Missing); err != nil {
			return HistoryPage{}, fmt.Errorf("decode history missing: %w", err)
		}
		if err := json.Unmarshal([]byte(metricsJSON), &point.Metrics); err != nil {
			return HistoryPage{}, fmt.Errorf("decode history metrics: %w", err)
		}
		if point.Dimensions == nil {
			point.Dimensions = map[string]string{}
		}
		if point.Flags == nil {
			point.Flags = []string{}
		}
		if point.Missing == nil {
			point.Missing = []string{}
		}
		if point.Metrics == nil {
			point.Metrics = map[string]float64{}
		}
		page.Points = append(page.Points, point)
	}
	if err := rows.Err(); err != nil {
		return HistoryPage{}, err
	}
	return page, nil
}

func historyWhere(query HistoryQuery) (string, []any) {
	conditions := []string{"1 = 1"}
	args := []any{}
	if value := strings.TrimSpace(query.InstanceID); value != "" {
		conditions = append(conditions, "instance_id = ?")
		args = append(args, value)
	}
	if query.Category != "" {
		conditions = append(conditions, "category = ?")
		args = append(args, string(query.Category))
	}
	if value := strings.TrimSpace(query.ObjectKey); value != "" {
		conditions = append(conditions, "object_key = ?")
		args = append(args, value)
	}
	if query.From != nil {
		conditions = append(conditions, "bucket_start >= ?")
		args = append(args, query.From.UTC().UnixNano())
	}
	if query.To != nil {
		conditions = append(conditions, "bucket_start < ?")
		args = append(args, query.To.UTC().UnixNano())
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func validHistoryCategory(category HistoryCategory) bool {
	switch category {
	case HistoryDatabase,
		HistorySQL,
		HistorySource,
		HistoryApplicationGroup,
		HistoryApplicationPool,
		HistoryApplicationThread,
		HistoryEvent:
		return true
	default:
		return false
	}
}

type historyQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
