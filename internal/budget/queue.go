package budget

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"

	"mysql-load-monitor/internal/model"
)

const (
	DefaultQueueMaxAge   = 24 * time.Hour
	DefaultQueueMaxBytes = int64(256 * 1024 * 1024)
)

var (
	ErrInvalidQueueOptions = errors.New("invalid queue options")
	ErrInvalidQueueItem    = errors.New("invalid queue item")
	ErrQueuePersistFailed  = errors.New("queue persistence failed")
	ErrQueueBlocked        = errors.New("queue blocked after persistence failure")
)

type QueuePersister interface {
	Save(items []model.BudgetQueueItem) error
}

type QueueOptions struct {
	MaxAge    time.Duration
	MaxBytes  int64
	Persister QueuePersister
}

type Queue struct {
	maxAgeNS  int64
	maxBytes  int64
	persister QueuePersister
	items     []model.BudgetQueueItem
	gaps      []model.BudgetQueueGap
	blocked   bool
}

func NewQueue(options QueueOptions) (*Queue, error) {
	if options.MaxAge < 0 || options.MaxBytes < 0 {
		return nil, ErrInvalidQueueOptions
	}
	if options.MaxAge == 0 {
		options.MaxAge = DefaultQueueMaxAge
	}
	if options.MaxBytes == 0 {
		options.MaxBytes = DefaultQueueMaxBytes
	}
	return &Queue{
		maxAgeNS:  int64(options.MaxAge),
		maxBytes:  options.MaxBytes,
		persister: options.Persister,
		items:     []model.BudgetQueueItem{},
		gaps:      []model.BudgetQueueGap{},
	}, nil
}

func EncodedQueueItemSize(item model.BudgetQueueItem) (int64, error) {
	normalized, err := normalizeQueueItem(item)
	if err != nil {
		return 0, err
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return 0, ErrInvalidQueueItem
	}
	return int64(len(encoded) + 1), nil
}

func (q *Queue) Enqueue(
	item model.BudgetQueueItem,
	now time.Time,
) (bool, error) {
	normalized, err := normalizeQueueItem(item)
	if err != nil {
		return false, err
	}
	now = now.UTC()
	size, err := EncodedQueueItemSize(normalized)
	if err != nil {
		return false, err
	}
	if q.blocked {
		q.recordGap(now, model.BudgetQueueReasonBlocked, normalized.Type, size)
		return false, ErrQueueBlocked
	}

	candidate, gaps := q.prunedCandidate(now)
	accepted := true
	if size > q.maxBytes {
		accepted = false
	} else if normalized.Type != model.BudgetQueueTypeEventSummary {
		summaryBytes := queueBytesBySummary(candidate, true)
		if summaryBytes+size > q.maxBytes {
			accepted = false
		}
	}

	if accepted {
		var total int64
		candidate, total, gaps = trimQueueCapacity(
			candidate,
			q.maxBytes-size,
			normalized.Type == model.BudgetQueueTypeEventSummary,
			now,
			gaps,
		)
		if total+size <= q.maxBytes {
			candidate = append(candidate, normalized)
		} else {
			accepted = false
		}
	}
	if !accepted {
		gaps = append(gaps, queueGap(
			now,
			model.BudgetQueueReasonCapacity,
			normalized.Type,
			size,
		))
	}

	if err := q.persist(candidate); err != nil {
		q.blocked = true
		q.recordGap(
			now,
			model.BudgetQueueReasonDisk,
			normalized.Type,
			size,
		)
		return false, ErrQueuePersistFailed
	}
	q.items = candidate
	q.mergeGaps(gaps)
	return accepted, nil
}

func (q *Queue) Prune(now time.Time) error {
	if q.blocked {
		return ErrQueueBlocked
	}
	now = now.UTC()
	candidate, gaps := q.prunedCandidate(now)
	if len(gaps) == 0 {
		return nil
	}
	if err := q.persist(candidate); err != nil {
		q.blocked = true
		return ErrQueuePersistFailed
	}
	q.items = candidate
	q.mergeGaps(gaps)
	return nil
}

func (q *Queue) Resume(now time.Time) error {
	if !q.blocked {
		return nil
	}
	now = now.UTC()
	candidate, gaps := q.prunedCandidate(now)
	if err := q.persist(candidate); err != nil {
		return ErrQueuePersistFailed
	}
	q.items = candidate
	q.mergeGaps(gaps)
	q.blocked = false
	return nil
}

func (q *Queue) Report() model.BudgetQueueReport {
	items := cloneQueueItems(q.items)
	return model.BudgetQueueReport{
		MaxAgeNS:     q.maxAgeNS,
		MaxBytes:     q.maxBytes,
		CurrentCount: len(items),
		CurrentBytes: totalQueueBytes(items),
		Blocked:      q.blocked,
		Items:        items,
		Gaps:         append([]model.BudgetQueueGap{}, q.gaps...),
	}
}

func (q *Queue) prunedCandidate(
	now time.Time,
) ([]model.BudgetQueueItem, []model.BudgetQueueGap) {
	candidate := make([]model.BudgetQueueItem, 0, len(q.items))
	gaps := make([]model.BudgetQueueGap, 0)
	for _, item := range q.items {
		if now.Sub(item.CapturedAt) > time.Duration(q.maxAgeNS) {
			size, _ := EncodedQueueItemSize(item)
			gaps = append(gaps, queueGap(
				now,
				model.BudgetQueueReasonAge,
				item.Type,
				size,
			))
			continue
		}
		candidate = append(candidate, item)
	}
	candidate, _, gaps = trimQueueCapacity(
		candidate,
		q.maxBytes,
		true,
		now,
		gaps,
	)
	return candidate, gaps
}

func trimQueueCapacity(
	items []model.BudgetQueueItem,
	limit int64,
	allowSummary bool,
	now time.Time,
	gaps []model.BudgetQueueGap,
) ([]model.BudgetQueueItem, int64, []model.BudgetQueueGap) {
	total := totalQueueBytes(items)
	for total > limit {
		index := oldestQueueItemIndex(items, false)
		if index < 0 && allowSummary {
			index = oldestQueueItemIndex(items, true)
		}
		if index < 0 {
			break
		}
		evicted := items[index]
		evictedSize, _ := EncodedQueueItemSize(evicted)
		items = removeQueueItem(items, index)
		total -= evictedSize
		gaps = append(gaps, queueGap(
			now,
			model.BudgetQueueReasonCapacity,
			evicted.Type,
			evictedSize,
		))
	}
	return items, total, gaps
}

func (q *Queue) persist(items []model.BudgetQueueItem) error {
	if q.persister == nil {
		return nil
	}
	return q.persister.Save(cloneQueueItems(items))
}

func (q *Queue) recordGap(
	now time.Time,
	reason string,
	itemType string,
	size int64,
) {
	q.mergeGaps([]model.BudgetQueueGap{
		queueGap(now, reason, itemType, size),
	})
}

func (q *Queue) mergeGaps(gaps []model.BudgetQueueGap) {
	for _, gap := range gaps {
		merged := false
		for index := range q.gaps {
			if q.gaps[index].Reason != gap.Reason ||
				q.gaps[index].ItemType != gap.ItemType {
				continue
			}
			q.gaps[index].Count += gap.Count
			q.gaps[index].Bytes += gap.Bytes
			merged = true
			break
		}
		if !merged {
			q.gaps = append(q.gaps, gap)
		}
	}
}

func queueGap(
	now time.Time,
	reason string,
	itemType string,
	size int64,
) model.BudgetQueueGap {
	return model.BudgetQueueGap{
		At:       now.UTC(),
		Reason:   reason,
		ItemType: itemType,
		Count:    1,
		Bytes:    size,
	}
}

func normalizeQueueItem(
	item model.BudgetQueueItem,
) (model.BudgetQueueItem, error) {
	if !validQueueIdentifier(item.ID) ||
		(item.Type != model.BudgetQueueTypeEventSummary &&
			item.Type != model.BudgetQueueTypeOther) ||
		item.CapturedAt.IsZero() ||
		item.MonotonicNS < 0 ||
		len(item.Payload) == 0 {
		return model.BudgetQueueItem{}, ErrInvalidQueueItem
	}
	item.CapturedAt = item.CapturedAt.UTC()
	payload, err := normalizeQueuePayload(item.Payload)
	if err != nil {
		return model.BudgetQueueItem{}, ErrInvalidQueueItem
	}
	item.Payload = payload
	return item, nil
}

func normalizeQueuePayload(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, ErrInvalidQueueItem
	}
	var payload model.BudgetQueuePayload
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return nil, ErrInvalidQueueItem
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, ErrInvalidQueueItem
	}
	if !validQueuePayload(payload) {
		return nil, ErrInvalidQueueItem
	}
	if payload.StartedAt != nil {
		startedAt := payload.StartedAt.UTC()
		payload.StartedAt = &startedAt
	}
	if payload.EndedAt != nil {
		endedAt := payload.EndedAt.UTC()
		payload.EndedAt = &endedAt
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, ErrInvalidQueueItem
	}
	return encoded, nil
}

func validQueuePayload(payload model.BudgetQueuePayload) bool {
	if payload.EventID != nil && !validQueueIdentifier(*payload.EventID) {
		return false
	}
	if payload.RecordType != nil && !validQueueRecordType(*payload.RecordType) {
		return false
	}
	if payload.Tier != nil && !validQueueTier(*payload.Tier) {
		return false
	}
	if payload.Reason != nil && !validQueueReason(*payload.Reason) {
		return false
	}
	if payload.TaskKind != nil && !validQueueTaskKind(*payload.TaskKind) {
		return false
	}
	if payload.DurationNS != nil && *payload.DurationNS < 0 ||
		payload.TimeoutNS != nil && *payload.TimeoutNS < 0 ||
		payload.IntervalNS != nil && *payload.IntervalNS < 0 {
		return false
	}
	if payload.StartedAt != nil && payload.StartedAt.IsZero() ||
		payload.EndedAt != nil && payload.EndedAt.IsZero() {
		return false
	}
	if payload.StartedAt != nil && payload.EndedAt != nil &&
		payload.EndedAt.Before(*payload.StartedAt) {
		return false
	}
	return true
}

func validQueueRecordType(value string) bool {
	switch value {
	case model.BudgetQueueRecordEventSummary,
		model.BudgetQueueRecordSampling,
		model.BudgetQueueRecordBudget:
		return true
	default:
		return false
	}
}

func validQueueTier(value string) bool {
	switch value {
	case model.BaselineSamplingNormal,
		model.BaselineSamplingElevated,
		model.BaselineSamplingSustained,
		model.BaselineSamplingDegraded:
		return true
	default:
		return false
	}
}

func validQueueReason(value string) bool {
	switch value {
	case model.BudgetReasonInFlight,
		model.BudgetReasonAfterTimeout,
		model.BudgetReasonTaskTimeout,
		model.BudgetReasonTaskError,
		model.BudgetReasonMetricsMissing,
		model.BudgetReasonSlowPair,
		model.BudgetReasonBudgetRecovered,
		model.BudgetReasonTriggerEntered,
		model.BudgetReasonTriggerCleared,
		model.BudgetReasonDenseExpired,
		model.BudgetReasonHistorySuspended,
		model.BudgetReasonSummarySlowed,
		model.BudgetReasonActivitySlowed,
		model.BudgetReasonLockSlowed:
		return true
	default:
		return false
	}
}

func validQueueTaskKind(value string) bool {
	switch value {
	case model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest,
		model.BudgetTaskHistory,
		model.BudgetTaskLock:
		return true
	default:
		return false
	}
}

func validQueueIdentifier(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func totalQueueBytes(items []model.BudgetQueueItem) int64 {
	var total int64
	for _, item := range items {
		size, _ := EncodedQueueItemSize(item)
		total += size
	}
	return total
}

func queueBytesBySummary(items []model.BudgetQueueItem, wantSummary bool) int64 {
	var total int64
	for _, item := range items {
		isSummary := item.Type == model.BudgetQueueTypeEventSummary
		if isSummary != wantSummary {
			continue
		}
		size, _ := EncodedQueueItemSize(item)
		total += size
	}
	return total
}

func oldestQueueItemIndex(
	items []model.BudgetQueueItem,
	wantSummary bool,
) int {
	index := -1
	for i, item := range items {
		isSummary := item.Type == model.BudgetQueueTypeEventSummary
		if isSummary != wantSummary {
			continue
		}
		if index < 0 || item.CapturedAt.Before(items[index].CapturedAt) {
			index = i
		}
	}
	return index
}

func removeQueueItem(
	items []model.BudgetQueueItem,
	index int,
) []model.BudgetQueueItem {
	copy(items[index:], items[index+1:])
	return items[:len(items)-1]
}

func cloneQueueItems(
	items []model.BudgetQueueItem,
) []model.BudgetQueueItem {
	output := make([]model.BudgetQueueItem, len(items))
	for index, item := range items {
		output[index] = item
		output[index].Payload = append(json.RawMessage{}, item.Payload...)
	}
	return output
}
