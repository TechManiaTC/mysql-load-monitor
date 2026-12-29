package model

import (
	"encoding/json"
	"time"
)

const (
	EventWindowSchemaVersion = "loadmon.event-window.v1"
	EventWindowRuleVersion   = "event-window-v1"
)

const (
	WindowTrackResourceCPU        = "resource.cpu"
	WindowTrackResourceCapacity   = "resource.capacity"
	WindowTrackResourceAttribute  = "resource.attribution"
	WindowTrackWorkloadSQL        = "workload.sql"
	WindowTrackActivity           = "activity"
	WindowTrackWait               = "wait"
	WindowTrackSignal             = "signal"
	WindowTrackApplicationPool    = "application.pool"
	WindowTrackApplicationRequest = "application.request"
	WindowTrackApplicationJVM     = "application.jvm"
)

const (
	WindowProvenanceOriginal             = "original"
	WindowProvenanceWindowStatistic      = "window_statistic"
	WindowProvenanceDownsampledStatistic = "downsampled_statistic"
	WindowAggregationNone                = "none"
	WindowAggregationBucketSummary       = "bucket_summary"
)

const (
	EventWindowStateAvailable   = "available"
	EventWindowStatePartial     = "partial"
	EventWindowStateUnavailable = "unavailable"
)

type EventWindow struct {
	SchemaVersion         string                       `json:"schema_version"`
	RuleVersion           string                       `json:"rule_version"`
	GeneratedAt           time.Time                    `json:"generated_at"`
	AsOf                  time.Time                    `json:"as_of"`
	State                 string                       `json:"state"`
	Downsampled           bool                         `json:"downsampled"`
	Time                  EventWindowTime              `json:"time"`
	Event                 EventWindowEvent             `json:"event"`
	Bounds                EventWindowBounds            `json:"bounds"`
	Query                 EventWindowQuery             `json:"query"`
	Policy                EventWindowPolicy            `json:"policy"`
	Quality               EventWindowQuality           `json:"quality"`
	Gaps                  []EventWindowGap             `json:"gaps"`
	Tracks                []EventWindowTrack           `json:"tracks"`
	Sampling              []BaselineSamplingSegment    `json:"sampling"`
	Timeline              []BaselineTimelineEntry      `json:"timeline"`
	SceneGaps             []BaselineSceneGap           `json:"scene_gaps"`
	AttributionExecutions []ExecutionAttributionReport `json:"attribution_executions"`
	Joint                 *JointAssessment             `json:"joint,omitempty"`
}

type EventWindowEvent struct {
	ID                string              `json:"id"`
	InstanceID        string              `json:"instance_id"`
	State             string              `json:"state"`
	Symptom           string              `json:"symptom,omitempty"`
	CaptureGeneration string              `json:"capture_generation,omitempty"`
	ObservationID     string              `json:"observation_id,omitempty"`
	SceneID           string              `json:"scene_id,omitempty"`
	StartedAt         time.Time           `json:"started_at"`
	ConfirmedAt       time.Time           `json:"confirmed_at"`
	RecoveredAt       *time.Time          `json:"recovered_at,omitempty"`
	Branches          []EventWindowBranch `json:"branches"`
	Lock              *SignalLockSnapshot `json:"lock,omitempty"`
}

type EventWindowBranch struct {
	ID            string                   `json:"id"`
	Kind          string                   `json:"kind"`
	Status        string                   `json:"status"`
	ObservationID string                   `json:"observation_id,omitempty"`
	StartedAt     time.Time                `json:"started_at"`
	ConfirmedAt   *time.Time               `json:"confirmed_at,omitempty"`
	EndedAt       *time.Time               `json:"ended_at,omitempty"`
	RecoveredAt   *time.Time               `json:"recovered_at,omitempty"`
	Missing       []string                 `json:"missing"`
	Recovery      BaselineRecoveryProgress `json:"recovery"`
}

type EventWindowTime struct {
	WallClock            string `json:"wall_clock"`
	MonotonicClock       string `json:"monotonic_clock"`
	TimestampUnit        string `json:"timestamp_unit"`
	TimestampPrecisionNS int64  `json:"timestamp_precision_ns"`
}

type EventWindowBounds struct {
	PreWindowStart    time.Time  `json:"pre_window_start"`
	PreWindowEnd      time.Time  `json:"pre_window_end"`
	SustainedStart    time.Time  `json:"sustained_start"`
	SustainedEnd      time.Time  `json:"sustained_end"`
	PostWindowStart   *time.Time `json:"post_window_start,omitempty"`
	PostWindowEnd     *time.Time `json:"post_window_end,omitempty"`
	WindowStart       time.Time  `json:"window_start"`
	WindowEnd         time.Time  `json:"window_end"`
	AvailableStart    *time.Time `json:"available_start,omitempty"`
	AvailableEnd      *time.Time `json:"available_end,omitempty"`
	PostWindowPending bool       `json:"post_window_pending"`
}

type EventWindowQuality struct {
	Status  QualityStatus `json:"status"`
	Flags   []string      `json:"flags"`
	Missing []string      `json:"missing"`
}

type EventWindowQuery struct {
	InstanceID            string     `json:"instance_id,omitempty"`
	RequestedFrom         *time.Time `json:"requested_from,omitempty"`
	RequestedTo           *time.Time `json:"requested_to,omitempty"`
	From                  time.Time  `json:"from"`
	To                    time.Time  `json:"to"`
	RequestedResolutionNS *int64     `json:"requested_resolution_ns,omitempty"`
	EffectiveResolutionNS int64      `json:"effective_resolution_ns"`
	Clipped               bool       `json:"clipped"`
	Limit                 int        `json:"limit"`
	Offset                int        `json:"offset"`
}

type EventWindowPolicy struct {
	RetainedDurationNS    int64 `json:"retained_duration_ns"`
	FullResolutionLimitNS int64 `json:"full_resolution_limit_ns"`
	RawEdgeDurationNS     int64 `json:"raw_edge_duration_ns"`
	DefaultResolutionNS   int64 `json:"default_resolution_ns"`
	MaxMiddleBuckets      int   `json:"max_middle_buckets"`
}

type EventWindowGap struct {
	Track            string    `json:"track,omitempty"`
	Source           string    `json:"source"`
	StartAt          time.Time `json:"start_at"`
	EndAt            time.Time `json:"end_at"`
	StartMonotonicNS *int64    `json:"start_monotonic_ns,omitempty"`
	EndMonotonicNS   *int64    `json:"end_monotonic_ns,omitempty"`
	Reason           string    `json:"reason"`
}

type EventWindowTrack struct {
	Key        string                `json:"key"`
	Label      string                `json:"label"`
	State      string                `json:"state"`
	Units      map[string]string     `json:"units"`
	Quality    EventWindowQuality    `json:"quality"`
	Gaps       []EventWindowGap      `json:"gaps"`
	Segments   []EventWindowSegment  `json:"segments"`
	Samples    []EventWindowSample   `json:"samples"`
	Pagination EventWindowPagination `json:"pagination"`
}

type EventWindowPagination struct {
	Offset          int  `json:"offset"`
	Limit           int  `json:"limit"`
	TotalSamples    int  `json:"total_samples"`
	ReturnedSamples int  `json:"returned_samples"`
	HasMore         bool `json:"has_more"`
	NextOffset      *int `json:"next_offset,omitempty"`
}

type EventWindowSegment struct {
	ID               string    `json:"id"`
	StartAt          time.Time `json:"start_at"`
	EndAt            time.Time `json:"end_at"`
	StartMonotonicNS int64     `json:"start_monotonic_ns"`
	EndMonotonicNS   int64     `json:"end_monotonic_ns"`
	BreakReasons     []string  `json:"break_reasons"`
	SampleCount      int       `json:"sample_count"`
}

type EventWindowSample struct {
	ID               string                          `json:"id"`
	CapturedAt       time.Time                       `json:"captured_at"`
	MonotonicNS      int64                           `json:"monotonic_ns"`
	StartAt          *time.Time                      `json:"start_at,omitempty"`
	EndAt            *time.Time                      `json:"end_at,omitempty"`
	StartMonotonicNS *int64                          `json:"start_monotonic_ns,omitempty"`
	EndMonotonicNS   *int64                          `json:"end_monotonic_ns,omitempty"`
	Provenance       string                          `json:"provenance"`
	Source           string                          `json:"source"`
	Downsampled      bool                            `json:"downsampled"`
	Aggregation      string                          `json:"aggregation"`
	RawSampleCount   int                             `json:"raw_sample_count"`
	SegmentID        string                          `json:"segment_id,omitempty"`
	Labels           map[string]string               `json:"labels,omitempty"`
	Values           map[string]float64              `json:"values,omitempty"`
	Summaries        map[string]EventWindowStatistic `json:"summaries,omitempty"`
	LandmarkReasons  []string                        `json:"landmark_reasons,omitempty"`
	Quality          EventWindowQuality              `json:"quality"`
	Missing          []string                        `json:"missing,omitempty"`
	Details          json.RawMessage                 `json:"details,omitempty"`
}

type EventWindowStatistic struct {
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Average float64 `json:"average"`
	First   float64 `json:"first"`
	Last    float64 `json:"last"`
	Count   int     `json:"count"`
}
