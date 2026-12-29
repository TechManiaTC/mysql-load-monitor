package agent

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/uploadqueue"
)

func runQueueCommand(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	if len(args) == 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	switch args[0] {
	case "-h", "--help":
		_, _ = io.WriteString(stdout, usageText)
		return 0
	case "enqueue":
		return runQueueEnqueue(ctx, args[1:], stdout, stderr)
	case "status":
		return runQueueStatus(ctx, args[1:], stdout, stderr)
	case "drain":
		return runDrain(ctx, args[1:], getenv, stdout, stderr)
	default:
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
}

func runQueueEnqueue(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-agent queue enqueue", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	queuePath := ""
	instanceID := ""
	captureGeneration := ""
	sequence := int64(1)
	collectedAtText := ""
	monotonicNS := int64(0)
	classText := string(uploadqueue.ClassNormal)
	laneText := string(uploadqueue.LaneLive)

	flags.StringVar(&queuePath, "queue", queuePath, "local queue SQLite file")
	flags.StringVar(&instanceID, "instance-id", instanceID, "instance identifier")
	flags.StringVar(&captureGeneration, "capture-generation", captureGeneration, "capture generation identifier")
	flags.Int64Var(&sequence, "sequence", sequence, "batch sequence number")
	flags.StringVar(&collectedAtText, "collected-at", collectedAtText, "collection time in UTC RFC3339")
	flags.Int64Var(&monotonicNS, "monotonic-ns", monotonicNS, "host monotonic clock in nanoseconds")
	flags.StringVar(&classText, "class", classText, "normal or event_summary")
	flags.StringVar(&laneText, "lane", laneText, "live or backfill")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(queuePath) == "" ||
		instanceID == "" ||
		captureGeneration == "" ||
		sequence <= 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	monotonicSet := flagWasSet(flags, "monotonic-ns")
	if monotonicSet && monotonicNS < 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	class := uploadqueue.Class(classText)
	if class != uploadqueue.ClassNormal && class != uploadqueue.ClassEventSummary {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	lane := uploadqueue.Lane(laneText)
	if lane != uploadqueue.LaneLive && lane != uploadqueue.LaneBackfill {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	var clockTime time.Time
	var clockMonotonic int64
	clockLoaded := false
	loadClock := func() {
		if clockLoaded {
			return
		}
		clockTime, clockMonotonic = capture.NewSystemClock().Now()
		clockLoaded = true
	}
	var collectedAt time.Time
	if collectedAtText == "" {
		loadClock()
		collectedAt = clockTime
	} else {
		parsed, err := time.Parse(time.RFC3339Nano, collectedAtText)
		if err != nil || !strings.HasSuffix(collectedAtText, "Z") {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		collectedAt = parsed.UTC()
	}
	if !monotonicSet {
		loadClock()
		monotonicNS = clockMonotonic
	}
	if monotonicNS < 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	queue, err := uploadqueue.Open(uploadqueue.Config{Path: queuePath})
	if err != nil {
		return writeQueueCLIError(stderr, err)
	}
	result, enqueueErr := queue.Enqueue(ctx, protocol.Batch{
		SchemaVersion:     protocol.BatchSchemaVersion,
		RuleVersion:       protocol.BatchRuleVersion,
		InstanceID:        instanceID,
		CaptureGeneration: captureGeneration,
		Sequence:          sequence,
		CollectedAt:       collectedAt,
		MonotonicNS:       monotonicNS,
		Quality: protocol.Quality{
			Status: protocol.QualityStatusOK,
			Flags:  []string{},
		},
		CapabilitySummary: protocol.CapabilitySummary{
			Status:    protocol.CapabilityStatusUnknown,
			Available: []string{},
			Missing:   []string{},
		},
	}, uploadqueue.EnqueueOptions{
		Class: class,
		Lane:  lane,
	})
	closeErr := queue.Close()
	if enqueueErr != nil {
		return writeQueueCLIError(stderr, enqueueErr)
	}
	if closeErr != nil {
		return writeQueueCLIError(stderr, closeErr)
	}
	_ = json.NewEncoder(stdout).Encode(struct {
		Enqueued  bool   `json:"enqueued"`
		Duplicate bool   `json:"duplicate"`
		GapReason string `json:"gap_reason,omitempty"`
	}{
		Enqueued:  result.Accepted,
		Duplicate: result.Duplicate,
		GapReason: string(result.GapReason),
	})
	return 0
}

func runQueueStatus(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-agent queue status", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	queuePath := ""
	flags.StringVar(&queuePath, "queue", queuePath, "local queue SQLite file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(queuePath) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	queue, err := uploadqueue.Open(uploadqueue.Config{Path: queuePath})
	if err != nil {
		return writeQueueCLIError(stderr, err)
	}
	if err := queue.Prune(ctx); err != nil {
		_ = queue.Close()
		return writeQueueCLIError(stderr, err)
	}
	stats, err := queue.Stats(ctx)
	if err != nil {
		_ = queue.Close()
		return writeQueueCLIError(stderr, err)
	}
	gaps, err := queue.Gaps(ctx)
	if err != nil {
		_ = queue.Close()
		return writeQueueCLIError(stderr, err)
	}
	if err := queue.Close(); err != nil {
		return writeQueueCLIError(stderr, err)
	}
	_ = json.NewEncoder(stdout).Encode(struct {
		Pending           int64             `json:"pending"`
		Bytes             int64             `json:"bytes"`
		Normal            int64             `json:"normal"`
		EventSummary      int64             `json:"event_summary"`
		Blocked           bool              `json:"blocked"`
		MaxAgeSeconds     int64             `json:"max_age_seconds"`
		MaxBytes          int64             `json:"max_bytes"`
		DiskReserveBytes  uint64            `json:"disk_reserve_bytes"`
		OldestCollectedAt *time.Time        `json:"oldest_collected_at,omitempty"`
		NewestCollectedAt *time.Time        `json:"newest_collected_at,omitempty"`
		Gaps              []uploadqueue.Gap `json:"gaps"`
	}{
		Pending:           stats.Pending,
		Bytes:             stats.Bytes,
		Normal:            stats.Normal,
		EventSummary:      stats.EventSummary,
		Blocked:           stats.Blocked,
		MaxAgeSeconds:     int64(stats.MaxAge / time.Second),
		MaxBytes:          stats.MaxBytes,
		DiskReserveBytes:  stats.DiskReserveBytes,
		OldestCollectedAt: stats.OldestCollectedAt,
		NewestCollectedAt: stats.NewestCollectedAt,
		Gaps:              gaps,
	})
	return 0
}

func runDrain(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-agent drain", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	queuePath := ""
	serverURL := ""
	token := getenv("LOADMON_AGENT_TOKEN")
	tokenFile := ""
	caFile := ""
	timeout := 10 * time.Second
	attempts := defaultDrainAttempts
	maxItems := 0
	baseBackoff := defaultDrainBase
	maxBackoff := defaultDrainMaxBackoff

	flags.StringVar(&queuePath, "queue", queuePath, "local queue SQLite file")
	flags.StringVar(&serverURL, "server", serverURL, "HTTPS server base URL")
	flags.StringVar(&token, "token", token, "agent token")
	flags.StringVar(&tokenFile, "token-file", tokenFile, "file containing the agent token")
	flags.StringVar(&caFile, "ca-file", caFile, "additional CA certificate file")
	flags.DurationVar(&timeout, "timeout", timeout, "per-request timeout")
	flags.IntVar(&attempts, "attempts", attempts, "maximum attempts per queue item")
	flags.IntVar(&maxItems, "max-items", maxItems, "maximum acknowledged items, 0 for all")
	flags.DurationVar(&baseBackoff, "base-backoff", baseBackoff, "initial retry backoff")
	flags.DurationVar(&maxBackoff, "max-backoff", maxBackoff, "maximum retry backoff")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(queuePath) == "" ||
		timeout <= 0 ||
		attempts <= 0 ||
		maxItems < 0 ||
		baseBackoff <= 0 ||
		maxBackoff < baseBackoff {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if tokenFile != "" {
		if flagWasSet(flags, "token") {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		content, err := os.ReadFile(tokenFile)
		if err != nil || len(content) > 1024 {
			return writeCLIError(stderr, "invalid_token_file", 1)
		}
		token = strings.TrimRight(string(content), "\r\n")
	}
	if _, err := endpointURL(serverURL); err != nil {
		return writeCLIError(stderr, ErrorCode(err), 1)
	}
	if !validToken(token) {
		return writeCLIError(stderr, "invalid_token", 1)
	}

	queue, err := uploadqueue.Open(uploadqueue.Config{Path: queuePath})
	if err != nil {
		return writeQueueCLIError(stderr, err)
	}
	sender := HTTPSBatchSender{
		ServerURL: serverURL,
		Token:     token,
		CAFile:    caFile,
		Timeout:   timeout,
	}
	drainer, err := NewDrainer(DrainerConfig{
		Queue:       queue,
		Sender:      sender,
		MaxAttempts: attempts,
		BaseBackoff: baseBackoff,
		MaxBackoff:  maxBackoff,
	})
	if err != nil {
		_ = queue.Close()
		return writeDrainCLIError(stderr, ctx, err)
	}
	report, drainErr := drainer.Drain(ctx, maxItems)
	closeErr := queue.Close()
	if drainErr != nil {
		return writeDrainCLIError(stderr, ctx, drainErr)
	}
	if closeErr != nil {
		return writeQueueCLIError(stderr, closeErr)
	}
	_ = json.NewEncoder(stdout).Encode(struct {
		Accepted   int   `json:"accepted"`
		Duplicates int   `json:"duplicates"`
		Attempts   int   `json:"attempts"`
		Pending    int64 `json:"pending"`
	}{
		Accepted:   report.Accepted,
		Duplicates: report.Duplicates,
		Attempts:   report.Attempts,
		Pending:    report.Pending,
	})
	return 0
}

func writeQueueCLIError(stderr io.Writer, err error) int {
	code := "queue_persistence_failed"
	exitCode := 1
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = "timeout"
	case errors.Is(err, context.Canceled):
		code = "canceled"
	case errors.Is(err, uploadqueue.ErrQueueBlocked):
		code = "queue_blocked"
	case errors.Is(err, uploadqueue.ErrInvalidOptions):
		code = "invalid_arguments"
		exitCode = 2
	case errors.Is(err, uploadqueue.ErrInvalidBatch):
		code = "invalid_batch"
		exitCode = 2
	case errors.Is(err, uploadqueue.ErrIdentityConflict):
		code = "identity_conflict"
	}
	return writeCLIError(stderr, code, exitCode)
}

func writeDrainCLIError(stderr io.Writer, ctx context.Context, err error) int {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return writeCLIError(stderr, "timeout", 1)
	}
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return writeCLIError(stderr, "canceled", 1)
	}
	var protocolError *protocol.Error
	if errors.As(err, &protocolError) {
		return writeCLIError(stderr, protocolError.Code, 1)
	}
	return writeCLIError(stderr, ErrorCode(err), 1)
}
