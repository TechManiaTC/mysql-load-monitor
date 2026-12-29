package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

func runCaptureSignal(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capture signal", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var instanceID string
	var dsn string
	var outputPath string
	var captureGeneration string
	interval := 5 * time.Second
	samples := 2
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.StringVar(&dsn, "dsn", "", "MySQL DSN")
	flags.StringVar(&outputPath, "output", "", "record output file")
	flags.DurationVar(&interval, "interval", interval, "sample interval")
	flags.IntVar(&samples, "samples", samples, "sample count")
	flags.StringVar(&captureGeneration, "capture-generation", "", "capture generation ID")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || instanceID == "" || interval <= 0 || samples <= 0 {
		return writeError(stderr, "invalid_arguments", 2)
	}
	if dsn == "" {
		dsn = getenv("LOADMON_MYSQL_DSN")
	}
	if dsn == "" {
		return writeError(stderr, "missing_dsn", 2)
	}

	reader := deps.SignalReader
	var closer io.Closer
	if reader == nil {
		var err error
		reader, closer, err = deps.NewSignalReader(dsn)
		if err != nil {
			return writeFailure(stderr, err)
		}
		if closer != nil {
			defer closer.Close()
		}
	}

	value, err := capture.CaptureSignal(
		context.Background(),
		reader,
		deps.SignalClock,
		capture.SignalOptions{
			InstanceID:        instanceID,
			CaptureGeneration: captureGeneration,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidSignalOptions) {
			return writeError(stderr, "invalid_arguments", 2)
		}
		var toolErr *mysqlro.Error
		if errors.As(err, &toolErr) {
			return writeFailure(stderr, err)
		}
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) {
			return writeError(stderr, "timeout", 1)
		}
		return writeError(stderr, "capture_failed", 1)
	}
	if outputPath != "" {
		if err := record.WriteSignalFile(outputPath, value); err != nil {
			return writeError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeSignal(stdout, value); err != nil {
		return writeError(stderr, "output_failed", 1)
	}
	return 0
}

func runReplaySignal(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay signal", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "signal record input file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || inputPath == "" {
		return writeError(stderr, "invalid_arguments", 2)
	}

	value, err := record.ReadSignalFile(inputPath)
	if err != nil {
		return writeSignalReplayError(stderr, err)
	}
	report, err := replay.ReplaySignal(value)
	if err != nil {
		return writeSignalReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeSignalReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedSignalSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrSignalRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}
