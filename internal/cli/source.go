package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

func runCaptureSource(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capture source", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var dsn string
	var database string
	var instanceID string
	var outputPath string
	var captureGeneration string
	interval := time.Second
	samples := 2
	timeout := 30 * time.Second
	flags.StringVar(&dsn, "dsn", "", "MySQL DSN")
	flags.StringVar(&database, "database", "", "target database")
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.StringVar(&outputPath, "output", "", "source record output file")
	flags.StringVar(&captureGeneration, "capture-generation", "", "capture generation ID")
	flags.DurationVar(&interval, "interval", interval, "sample interval")
	flags.IntVar(&samples, "samples", samples, "sample count")
	flags.DurationVar(&timeout, "timeout", timeout, "capture timeout")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeSourceError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		instanceID == "" ||
		interval <= 0 ||
		samples <= 0 ||
		timeout <= 0 {
		return writeSourceError(stderr, "invalid_arguments", 2)
	}
	if dsn == "" {
		dsn = getenv("LOADMON_MYSQL_DSN")
	}
	if dsn == "" {
		return writeSourceError(stderr, "missing_dsn", 2)
	}
	if database == "" {
		var err error
		database, err = deps.TargetDatabaseFromDSN(dsn)
		if err != nil {
			return writeSourceFailure(stderr, err)
		}
	}
	if database == "" {
		return writeSourceError(stderr, "missing_target_database", 2)
	}

	reader := deps.SourceReader
	ownsReader := false
	if deps.NewSourceReader != nil {
		reader = deps.NewSourceReader(dsn)
		ownsReader = true
	}
	if ownsReader {
		if closer, ok := reader.(interface{ Close() error }); ok {
			defer func() { _ = closer.Close() }()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	value, err := capture.CaptureSource(
		ctx,
		reader,
		deps.SourceClock,
		capture.SourceOptions{
			InstanceID:        instanceID,
			TargetDatabase:    database,
			CaptureGeneration: captureGeneration,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidSourceOptions) {
			return writeSourceError(stderr, "invalid_arguments", 2)
		}
		var toolErr *mysqlro.Error
		if errors.As(err, &toolErr) {
			return writeSourceFailure(stderr, err)
		}
		if errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, context.Canceled) {
			return writeSourceError(stderr, "timeout", 1)
		}
		return writeSourceError(stderr, "capture_failed", 1)
	}
	if outputPath != "" {
		if err := record.WriteSourceFile(outputPath, value); err != nil {
			return writeSourceError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeSource(stdout, value); err != nil {
		return writeSourceError(stderr, "output_failed", 1)
	}
	return 0
}

func runReplaySource(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay source", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "source record input file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeSourceError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || inputPath == "" {
		return writeSourceError(stderr, "invalid_arguments", 2)
	}

	value, err := record.ReadSourceFile(inputPath)
	if err != nil {
		return writeSourceReplayError(stderr, err)
	}
	report, err := replay.ReplaySource(value)
	if err != nil {
		return writeSourceReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeSourceReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedSourceSchemaVersion):
		return writeSourceError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrSourceRuleVersionMismatch):
		return writeSourceError(stderr, "rule_version_mismatch", 1)
	default:
		return writeSourceError(stderr, "invalid_record", 1)
	}
}

func writeSourceFailure(stderr io.Writer, err error) int {
	code := publicErrorCode(err)
	exitCode := 1
	switch code {
	case "invalid_dsn", "missing_dsn", "missing_target_database", "invalid_arguments":
		exitCode = 2
	}
	return writeSourceError(stderr, code, exitCode)
}

func writeSourceError(stderr io.Writer, code string, exitCode int) int {
	_ = json.NewEncoder(stderr).Encode(errorDocument{
		SchemaVersion: model.SourceSchemaVersion,
		Error:         code,
	})
	return exitCode
}
