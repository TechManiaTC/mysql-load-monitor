package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

func runCaptureAttribution(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capture attribution", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var instanceID, dsn, outputPath, captureGeneration string
	var pid int
	interval := time.Second
	samples := 2
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.IntVar(&pid, "pid", 0, "target mysqld PID")
	flags.StringVar(&dsn, "dsn", "", "MySQL DSN")
	flags.StringVar(&outputPath, "output", "", "attribution record output file")
	flags.DurationVar(&interval, "interval", interval, "sample interval")
	flags.IntVar(&samples, "samples", samples, "sample count")
	flags.StringVar(&captureGeneration, "capture-generation", "", "capture generation ID")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeAttributionError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || instanceID == "" || pid <= 0 || interval <= 0 || samples <= 0 {
		return writeAttributionError(stderr, "invalid_arguments", 2)
	}

	activityReader := deps.AttributionActivityReader
	var closeDB func() error
	if activityReader == nil {
		if dsn == "" {
			dsn = getenv("LOADMON_MYSQL_DSN")
		}
		if dsn == "" {
			return writeAttributionError(stderr, "missing_dsn", 2)
		}
		db, err := mysqlro.Open(dsn)
		if err != nil {
			return writeAttributionFailure(stderr, err)
		}
		closeDB = db.Close
		activityReader = mysqlro.NewActivityReader(db)
	}
	if closeDB != nil {
		defer closeDB()
	}

	value, err := capture.CaptureAttribution(
		context.Background(),
		deps.AttributionThreadReader,
		activityReader,
		deps.AttributionClock,
		capture.AttributionOptions{
			InstanceID:        instanceID,
			PID:               pid,
			CaptureGeneration: captureGeneration,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidAttributionOptions) {
			return writeAttributionError(stderr, "invalid_arguments", 2)
		}
		if errors.Is(err, linuxproc.ErrUnsupportedPlatform) {
			return writeAttributionError(stderr, "unsupported_platform", 1)
		}
		return writeAttributionFailure(stderr, err)
	}
	if outputPath != "" {
		if err := record.WriteAttributionFile(outputPath, value); err != nil {
			return writeAttributionError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeAttribution(stdout, value); err != nil {
		return writeAttributionError(stderr, "output_failed", 1)
	}
	return 0
}

func runReplayAttribution(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay attribution", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "attribution record input file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeAttributionError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || inputPath == "" {
		return writeAttributionError(stderr, "invalid_arguments", 2)
	}

	value, err := record.ReadAttributionFile(inputPath)
	if err != nil {
		return writeAttributionReplayError(stderr, err)
	}
	report, err := replay.ReplayAttribution(value)
	if err != nil {
		return writeAttributionReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeAttributionReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedAttributionSchemaVersion):
		return writeAttributionError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrAttributionRuleVersionMismatch):
		return writeAttributionError(stderr, "rule_version_mismatch", 1)
	default:
		return writeAttributionError(stderr, "invalid_record", 1)
	}
}

func writeAttributionFailure(stderr io.Writer, err error) int {
	code := publicErrorCode(err)
	exitCode := 1
	switch code {
	case "invalid_dsn", "missing_dsn", "invalid_arguments":
		exitCode = 2
	}
	return writeAttributionError(stderr, code, exitCode)
}

func writeAttributionError(stderr io.Writer, code string, exitCode int) int {
	_ = json.NewEncoder(stderr).Encode(errorDocument{
		SchemaVersion: model.AttributionSchemaVersion,
		Error:         code,
	})
	return exitCode
}
