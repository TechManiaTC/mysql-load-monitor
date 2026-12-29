package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

func runReplayBaseline(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay baseline", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "baseline replay record input file")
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

	value, err := record.ReadBaselineFile(inputPath)
	if err != nil {
		return writeBaselineReplayError(stderr, err)
	}
	report, err := replay.ReplayBaseline(value)
	if err != nil {
		return writeBaselineReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeBaselineReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedBaselineSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrBaselineRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}
