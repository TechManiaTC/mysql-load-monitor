package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mysql-load-monitor/internal/budget"
	"mysql-load-monitor/internal/record"
)

func runReplayBudget(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay budget", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "budget replay record input file")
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

	value, err := record.ReadBudgetReplayFile(inputPath)
	if err != nil {
		return writeBudgetReplayError(stderr, err)
	}
	report, err := budget.Replay(value)
	if err != nil {
		return writeBudgetReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeBudgetReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedBudgetSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrBudgetRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}
