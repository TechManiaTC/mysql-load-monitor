package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

func runReplayDiagnosis(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay diagnosis", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "diagnosis replay record input file")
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

	value, err := record.ReadDiagnosisFile(inputPath)
	if err != nil {
		return writeDiagnosisReplayError(stderr, err)
	}
	report, err := replay.ReplayDiagnosis(value)
	if err != nil {
		return writeDiagnosisReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeDiagnosisReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedDiagnosisSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrDiagnosisRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}
