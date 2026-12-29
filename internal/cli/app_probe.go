package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"

	"mysql-load-monitor/internal/appprobe"
)

func runAppProbe(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon app-probe", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var configPath string
	var outputPath string
	samples := 1
	flags.StringVar(&configPath, "config", "", "local application probe binding JSON")
	flags.IntVar(&samples, "samples", samples, "attempt count; 0 runs until cancelled")
	flags.StringVar(&outputPath, "output", "", "safe summary output file")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || configPath == "" || samples < 0 {
		return writeError(stderr, "invalid_arguments", 2)
	}
	config, err := appprobe.LoadConfigFile(configPath)
	if err != nil {
		return writeError(stderr, "invalid_config", 2)
	}

	var outputFile *os.File
	if outputPath != "" {
		outputFile, err = os.OpenFile(outputPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return writeError(stderr, "output_failed", 1)
		}
		defer func() {
			if outputFile != nil {
				_ = outputFile.Close()
			}
		}()
	}
	emit := func(snapshot appprobe.Snapshot) error {
		if err := encodeAppProbeSnapshot(stdout, snapshot); err != nil {
			return err
		}
		if outputFile != nil {
			if err := encodeAppProbeSnapshot(outputFile, snapshot); err != nil {
				return err
			}
		}
		return nil
	}
	err = appprobe.Run(
		context.Background(),
		config,
		appprobe.Options{
			Clock:      deps.AppProbeClock,
			HTTPClient: deps.AppProbeHTTPClient,
			Samples:    samples,
		},
		emit,
	)
	switch {
	case err == nil:
		if outputFile != nil {
			if err := outputFile.Close(); err != nil {
				return writeError(stderr, "output_failed", 1)
			}
			outputFile = nil
		}
		return 0
	case errors.Is(err, appprobe.ErrInvalidConfig):
		return writeError(stderr, "invalid_config", 2)
	case errors.Is(err, appprobe.ErrInvalidOptions):
		return writeError(stderr, "invalid_arguments", 2)
	default:
		return writeError(stderr, "probe_failed", 1)
	}
}

func encodeAppProbeSnapshot(writer io.Writer, snapshot appprobe.Snapshot) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(snapshot)
}
