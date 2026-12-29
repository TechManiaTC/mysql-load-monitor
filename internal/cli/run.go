package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/capability"
	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	"mysql-load-monitor/internal/replay"
)

const usageText = `Usage:
  loadmon capability --instance-id ID [--dsn DSN] [--database DB] [--timeout DURATION]
  loadmon capture cpu --instance-id ID --pid PID [--output FILE] [--interval DURATION] [--samples N] [--capture-generation ID]
  loadmon capture digest --instance-id ID [--dsn DSN] [--database DB] [--output FILE] [--interval DURATION] [--samples N] [--capture-generation ID] [--timeout DURATION]
  loadmon capture source --instance-id ID [--dsn DSN] [--database DB] [--output FILE] [--interval DURATION] [--samples N] [--capture-generation ID] [--timeout DURATION]
  loadmon capture attribution --instance-id ID --pid PID [--dsn DSN] [--output FILE] [--interval DURATION] [--samples N] [--capture-generation ID]
  loadmon capture signal --instance-id ID [--dsn DSN] [--output FILE] [--interval DURATION] [--samples N] [--capture-generation ID]
  loadmon replay cpu --input FILE
  loadmon replay digest --input FILE
  loadmon replay source --input FILE
  loadmon replay attribution --input FILE
  loadmon replay signal --input FILE
  loadmon replay baseline --input FILE
  loadmon replay budget --input FILE
  loadmon replay ranking --input FILE
  loadmon replay diagnosis --input FILE
  loadmon diagnose --instance-id ID --pid PID [--dsn DSN] [--database DB] [--interval DURATION] [--samples N] [--timeout DURATION] [--output FILE]
  loadmon diagnose --input FILE [--output FILE]
  loadmon diagnose --report FILE [--output FILE]
  loadmon measure overhead --input FILE [--output FILE]
  loadmon measure overhead --live --confirm-isolated --evidence-dir DIR --truth-dir DIR --instance-id ID --experiment-id ID [--agent-binary FILE --agent-config FILE --application-pid PID --collection-scope full|database_core --reduced-scope database_core] [flags]
  loadmon measure audit --input FILE [--output FILE]
  loadmon measure audit --live --confirm-isolated --database DB [scale flags] [--output FILE]
  loadmon measure budget --input FILE [--output FILE]
  loadmon measure budget --live --confirm-isolated --instance-id ID --database DB [--pressure-template-bytes 0|4096] [flags] [--output FILE]
  loadmon measure security [--output FILE]
  loadmon app-probe --config FILE [--samples N] [--output FILE]

DSN defaults to LOADMON_MYSQL_DSN; prefer the environment variable to keep credentials out of process listings.
The target database defaults to the database in the DSN and must be provided explicitly when the DSN omits it.
capture cpu reads /proc only, never queries MySQL, and emits a versioned record (also written when --output is set).
capture digest reads fixed performance_schema digest batches into a versioned record; replay digest recomputes
template completion rates, timing, rows, and gap clues entirely offline without contacting MySQL.
capture source reads fixed current/history statement batches into a versioned safe source-sample record;
replay source groups observed executions by HTTP method/route template, task name, and unknown source without
changing template completion totals or estimating calls from samples.
The default interval is 1s for cpu, digest, source, and attribution and 5s for signal; the default sample count is 2.
capture attribution reads Linux thread counters and a fixed batch of MySQL activity snapshots. capture signal runs
one fixed read-only MySQL batch per sample and emits a versioned lock/connection signal record. replay cpu,
replay digest, replay attribution, and replay signal recompute the record without contacting Linux or MySQL.
replay cpu reports cores, capacity confidence, and missing reasons; replay digest recomputes template completion
rates, timing, rows, and gap clues; replay attribution reports sustained, background, collection, and unattributed
CPU with quality flags; replay baseline recomputes healthy baselines, observations, merged events, recoveries,
short peaks, retention scenes, and sampling-tier comparable windows entirely offline.
replay budget replays a versioned collection budget trace entirely offline, reporting sampling tiers,
timeout/skip accounting, degradation stages, evidence limits, and confidence caps.
replay ranking separates current consumption from new workload candidates, preserves per-dimension shares,
top-three tie boundaries, and unknown evidence without contacting MySQL or Linux.
replay diagnosis combines baseline events, signal evidence, workload ranking, source summaries, and monotonic
windows into pressure-source, affected-party, amplifier, and unknown roles with separate facts, inferences,
counterevidence, and missing evidence.
diagnose emits one versioned frozen diagnosis report. Live mode runs the existing fixed read-only CPU,
digest, source, attribution, and signal batches, then passes the same combined record through the report entry
used by --input. --input recomputes historical conclusions offline; --report reopens a frozen report without
querying MySQL or Linux and preserves its recorded mode.
app-probe reads an explicit local JSON binding and reports only a safe capability summary. Disabled config performs
no HTTP request. Enabled config uses a fixed verified-HTTPS private endpoint, a read-only credential reference,
an explicit application-to-pool-to-database mapping, and a serial 10s scrape schedule with 2s timeout and bounded
exponential backoff. Raw responses, arbitrary labels, endpoint addresses, and credentials are never emitted.
Capture monotonic_ns values use a host-wide monotonic clock shared across processes on the same boot; UTC
timestamps are display-only and may jump. Records from an older process-relative zero origin must not be
combined across capture streams.
`

type Dependencies struct {
	TargetDatabaseFromDSN     func(string) (string, error)
	NewCollector              func(string) capability.Collector
	Clock                     func() time.Time
	CPUReader                 capture.CPUReader
	CPUClock                  capture.Clock
	DigestReader              capture.DigestReader
	DigestClock               capture.Clock
	NewDigestReader           func(string) capture.DigestReader
	SourceReader              capture.SourceReader
	SourceClock               capture.Clock
	NewSourceReader           func(string) capture.SourceReader
	OpenDB                    func(string) (*sql.DB, error)
	AttributionThreadReader   capture.ThreadReader
	AttributionActivityReader capture.ActivityReader
	AttributionClock          capture.Clock
	SignalReader              capture.SignalReader
	SignalClock               capture.Clock
	NewSignalReader           func(string) (capture.SignalReader, io.Closer, error)
	AppProbeClock             capture.Clock
	AppProbeHTTPClient        *http.Client
}

type errorDocument struct {
	SchemaVersion string `json:"schema_version"`
	Error         string `json:"error"`
}

func Run(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	deps = withDefaults(deps)
	if getenv == nil {
		getenv = os.Getenv
	}
	if len(args) == 0 {
		return writeError(stderr, "invalid_arguments", 2)
	}
	if args[0] == "-h" || args[0] == "--help" {
		_, _ = io.WriteString(stdout, usageText)
		return 0
	}
	switch args[0] {
	case "capability":
		return runCapability(args[1:], getenv, stdout, stderr, deps)
	case "capture":
		if len(args) < 2 {
			return writeError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "cpu":
			return runCaptureCPU(args[2:], stdout, stderr, deps)
		case "digest":
			return runCaptureDigest(args[2:], getenv, stdout, stderr, deps)
		case "source":
			return runCaptureSource(args[2:], getenv, stdout, stderr, deps)
		case "attribution":
			return runCaptureAttribution(args[2:], getenv, stdout, stderr, deps)
		case "signal":
			return runCaptureSignal(args[2:], getenv, stdout, stderr, deps)
		default:
			return writeError(stderr, "invalid_arguments", 2)
		}
	case "replay":
		if len(args) < 2 {
			return writeError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "cpu":
			return runReplayCPU(args[2:], stdout, stderr, deps)
		case "digest":
			return runReplayDigest(args[2:], stdout, stderr, deps)
		case "source":
			return runReplaySource(args[2:], stdout, stderr, deps)
		case "attribution":
			return runReplayAttribution(args[2:], stdout, stderr, deps)
		case "signal":
			return runReplaySignal(args[2:], stdout, stderr, deps)
		case "baseline":
			return runReplayBaseline(args[2:], stdout, stderr, deps)
		case "budget":
			return runReplayBudget(args[2:], stdout, stderr, deps)
		case "ranking":
			return runReplayRanking(args[2:], stdout, stderr, deps)
		case "diagnosis":
			return runReplayDiagnosis(args[2:], stdout, stderr, deps)
		default:
			return writeError(stderr, "invalid_arguments", 2)
		}
	case "diagnose":
		return runDiagnose(args[1:], getenv, stdout, stderr, deps)
	case "measure":
		return runMeasure(args[1:], getenv, stdout, stderr, deps)
	case "app-probe":
		return runAppProbe(args[1:], stdout, stderr, deps)
	default:
		return writeError(stderr, "invalid_arguments", 2)
	}
}

func withDefaults(deps Dependencies) Dependencies {
	if deps.TargetDatabaseFromDSN == nil {
		deps.TargetDatabaseFromDSN = mysqlro.TargetDatabaseFromDSN
	}
	if deps.NewCollector == nil {
		deps.NewCollector = func(dsn string) capability.Collector {
			return mysqlro.NewCollector(dsn)
		}
	}
	if deps.Clock == nil {
		deps.Clock = time.Now
	}
	if deps.CPUReader == nil {
		deps.CPUReader = linuxproc.NewCPUReader()
	}
	systemClock := capture.NewSystemClock()
	if deps.CPUClock == nil {
		deps.CPUClock = systemClock
	}
	if deps.DigestClock == nil {
		deps.DigestClock = systemClock
	}
	if deps.DigestReader == nil && deps.NewDigestReader == nil {
		deps.NewDigestReader = func(dsn string) capture.DigestReader {
			return mysqlro.NewDigestCollector(dsn)
		}
	}
	if deps.SourceClock == nil {
		deps.SourceClock = systemClock
	}
	if deps.SourceReader == nil && deps.NewSourceReader == nil {
		deps.NewSourceReader = func(dsn string) capture.SourceReader {
			return mysqlro.NewSourceCollector(dsn)
		}
	}
	if deps.AttributionThreadReader == nil {
		deps.AttributionThreadReader = linuxproc.NewThreadReader()
	}
	if deps.AttributionClock == nil {
		deps.AttributionClock = systemClock
	}
	if deps.SignalClock == nil {
		deps.SignalClock = systemClock
	}
	if deps.AppProbeClock == nil {
		deps.AppProbeClock = systemClock
	}
	if deps.NewSignalReader == nil {
		deps.NewSignalReader = func(dsn string) (capture.SignalReader, io.Closer, error) {
			collector, err := mysqlro.NewSignalCollector(dsn)
			if err != nil {
				return nil, nil, err
			}
			return collector, collector, nil
		}
	}
	if deps.OpenDB == nil {
		deps.OpenDB = mysqlro.Open
	}
	return deps
}

func runCaptureCPU(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capture cpu", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var instanceID string
	var outputPath string
	var captureGeneration string
	var pid int
	interval := time.Second
	samples := 2
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.IntVar(&pid, "pid", 0, "target mysqld PID")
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
	if flags.NArg() != 0 || instanceID == "" || pid <= 0 || interval <= 0 || samples <= 0 {
		return writeError(stderr, "invalid_arguments", 2)
	}

	value, err := capture.CaptureCPU(
		context.Background(),
		deps.CPUReader,
		deps.CPUClock,
		capture.CPUOptions{
			InstanceID:        instanceID,
			PID:               pid,
			CaptureGeneration: captureGeneration,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidCPUOptions) {
			return writeError(stderr, "invalid_arguments", 2)
		}
		if errors.Is(err, linuxproc.ErrUnsupportedPlatform) {
			return writeError(stderr, "unsupported_platform", 1)
		}
		return writeError(stderr, "capture_failed", 1)
	}
	if outputPath != "" {
		if err := record.WriteCPUFile(outputPath, value); err != nil {
			return writeError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeCPU(stdout, value); err != nil {
		return writeError(stderr, "output_failed", 1)
	}
	return 0
}

func runReplayCPU(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay cpu", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "CPU record input file")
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

	value, err := record.ReadCPUFile(inputPath)
	if err != nil {
		return writeCPUReplayError(stderr, err)
	}
	report, err := replay.ReplayCPU(value)
	if err != nil {
		return writeCPUReplayError(stderr, err)
	}

	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func runCaptureDigest(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capture digest", flag.ContinueOnError)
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
	flags.StringVar(&outputPath, "output", "", "digest record output file")
	flags.StringVar(&captureGeneration, "capture-generation", "", "capture generation ID")
	flags.DurationVar(&interval, "interval", interval, "sample interval")
	flags.IntVar(&samples, "samples", samples, "sample count")
	flags.DurationVar(&timeout, "timeout", timeout, "capture timeout")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		instanceID == "" ||
		interval <= 0 ||
		samples <= 0 ||
		timeout <= 0 {
		return writeError(stderr, "invalid_arguments", 2)
	}
	if dsn == "" {
		dsn = getenv("LOADMON_MYSQL_DSN")
	}
	if dsn == "" {
		return writeError(stderr, "missing_dsn", 2)
	}
	if database == "" {
		var err error
		database, err = deps.TargetDatabaseFromDSN(dsn)
		if err != nil {
			return writeFailure(stderr, err)
		}
	}
	if database == "" {
		return writeError(stderr, "missing_target_database", 2)
	}

	reader := deps.DigestReader
	if deps.NewDigestReader != nil {
		reader = deps.NewDigestReader(dsn)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	value, err := capture.CaptureDigest(
		ctx,
		reader,
		deps.DigestClock,
		capture.DigestOptions{
			InstanceID:        instanceID,
			TargetDatabase:    database,
			CaptureGeneration: captureGeneration,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidDigestOptions) {
			return writeError(stderr, "invalid_arguments", 2)
		}
		var toolErr *mysqlro.Error
		if errors.As(err, &toolErr) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, context.Canceled) {
			return writeFailure(stderr, err)
		}
		return writeError(stderr, "capture_failed", 1)
	}
	if outputPath != "" {
		if err := record.WriteDigestFile(outputPath, value); err != nil {
			return writeError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeDigest(stdout, value); err != nil {
		return writeError(stderr, "output_failed", 1)
	}
	return 0
}

func runReplayDigest(
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	_ Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon replay digest", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var inputPath string
	flags.StringVar(&inputPath, "input", "", "digest record input file")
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
	value, err := record.ReadDigestFile(inputPath)
	if err != nil {
		return writeDigestReplayError(stderr, err)
	}
	report, err := replay.ReplayDigest(value)
	if err != nil {
		return writeDigestReplayError(stderr, err)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeDigestReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedDigestSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrDigestRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}

func writeCPUReplayError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedSchemaVersion):
		return writeError(stderr, "unsupported_schema_version", 1)
	case errors.Is(err, record.ErrRuleVersionMismatch):
		return writeError(stderr, "rule_version_mismatch", 1)
	default:
		return writeError(stderr, "invalid_record", 1)
	}
}

func runCapability(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon capability", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var dsn string
	var database string
	var instanceID string
	timeout := 10 * time.Second
	flags.StringVar(&dsn, "dsn", "", "MySQL DSN")
	flags.StringVar(&database, "database", "", "target database")
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.DurationVar(&timeout, "timeout", timeout, "probe timeout")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || timeout <= 0 || strings.TrimSpace(instanceID) == "" {
		return writeError(stderr, "invalid_arguments", 2)
	}
	if dsn == "" {
		dsn = getenv("LOADMON_MYSQL_DSN")
	}
	if dsn == "" {
		return writeError(stderr, "missing_dsn", 2)
	}

	if database == "" {
		var err error
		database, err = deps.TargetDatabaseFromDSN(dsn)
		if err != nil {
			return writeFailure(stderr, err)
		}
	}
	if database == "" {
		return writeError(stderr, "missing_target_database", 2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	report, err := capability.Check(ctx, deps.NewCollector(dsn), model.CapabilityMetadata{
		InstanceID:     instanceID,
		TargetDatabase: database,
		CapturedAt:     deps.Clock(),
	})
	if err != nil {
		return writeFailure(stderr, err)
	}

	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return 1
	}
	return 0
}

func writeFailure(stderr io.Writer, err error) int {
	code := publicErrorCode(err)
	exitCode := 1
	switch code {
	case "invalid_dsn", "missing_dsn", "missing_target_database", "invalid_arguments":
		exitCode = 2
	}
	return writeError(stderr, code, exitCode)
}

func publicErrorCode(err error) string {
	var toolErr *mysqlro.Error
	if errors.As(err, &toolErr) {
		return string(toolErr.Code)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return string(mysqlro.ErrorTimeout)
	}
	return string(mysqlro.ErrorProbeFailed)
}

func writeError(stderr io.Writer, code string, exitCode int) int {
	_ = json.NewEncoder(stderr).Encode(errorDocument{
		SchemaVersion: model.CapabilitySchemaVersion,
		Error:         code,
	})
	return exitCode
}
