package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"mysql-load-monitor/internal/capture"
	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
	diagnosisreport "mysql-load-monitor/internal/report"
)

type diagnosisErrorDocument struct {
	SchemaVersion    string `json:"schema_version"`
	Error            string `json:"error"`
	CaptureStream    string `json:"capture_stream,omitempty"`
	FailureClass     string `json:"failure_class,omitempty"`
	MySQLErrorNumber uint16 `json:"mysql_errno,omitempty"`
}

func runDiagnose(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	deps Dependencies,
) int {
	flags := flag.NewFlagSet("loadmon diagnose", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	var instanceID string
	var dsn string
	var database string
	var outputPath string
	var inputPath string
	var reportPath string
	var pid int
	interval := time.Second
	samples := 2
	timeout := 30 * time.Second
	flags.StringVar(&instanceID, "instance-id", "", "pseudonymous instance ID")
	flags.IntVar(&pid, "pid", 0, "target mysqld PID")
	flags.StringVar(&dsn, "dsn", "", "MySQL DSN")
	flags.StringVar(&database, "database", "", "target database")
	flags.DurationVar(&interval, "interval", interval, "sample interval")
	flags.IntVar(&samples, "samples", samples, "sample count")
	flags.DurationVar(&timeout, "timeout", timeout, "capture timeout")
	flags.StringVar(&outputPath, "output", "", "frozen report output file")
	flags.StringVar(&inputPath, "input", "", "diagnosis replay record input file")
	flags.StringVar(&reportPath, "report", "", "frozen diagnosis report input file")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 {
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}

	visited := make(map[string]bool)
	flags.Visit(func(value *flag.Flag) {
		visited[value.Name] = true
	})
	liveMode := false
	for _, name := range []string{
		"instance-id",
		"pid",
		"dsn",
		"database",
		"interval",
		"samples",
		"timeout",
	} {
		if visited[name] {
			liveMode = true
			break
		}
	}
	inputMode := visited["input"]
	reportMode := visited["report"]
	modeCount := 0
	if liveMode {
		modeCount++
	}
	if inputMode {
		modeCount++
	}
	if reportMode {
		modeCount++
	}
	if modeCount != 1 ||
		(inputMode && inputPath == "") ||
		(reportMode && reportPath == "") {
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}

	if inputMode {
		return runDiagnoseInput(
			inputPath,
			outputPath,
			stdout,
			stderr,
		)
	}
	if reportMode {
		return runDiagnoseReport(reportPath, outputPath, stdout, stderr)
	}

	if instanceID == "" ||
		pid <= 0 ||
		interval <= 0 ||
		samples <= 0 ||
		timeout <= 0 ||
		!record.ValidIdentifier(instanceID) {
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}
	if dsn == "" {
		dsn = getenv("LOADMON_MYSQL_DSN")
	}
	if dsn == "" {
		return writeDiagnosisCLIError(stderr, "missing_dsn", 2)
	}
	if database == "" {
		var err error
		database, err = deps.TargetDatabaseFromDSN(dsn)
		if err != nil {
			return writeDiagnoseFailure(stderr, err)
		}
	}
	if database == "" {
		return writeDiagnosisCLIError(stderr, "missing_target_database", 2)
	}
	if !record.ValidIdentifier(database) {
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}

	value, err := captureLiveDiagnosis(
		dsn,
		instanceID,
		database,
		pid,
		interval,
		samples,
		timeout,
		deps,
	)
	if err != nil {
		return writeDiagnoseCaptureError(stderr, err)
	}
	frozen, err := diagnosisreport.Build(value, model.ReportModeLive)
	if err != nil {
		return writeDiagnoseCaptureError(stderr, err)
	}
	return writeDiagnosisReport(stdout, stderr, outputPath, frozen)
}

func runDiagnoseInput(
	inputPath string,
	outputPath string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	value, err := record.ReadDiagnosisFile(inputPath)
	if err != nil {
		return writeDiagnoseInputError(stderr, err)
	}
	frozen, err := diagnosisreport.Build(
		value,
		model.ReportModeHistorical,
	)
	if err != nil {
		return writeDiagnoseInputError(stderr, err)
	}
	return writeDiagnosisReport(stdout, stderr, outputPath, frozen)
}

func runDiagnoseReport(
	reportPath string,
	outputPath string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	frozen, err := record.ReadReportFile(reportPath)
	if err != nil {
		return writeDiagnoseFrozenReportError(stderr, err)
	}
	return writeDiagnosisReport(stdout, stderr, outputPath, frozen)
}

func captureLiveDiagnosis(
	dsn string,
	instanceID string,
	database string,
	pid int,
	interval time.Duration,
	samples int,
	timeout time.Duration,
	deps Dependencies,
) (model.DiagnosisReplayRecord, error) {
	var closers []io.Closer
	defer func() {
		for index := len(closers) - 1; index >= 0; index-- {
			_ = closers[index].Close()
		}
	}()

	digestReader, sourceReader, activityReader, signalReader, err :=
		resolveLiveDiagnosisReaders(dsn, deps, &closers)
	if err != nil {
		return model.DiagnosisReplayRecord{}, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	generation := fmt.Sprintf(
		"capture-%d",
		deps.Clock().UTC().UnixNano(),
	)
	return capture.CaptureDiagnosis(
		ctx,
		capture.DiagnosisReaders{
			CPU:                 deps.CPUReader,
			Digest:              digestReader,
			Source:              sourceReader,
			AttributionThreads:  deps.AttributionThreadReader,
			AttributionActivity: activityReader,
			Signal:              signalReader,
		},
		capture.DiagnosisClocks{
			CPU:         deps.CPUClock,
			Digest:      deps.DigestClock,
			Source:      deps.SourceClock,
			Attribution: deps.AttributionClock,
			Signal:      deps.SignalClock,
		},
		capture.DiagnosisOptions{
			InstanceID:        instanceID,
			PID:               pid,
			TargetDatabase:    database,
			CaptureGeneration: generation,
			SampleInterval:    interval,
			Samples:           samples,
		},
	)
}

func resolveLiveDiagnosisReaders(
	dsn string,
	deps Dependencies,
	closers *[]io.Closer,
) (
	capture.DigestReader,
	capture.SourceReader,
	capture.ActivityReader,
	capture.SignalReader,
	error,
) {
	digest := deps.DigestReader
	source := deps.SourceReader
	activity := deps.AttributionActivityReader
	signal := deps.SignalReader
	if digest != nil && source != nil && activity != nil && signal != nil {
		return digest, source, activity, signal, nil
	}
	sharedDB, err := deps.OpenDB(dsn)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	sharedDB.SetMaxOpenConns(2)
	sharedDB.SetMaxIdleConns(2)
	*closers = append(*closers, sharedDB)
	if digest == nil {
		digest = mysqlro.NewDigestReader(sharedDB)
	}
	if source == nil {
		source = mysqlro.NewSourceReader(sharedDB)
	}
	if activity == nil {
		activity = mysqlro.NewActivityReader(sharedDB)
	}
	if signal == nil {
		signal = mysqlro.NewSignalReader(sharedDB)
	}
	return digest, source, activity, signal, nil
}

func writeDiagnosisReport(
	stdout io.Writer,
	stderr io.Writer,
	outputPath string,
	value model.DiagnosisReport,
) int {
	if outputPath != "" {
		if err := record.WriteReportFile(outputPath, value); err != nil {
			return writeDiagnosisCLIError(stderr, "output_failed", 1)
		}
	}
	if err := record.EncodeReport(stdout, value); err != nil {
		return writeDiagnosisCLIError(stderr, "output_failed", 1)
	}
	return 0
}

func writeDiagnoseInputError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedDiagnosisSchemaVersion):
		return writeDiagnosisCLIError(
			stderr,
			"unsupported_schema_version",
			1,
		)
	case errors.Is(err, record.ErrDiagnosisRuleVersionMismatch):
		return writeDiagnosisCLIError(stderr, "rule_version_mismatch", 1)
	default:
		return writeDiagnosisCLIError(stderr, "invalid_record", 1)
	}
}

func writeDiagnoseFrozenReportError(stderr io.Writer, err error) int {
	switch {
	case errors.Is(err, record.ErrUnsupportedReportSchemaVersion):
		return writeDiagnosisCLIError(
			stderr,
			"unsupported_schema_version",
			1,
		)
	case errors.Is(err, record.ErrReportRuleVersionMismatch):
		return writeDiagnosisCLIError(stderr, "rule_version_mismatch", 1)
	default:
		return writeDiagnosisCLIError(stderr, "invalid_report", 1)
	}
}

func writeDiagnoseCaptureError(stderr io.Writer, err error) int {
	if errors.Is(err, capture.ErrInvalidDiagnosisOptions) ||
		errors.Is(err, capture.ErrInvalidCPUOptions) ||
		errors.Is(err, capture.ErrInvalidDigestOptions) ||
		errors.Is(err, capture.ErrInvalidSourceOptions) ||
		errors.Is(err, capture.ErrInvalidAttributionOptions) ||
		errors.Is(err, capture.ErrInvalidSignalOptions) {
		return writeDiagnosisCLIError(stderr, "invalid_arguments", 2)
	}
	if errors.Is(err, linuxproc.ErrUnsupportedPlatform) {
		return writeDiagnosisDocument(
			stderr,
			"unsupported_platform",
			1,
			err,
		)
	}
	var toolErr *mysqlro.Error
	if errors.As(err, &toolErr) {
		return writeDiagnoseFailure(stderr, err)
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) {
		return writeDiagnosisDocument(stderr, "timeout", 1, err)
	}
	return writeDiagnosisDocument(stderr, "capture_failed", 1, err)
}

func writeDiagnoseFailure(stderr io.Writer, err error) int {
	code := publicErrorCode(err)
	exitCode := 1
	switch code {
	case "invalid_dsn",
		"missing_dsn",
		"missing_target_database",
		"invalid_arguments":
		exitCode = 2
	}
	return writeDiagnosisDocument(stderr, code, exitCode, err)
}

func writeDiagnosisCLIError(
	stderr io.Writer,
	code string,
	exitCode int,
) int {
	return writeDiagnosisDocument(stderr, code, exitCode, nil)
}

func writeDiagnosisDocument(
	stderr io.Writer,
	code string,
	exitCode int,
	err error,
) int {
	document := diagnosisErrorDocument{
		SchemaVersion: model.ReportSchemaVersion,
		Error:         code,
	}
	if err != nil {
		document.CaptureStream = capture.FailureStream(err)
		var toolErr *mysqlro.Error
		if errors.As(err, &toolErr) {
			failureClass := safeDiagnosisFailureClass(toolErr.FailureClass)
			if failureClass == "" && code == "probe_failed" {
				failureClass = mysqlro.FailureClassUnclassified
			}
			document.FailureClass = string(failureClass)
			document.MySQLErrorNumber = diagnosisMySQLErrorNumber(
				failureClass,
				toolErr.MySQLErrorNumber,
			)
		}
	}
	_ = json.NewEncoder(stderr).Encode(document)
	return exitCode
}

func safeDiagnosisFailureClass(
	value mysqlro.FailureClass,
) mysqlro.FailureClass {
	switch value {
	case mysqlro.FailureClassMySQL,
		mysqlro.FailureClassTimeout,
		mysqlro.FailureClassConnection,
		mysqlro.FailureClassPermissionDenied,
		mysqlro.FailureClassAuthentication,
		mysqlro.FailureClassUnclassified:
		return value
	default:
		return ""
	}
}

func diagnosisMySQLErrorNumber(
	failureClass mysqlro.FailureClass,
	number uint16,
) uint16 {
	switch failureClass {
	case mysqlro.FailureClassMySQL,
		mysqlro.FailureClassPermissionDenied,
		mysqlro.FailureClassAuthentication:
		return number
	default:
		return 0
	}
}
