package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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

const usageText = `Usage:
  loadmon-agent run --config FILE
  loadmon-agent measure-overhead --config FILE --confirm-isolated
  loadmon-agent heartbeat --server URL --token TOKEN [--ca-file FILE]
      [--instance-id ID] [--capture-generation ID] [--sequence N]
      [--collected-at RFC3339] [--monotonic-ns N] [--timeout DURATION]
  loadmon-agent queue enqueue --queue FILE --instance-id ID
      --capture-generation ID [--sequence N] [--collected-at RFC3339]
      [--monotonic-ns N] [--class normal|event_summary]
      [--lane live|backfill]
  loadmon-agent queue status --queue FILE
  loadmon-agent drain --queue FILE --server URL --token TOKEN
      [--ca-file FILE] [--timeout DURATION] [--attempts N] [--max-items N]
      [--base-backoff DURATION] [--max-backoff DURATION]
  loadmon-agent queue drain ... (same flags as drain)

run reads non-secret settings from a local JSON file, LOADMON_MYSQL_DSN
from the environment, and the token from LOADMON_AGENT_TOKEN or token_file.
Heartbeat accepts the token from LOADMON_AGENT_TOKEN or --token-file FILE.
`

func Run(
	args []string,
	getenv func(string) string,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
) int {
	return RunContext(context.Background(), args, getenv, stdin, stdout, stderr)
}

func RunContext(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
) int {
	if getenv == nil {
		getenv = os.Getenv
	}
	if stdin == nil {
		stdin = strings.NewReader("")
	}
	if len(args) == 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if args[0] == "-h" || args[0] == "--help" {
		_, _ = io.WriteString(stdout, usageText)
		return 0
	}
	switch args[0] {
	case "run":
		return runResident(ctx, args[1:], getenv, stdout, stderr)
	case "heartbeat":
		return runHeartbeat(ctx, args[1:], getenv, stdout, stderr)
	case "queue":
		return runQueueCommand(ctx, args[1:], getenv, stdout, stderr)
	case "drain":
		return runDrain(ctx, args[1:], getenv, stdout, stderr)
	default:
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
}

func runResident(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	_ = stdout
	flags := flag.NewFlagSet("loadmon-agent run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := ""
	flags.StringVar(&configPath, "config", "", "local JSON configuration file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || configPath == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	config, err := LoadRunConfig(configPath, getenv)
	if err != nil {
		return writeCLIError(stderr, ErrorCode(err), 2)
	}

	systemClock := &systemRunnerClock{clock: capture.NewSystemClock()}
	now, monotonicNS := systemClock.Now()
	if monotonicNS < 0 {
		return writeCLIError(stderr, "monotonic_clock_unavailable", 1)
	}
	collector, err := NewRuntimeCollector(
		config.DSN,
		config.MySQLPID,
		systemClock,
	)
	if err != nil {
		return writeCLIError(stderr, ErrorCode(err), 2)
	}
	queue, err := uploadqueue.Open(uploadqueue.Config{
		Path: config.QueuePath,
		Now: func() time.Time {
			now, _ := systemClock.Now()
			return now
		},
	})
	if err != nil {
		_ = collector.Close()
		return writeQueueCLIError(stderr, err)
	}
	defer func() {
		_ = queue.Close()
	}()
	budget, err := newSchedulerBudget(
		config.InstanceID,
		"resident-budget",
		now,
		monotonicNS,
	)
	if err != nil {
		_ = collector.Close()
		return writeCLIError(stderr, "invalid_budget", 1)
	}
	runner, err := NewRunner(RunnerOptions{
		InstanceID:        config.InstanceID,
		TargetDatabase:    config.TargetDatabase,
		PID:               config.MySQLPID,
		ServerURL:         config.ServerURL,
		Token:             config.Token,
		CAFile:            config.CAFile,
		RequestTimeout:    config.RequestTimeout,
		CollectionTimeout: config.CollectionTimeout,
		ReconnectDelay:    config.ReconnectDelay,
		StatusInterval:    config.StatusInterval,
		Collector:         collector,
		Clock:             systemClock,
		Sleeper:           systemClock,
		Budget:            budget,
		Queue:             queue,
		AppProbe: &AppProbeOptions{
			Config: config.AppProbe,
			Clock:  systemClock,
		},
		Stderr: stderr,
	})
	if err != nil {
		_ = collector.Close()
		return writeCLIError(stderr, "invalid_config", 2)
	}
	if err := runner.Run(ctx); err != nil {
		if ctx.Err() != nil {
			return 0
		}
		return writeCLIError(stderr, safeErrorCode(err), 1)
	}
	return 0
}

func runHeartbeat(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-agent heartbeat", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	serverURL := ""
	token := getenv("LOADMON_AGENT_TOKEN")
	tokenFile := ""
	caFile := ""
	instanceID := ""
	captureGeneration := ""
	collectedAtText := ""
	sequence := int64(1)
	monotonicNS := int64(0)
	timeout := 10 * time.Second

	flags.StringVar(&serverURL, "server", serverURL, "HTTPS server base URL")
	flags.StringVar(&token, "token", token, "agent token")
	flags.StringVar(&tokenFile, "token-file", tokenFile, "file containing the agent token")
	flags.StringVar(&caFile, "ca-file", caFile, "additional CA certificate file")
	flags.StringVar(&instanceID, "instance-id", instanceID, "optional instance identifier check")
	flags.StringVar(&captureGeneration, "capture-generation", captureGeneration, "capture generation identifier")
	flags.Int64Var(&sequence, "sequence", sequence, "batch sequence number")
	flags.StringVar(&collectedAtText, "collected-at", collectedAtText, "collection time in UTC RFC3339")
	flags.Int64Var(&monotonicNS, "monotonic-ns", monotonicNS, "host monotonic clock in nanoseconds")
	flags.DurationVar(&timeout, "timeout", timeout, "request timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || timeout <= 0 || sequence <= 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	monotonicSet := flagWasSet(flags, "monotonic-ns")
	if monotonicSet && monotonicNS < 0 {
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
		return writeCLIError(stderr, "monotonic_clock_unavailable", 1)
	}
	if captureGeneration == "" {
		random := make([]byte, 12)
		if _, err := rand.Read(random); err != nil {
			return writeCLIError(stderr, "entropy_failed", 1)
		}
		captureGeneration = "hb-" + hex.EncodeToString(random)
	}

	ack, err := SendHeartbeat(ctx, HeartbeatConfig{
		ServerURL: serverURL,
		Token:     token,
		CAFile:    caFile,
		Batch: protocol.Batch{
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
		},
		Timeout: timeout,
	})
	if err != nil {
		return writeCLIError(stderr, ErrorCode(err), 1)
	}
	encoded, err := protocol.EncodeAck(ack)
	if err != nil {
		return writeCLIError(stderr, "invalid_response", 1)
	}
	_, _ = stdout.Write(encoded)
	_, _ = stdout.Write([]byte("\n"))
	return 0
}

func flagWasSet(flags *flag.FlagSet, name string) bool {
	found := false
	flags.Visit(func(current *flag.Flag) {
		if current.Name == name {
			found = true
		}
	})
	return found
}

func writeCLIError(stderr io.Writer, code string, exitCode int) int {
	_ = json.NewEncoder(stderr).Encode(map[string]string{"error": code})
	return exitCode
}
