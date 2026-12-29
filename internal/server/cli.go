package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"mysql-load-monitor/internal/notify"
	"mysql-load-monitor/internal/store"
)

const usageText = `Usage:
  loadmon-server migrate --database FILE
  loadmon-server user add --database FILE --username NAME
  loadmon-server credential create --database FILE --instance-id ID --alias NAME --instance-number NUMBER --target-database DB
  loadmon-server credential revoke --database FILE --credential-id ID
  loadmon-server events list --database FILE [--instance-id ID] [--state active|recovered]
  loadmon-server events show --database FILE --event-id ID
  loadmon-server notify status --database FILE
  loadmon-server notify run --database FILE [--limit N]
  loadmon-server tls init --directory DIR [--host HOST ...]
  loadmon-server serve --database FILE [--listen ADDR] [--session-ttl DURATION] [--cookie-secure] [--tls-cert FILE --tls-key FILE] [--maintenance-interval DURATION] [--maintenance-batch-size N] [--notify-interval DURATION] [--notify-timeout DURATION]
  loadmon-server retention status --database FILE
  loadmon-server retention maintain --database FILE [--batch-size N] [--max-batches N] [--checkpoint passive|full|truncate]

The "user add" password is read from LOADMON_NEW_USER_PASSWORD or one line on stdin.
The "credential create" command prints the agent token once; only its hash is stored.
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
	case "migrate":
		return runMigrate(args[1:], stdout, stderr)
	case "user":
		if len(args) < 2 || args[1] != "add" {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		return runUserAdd(args[2:], getenv, stdin, stdout, stderr)
	case "credential":
		if len(args) < 2 {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "create":
			return runCredentialCreate(ctx, args[2:], stdout, stderr)
		case "revoke":
			return runCredentialRevoke(ctx, args[2:], stdout, stderr)
		default:
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
	case "events":
		if len(args) < 2 {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "list":
			return runEventsList(ctx, args[2:], stdout, stderr)
		case "show":
			return runEventsShow(ctx, args[2:], stdout, stderr)
		default:
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
	case "notify":
		if len(args) < 2 {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "status":
			return runNotifyStatus(ctx, args[2:], getenv, stdout, stderr)
		case "run":
			return runNotifyRun(ctx, args[2:], getenv, stdout, stderr)
		default:
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
	case "retention":
		if len(args) < 2 {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		switch args[1] {
		case "status":
			return runRetentionStatus(ctx, args[2:], stdout, stderr)
		case "maintain":
			return runRetentionMaintain(ctx, args[2:], stdout, stderr)
		default:
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
	case "tls":
		if len(args) < 2 || args[1] != "init" {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		return runTLSInit(args[2:], stdout, stderr)
	case "serve":
		return runServe(ctx, args[1:], getenv, stdout, stderr)
	default:
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
}

func runMigrate(args []string, stdout io.Writer, stderr io.Writer) int {
	flags := flag.NewFlagSet("loadmon-server migrate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(databasePath) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	persistentStore, err := store.Open(store.Config{DatabasePath: databasePath})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	if err := persistentStore.Close(); err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, map[string]string{"status": "migrated"})
	return 0
}

func runCredentialCreate(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server credential create", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	var input agentCredentialInput
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&input.InstanceID, "instance-id", "", "instance identifier")
	flags.StringVar(&input.Alias, "alias", "", "instance display alias")
	flags.StringVar(&input.InstanceNumber, "instance-number", "", "instance number")
	flags.StringVar(&input.TargetDatabase, "target-database", "", "target database")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(databasePath) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	srv, err := Open(Config{DatabasePath: databasePath, Now: time.Now})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	created, err := srv.createAgentCredential(ctx, input)
	if err != nil {
		switch {
		case errors.Is(err, errInvalidCredentialRegistration):
			return writeCLIError(stderr, "invalid_arguments", 2)
		case errors.Is(err, errInstanceConflict):
			return writeCLIError(stderr, "instance_conflict", 1)
		case errors.Is(err, errCredentialExists):
			return writeCLIError(stderr, "credential_exists", 1)
		default:
			return writeCLIError(stderr, "storage_failed", 1)
		}
	}
	writeDocument(stdout, struct {
		Status       string `json:"status"`
		CredentialID string `json:"credential_id"`
		InstanceID   string `json:"instance_id"`
		Token        string `json:"token"`
	}{
		Status:       "created",
		CredentialID: created.CredentialID,
		InstanceID:   created.InstanceID,
		Token:        created.Token,
	})
	return 0
}

func runCredentialRevoke(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server credential revoke", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	var credentialID string
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&credentialID, "credential-id", "", "credential identifier")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(databasePath) == "" ||
		strings.TrimSpace(credentialID) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	srv, err := Open(Config{DatabasePath: databasePath, Now: time.Now})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	if _, err := srv.revokeAgentCredential(ctx, credentialID); err != nil {
		switch {
		case errors.Is(err, errInvalidCredentialRegistration):
			return writeCLIError(stderr, "invalid_arguments", 2)
		case errors.Is(err, store.ErrNotFound):
			return writeCLIError(stderr, "credential_not_found", 1)
		default:
			return writeCLIError(stderr, "storage_failed", 1)
		}
	}
	writeDocument(stdout, struct {
		Status       string `json:"status"`
		CredentialID string `json:"credential_id"`
	}{
		Status:       "revoked",
		CredentialID: strings.TrimSpace(credentialID),
	})
	return 0
}

func runUserAdd(
	args []string,
	getenv func(string) string,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server user add", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	var username string
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&username, "username", "", "internal user name")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(username) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	password := getenv("LOADMON_NEW_USER_PASSWORD")
	if password == "" {
		line, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return writeCLIError(stderr, "invalid_arguments", 2)
		}
		password = strings.TrimRight(line, "\r\n")
	}
	if password == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	server, err := Open(Config{DatabasePath: databasePath, Now: time.Now})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer server.Close()
	if err := server.createUser(context.Background(), username, password); err != nil {
		switch {
		case errors.Is(err, errInvalidUsername), errors.Is(err, errInvalidPassword):
			return writeCLIError(stderr, "invalid_arguments", 2)
		case errors.Is(err, errUserExists):
			return writeCLIError(stderr, "user_exists", 1)
		default:
			return writeCLIError(stderr, "storage_failed", 1)
		}
	}
	_ = json.NewEncoder(stdout).Encode(map[string]string{
		"status":   "created",
		"username": strings.TrimSpace(username),
	})
	return 0
}

func runServe(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server serve", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	listenAddress := getenv("LOADMON_LISTEN")
	if listenAddress == "" {
		listenAddress = "127.0.0.1:8080"
	}
	sessionTTL := 8 * time.Hour
	sessionTTLInvalid := false
	if configured := getenv("LOADMON_SESSION_TTL"); configured != "" {
		if parsed, err := time.ParseDuration(configured); err == nil && parsed > 0 {
			sessionTTL = parsed
		} else {
			sessionTTLInvalid = true
		}
	}
	cookieSecure := strings.EqualFold(getenv("LOADMON_COOKIE_SECURE"), "true") ||
		getenv("LOADMON_COOKIE_SECURE") == "1"
	tlsCert := getenv("LOADMON_TLS_CERT")
	tlsKey := getenv("LOADMON_TLS_KEY")
	maintenanceInterval := store.DefaultMaintenanceInterval
	maintenanceBatchSize := store.DefaultMaintenanceBatchSize
	notifyInterval, notifyIntervalValid := notificationDuration(
		getenv,
		"LOADMON_NOTIFY_INTERVAL",
		notify.DefaultInterval,
	)
	notifyTimeout, notifyTimeoutValid := notificationDuration(
		getenv,
		"LOADMON_NOTIFY_TIMEOUT",
		notify.DefaultRequestTimeout,
	)

	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.StringVar(&listenAddress, "listen", listenAddress, "HTTP listen address")
	flags.DurationVar(&sessionTTL, "session-ttl", sessionTTL, "internal session lifetime")
	flags.BoolVar(&cookieSecure, "cookie-secure", cookieSecure, "set Secure on the session cookie")
	flags.StringVar(&tlsCert, "tls-cert", tlsCert, "TLS server certificate file")
	flags.StringVar(&tlsKey, "tls-key", tlsKey, "TLS server private key file")
	flags.DurationVar(&maintenanceInterval, "maintenance-interval", maintenanceInterval, "background retention maintenance interval")
	flags.IntVar(&maintenanceBatchSize, "maintenance-batch-size", maintenanceBatchSize, "rows per maintenance transaction")
	flags.DurationVar(&notifyInterval, "notify-interval", notifyInterval, "background notification interval")
	flags.DurationVar(&notifyTimeout, "notify-timeout", notifyTimeout, "notification provider request timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if sessionTTLInvalid && !flagWasSet(flags, "session-ttl") {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if (!notifyIntervalValid && !flagWasSet(flags, "notify-interval")) ||
		(!notifyTimeoutValid && !flagWasSet(flags, "notify-timeout")) {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(listenAddress) == "" ||
		sessionTTL <= 0 ||
		maintenanceInterval <= 0 ||
		maintenanceBatchSize <= 0 ||
		notifyInterval <= 0 ||
		notifyTimeout <= 0 ||
		(tlsCert == "") != (tlsKey == "") {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	tlsEnabled := tlsCert != ""
	if tlsEnabled {
		if _, err := tls.LoadX509KeyPair(tlsCert, tlsKey); err != nil {
			return writeCLIError(stderr, "tls_config_failed", 1)
		}
	}
	notificationProvider, notificationConfig, err := buildNotificationRuntime(
		getenv,
		notifyInterval,
		notifyTimeout,
	)
	if err != nil {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}

	srv, err := Open(Config{
		DatabasePath:         databasePath,
		SessionTTL:           sessionTTL,
		Now:                  time.Now,
		CookieSecure:         cookieSecure,
		MaintenanceInterval:  maintenanceInterval,
		MaintenanceBatchSize: maintenanceBatchSize,
		NotificationConfig:   notificationConfig,
		NotificationProvider: notificationProvider,
	})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()

	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		return writeCLIError(stderr, "listen_failed", 1)
	}
	httpServer := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	if tlsEnabled {
		httpServer.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	serveErrors := make(chan error, 1)
	go func() {
		if tlsEnabled {
			serveErrors <- httpServer.ServeTLS(listener, tlsCert, tlsKey)
		} else {
			serveErrors <- httpServer.Serve(listener)
		}
	}()

	scheme := "http"
	if tlsEnabled {
		scheme = "https"
	}
	announcement := map[string]string{
		"status":   "listening",
		"listen":   listener.Addr().String(),
		"url":      scheme + "://" + listener.Addr().String(),
		"database": databasePath,
	}
	if err := json.NewEncoder(stdout).Encode(announcement); err != nil {
		_ = httpServer.Close()
		return writeCLIError(stderr, "output_failed", 1)
	}
	maintenanceCtx, cancelMaintenance := context.WithCancel(ctx)
	maintenanceDone := make(chan error, 1)
	go func() {
		maintenanceDone <- srv.store.RunMaintenanceLoop(
			maintenanceCtx,
			store.MaintenanceLoopOptions{
				Interval:  srv.config.MaintenanceInterval,
				BatchSize: srv.config.MaintenanceBatchSize,
				Now:       srv.config.Now,
				Ticker:    srv.config.MaintenanceTicker,
			},
		)
	}()
	notificationCtx, cancelNotifications := context.WithCancel(ctx)
	notificationDone := make(chan error, 1)
	go func() {
		notificationDone <- srv.RunNotifications(notificationCtx)
	}()
	stopBackground := func() error {
		cancelNotifications()
		cancelMaintenance()
		notificationErr := <-notificationDone
		maintenanceErr := <-maintenanceDone
		if maintenanceErr != nil {
			return maintenanceErr
		}
		return notificationErr
	}

	select {
	case <-ctx.Done():
		backgroundErr := stopBackground()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownContext); err != nil {
			_ = httpServer.Close()
			<-serveErrors
			return writeCLIError(stderr, "shutdown_failed", 1)
		}
		if err := <-serveErrors; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return writeCLIError(stderr, "serve_failed", 1)
		}
		if backgroundErr != nil {
			return writeCLIError(stderr, "serve_failed", 1)
		}
		return 0
	case err := <-serveErrors:
		backgroundErr := stopBackground()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return writeCLIError(stderr, "serve_failed", 1)
		}
		if backgroundErr != nil && ctx.Err() == nil {
			return writeCLIError(stderr, "serve_failed", 1)
		}
		return 0
	}
}

func runNotifyStatus(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server notify status", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(databasePath) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	provider, notificationConfig, err := defaultNotificationRuntime(getenv)
	if err != nil {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	srv, err := Open(Config{
		DatabasePath:         databasePath,
		Now:                  time.Now,
		NotificationConfig:   notificationConfig,
		NotificationProvider: provider,
	})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	status, err := srv.NotificationStatus(ctx)
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, status)
	return 0
}

func runNotifyRun(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server notify run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	limit := notify.DefaultBatchLimit
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.IntVar(&limit, "limit", limit, "maximum logical notifications processed")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(databasePath) == "" ||
		limit <= 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	provider, notificationConfig, err := defaultNotificationRuntime(getenv)
	if err != nil {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	notificationConfig.BatchLimit = limit
	srv, err := Open(Config{
		DatabasePath:         databasePath,
		Now:                  time.Now,
		NotificationConfig:   notificationConfig,
		NotificationProvider: provider,
	})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	report, err := srv.RunNotificationsOnce(ctx)
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, report)
	return 0
}

func runRetentionStatus(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server retention status", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(databasePath) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	srv, err := Open(Config{DatabasePath: databasePath, Now: time.Now})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	report, err := srv.store.RetentionStatus(ctx, time.Now().UTC())
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, report)
	return 0
}

func runRetentionMaintain(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
) int {
	flags := flag.NewFlagSet("loadmon-server retention maintain", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databasePath := "data/loadmon.db"
	batchSize := store.DefaultMaintenanceBatchSize
	maxBatches := 0
	checkpointMode := "passive"
	flags.StringVar(&databasePath, "database", databasePath, "SQLite database path")
	flags.IntVar(&batchSize, "batch-size", batchSize, "rows per maintenance transaction")
	flags.IntVar(&maxBatches, "max-batches", maxBatches, "maximum cleanup transactions in this run; 0 is unlimited")
	flags.StringVar(&checkpointMode, "checkpoint", checkpointMode, "WAL checkpoint mode: passive, full, truncate, or none")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 ||
		strings.TrimSpace(databasePath) == "" ||
		batchSize <= 0 ||
		maxBatches < 0 {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	switch strings.ToLower(strings.TrimSpace(checkpointMode)) {
	case "passive", "full", "truncate", "none":
	default:
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	srv, err := Open(Config{DatabasePath: databasePath, Now: time.Now})
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	defer srv.Close()
	report, err := srv.store.RunMaintenance(
		ctx,
		store.MaintenanceOptions{
			Now:            time.Now().UTC(),
			BatchSize:      batchSize,
			MaxBatches:     maxBatches,
			CheckpointMode: checkpointMode,
		},
	)
	if err != nil {
		return writeCLIError(stderr, "storage_failed", 1)
	}
	writeDocument(stdout, report)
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
	writeDocument(stderr, map[string]string{"error": code})
	return exitCode
}

func writeDocument(writer io.Writer, value any) {
	_ = json.NewEncoder(writer).Encode(value)
}
