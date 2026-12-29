package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mysql-load-monitor/internal/appprobe"
	"mysql-load-monitor/internal/mysqlro"
	"mysql-load-monitor/internal/record"
)

const maxRunConfigBytes = 64 << 10

type RunConfig struct {
	DSN               string
	ServerURL         string
	Token             string
	CAFile            string
	InstanceID        string
	TargetDatabase    string
	QueuePath         string
	MySQLPID          int
	RequestTimeout    time.Duration
	CollectionTimeout time.Duration
	ReconnectDelay    time.Duration
	StatusInterval    time.Duration
	AppProbe          appprobe.Config
}

type runConfigFile struct {
	ServerURL         string           `json:"server_url"`
	CAFile            string           `json:"ca_file"`
	TokenFile         string           `json:"token_file"`
	InstanceID        string           `json:"instance_id"`
	TargetDatabase    string           `json:"target_database"`
	QueuePath         string           `json:"queue_path"`
	MySQLPID          int              `json:"mysql_pid"`
	RequestTimeout    string           `json:"request_timeout"`
	CollectionTimeout string           `json:"collection_timeout"`
	ReconnectDelay    string           `json:"reconnect_delay"`
	StatusInterval    string           `json:"status_interval"`
	AppProbe          *appprobe.Config `json:"app_probe,omitempty"`
}

func LoadRunConfig(
	path string,
	getenv func(string) string,
) (RunConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if strings.TrimSpace(path) == "" {
		return RunConfig{}, &Error{Code: "invalid_arguments"}
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	file, err := os.Open(absolutePath)
	if err != nil {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	data, readErr := io.ReadAll(io.LimitReader(file, maxRunConfigBytes+1))
	closeErr := file.Close()
	if readErr != nil || closeErr != nil || len(data) > maxRunConfigBytes {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	var document runConfigFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&document); err != nil {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}

	if _, err := endpointURL(document.ServerURL); err != nil {
		return RunConfig{}, &Error{Code: "invalid_server_url"}
	}
	if document.MySQLPID <= 0 {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	if !record.ValidIdentifier(document.InstanceID) {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	requestTimeout, err := parseConfigDuration(
		document.RequestTimeout,
		10*time.Second,
	)
	if err != nil {
		return RunConfig{}, err
	}
	collectionTimeout, err := parseConfigDuration(
		document.CollectionTimeout,
		2*time.Second,
	)
	if err != nil {
		return RunConfig{}, err
	}
	reconnectDelay, err := parseConfigDuration(
		document.ReconnectDelay,
		5*time.Second,
	)
	if err != nil {
		return RunConfig{}, err
	}
	statusInterval, err := parseConfigDuration(
		document.StatusInterval,
		10*time.Second,
	)
	if err != nil {
		return RunConfig{}, err
	}

	dsn := getenv("LOADMON_MYSQL_DSN")
	if dsn == "" {
		return RunConfig{}, &Error{Code: "missing_dsn"}
	}
	dsnTarget, err := mysqlro.TargetDatabaseFromDSN(dsn)
	if err != nil {
		return RunConfig{}, &Error{Code: "invalid_dsn"}
	}
	targetDatabase := strings.TrimSpace(document.TargetDatabase)
	if targetDatabase != "" && !record.ValidIdentifier(targetDatabase) {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	if targetDatabase != "" && dsnTarget != "" && targetDatabase != dsnTarget {
		return RunConfig{}, &Error{Code: "invalid_config"}
	}
	if targetDatabase == "" {
		targetDatabase = dsnTarget
	}
	if targetDatabase == "" {
		return RunConfig{}, &Error{Code: "missing_target_database"}
	}

	configDirectory := filepath.Dir(absolutePath)
	caFile := resolveConfigPath(configDirectory, document.CAFile)
	tokenFile := resolveConfigPath(configDirectory, document.TokenFile)
	queuePath := resolveConfigPath(configDirectory, document.QueuePath)
	if queuePath == "" {
		queuePath = filepath.Join(configDirectory, "agent-queue.db")
	}
	token := getenv("LOADMON_AGENT_TOKEN")
	if tokenFile != "" {
		content, err := os.ReadFile(tokenFile)
		if err != nil || len(content) > 1024 {
			return RunConfig{}, &Error{Code: "invalid_token_file"}
		}
		token = strings.TrimRight(string(content), "\r\n")
	}
	if !validToken(token) {
		return RunConfig{}, &Error{Code: "invalid_token"}
	}
	appProbeConfig := appprobe.Config{}
	if document.AppProbe != nil {
		appProbeConfig = *document.AppProbe
		appProbeConfig.Auth.TokenFile = resolveConfigPath(
			configDirectory,
			appProbeConfig.Auth.TokenFile,
		)
		appProbeConfig.Auth.UsernameFile = resolveConfigPath(
			configDirectory,
			appProbeConfig.Auth.UsernameFile,
		)
		appProbeConfig.Auth.PasswordFile = resolveConfigPath(
			configDirectory,
			appProbeConfig.Auth.PasswordFile,
		)
		if err := appprobe.ValidateConfig(appProbeConfig); err != nil ||
			len(appProbeConfig.Pools) > appprobe.MaxPoolBindings {
			return RunConfig{}, &Error{Code: "invalid_config"}
		}
		if appProbeConfig.Enabled &&
			appProbeConfig.TargetDatabase != targetDatabase {
			return RunConfig{}, &Error{Code: "invalid_config"}
		}
	}

	return RunConfig{
		DSN:               dsn,
		ServerURL:         document.ServerURL,
		Token:             token,
		CAFile:            caFile,
		InstanceID:        document.InstanceID,
		TargetDatabase:    targetDatabase,
		QueuePath:         queuePath,
		MySQLPID:          document.MySQLPID,
		RequestTimeout:    requestTimeout,
		CollectionTimeout: collectionTimeout,
		ReconnectDelay:    reconnectDelay,
		StatusInterval:    statusInterval,
		AppProbe:          appProbeConfig,
	}, nil
}

func parseConfigDuration(raw string, fallback time.Duration) (time.Duration, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		return 0, &Error{Code: "invalid_config"}
	}
	return value, nil
}

func resolveConfigPath(directory string, path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(directory, path))
}
