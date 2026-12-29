package appprobe

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
)

const maxConfigBytes = 64 << 10
const MaxPoolBindings = 16

var (
	ErrInvalidConfig  = errors.New("invalid app probe config")
	ErrInvalidOptions = errors.New("invalid app probe options")
	ErrSinkRequired   = errors.New("app probe snapshot sink is required")
)

type AuthRef struct {
	Type         string `json:"type"`
	TokenFile    string `json:"token_file,omitempty"`
	UsernameFile string `json:"username_file,omitempty"`
	PasswordFile string `json:"password_file,omitempty"`
}

type PoolBinding struct {
	Alias          string `json:"alias"`
	MetricPool     string `json:"metric_pool"`
	TargetDatabase string `json:"target_database"`
}

type Config struct {
	Enabled           bool          `json:"enabled"`
	Application       string        `json:"application,omitempty"`
	TargetDatabase    string        `json:"target_database,omitempty"`
	Endpoint          string        `json:"endpoint,omitempty"`
	BusinessConnector string        `json:"business_connector,omitempty"`
	Auth              AuthRef       `json:"auth"`
	Pools             []PoolBinding `json:"pools,omitempty"`
}

func LoadConfigFile(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, ErrInvalidConfig
	}
	defer file.Close()
	var config Config
	if err := decodeConfig(io.LimitReader(file, maxConfigBytes+1), &config); err != nil {
		return Config{}, ErrInvalidConfig
	}
	return config, nil
}

func ValidateConfig(config Config) error {
	return validateConfig(config)
}

func validateConfig(config Config) error {
	if !config.Enabled {
		return nil
	}
	if !validIdentifier(config.Application) ||
		!validIdentifier(config.TargetDatabase) ||
		!validEndpoint(config.Endpoint) ||
		!validAuthRef(config.Auth) ||
		len(config.Pools) == 0 ||
		len(config.Pools) > MaxPoolBindings {
		return ErrInvalidConfig
	}
	if config.BusinessConnector != "" && !validLabelValue(config.BusinessConnector) {
		return ErrInvalidConfig
	}
	aliases := make(map[string]struct{}, len(config.Pools))
	metricPools := make(map[string]struct{}, len(config.Pools))
	hasTargetPool := false
	for _, binding := range config.Pools {
		if !validIdentifier(binding.Alias) ||
			!validLabelValue(binding.MetricPool) ||
			!validIdentifier(binding.TargetDatabase) {
			return ErrInvalidConfig
		}
		if _, duplicate := aliases[binding.Alias]; duplicate {
			return ErrInvalidConfig
		}
		if _, duplicate := metricPools[binding.MetricPool]; duplicate {
			return ErrInvalidConfig
		}
		aliases[binding.Alias] = struct{}{}
		metricPools[binding.MetricPool] = struct{}{}
		if binding.TargetDatabase == config.TargetDatabase {
			hasTargetPool = true
		}
	}
	if !hasTargetPool {
		return ErrInvalidConfig
	}
	return nil
}

func validEndpoint(value string) bool {
	parsed, err := url.Parse(value)
	if err != nil ||
		parsed.Scheme != "https" ||
		parsed.User != nil ||
		parsed.Fragment != "" ||
		parsed.Host == "" ||
		parsed.Path == "" ||
		!strings.HasPrefix(parsed.Path, "/") {
		return false
	}
	for _, segment := range strings.Split(parsed.Path, "/") {
		if segment == ".." {
			return false
		}
	}
	if parsed.RawQuery != "" {
		query, err := url.ParseQuery(parsed.RawQuery)
		if err != nil {
			return false
		}
		for key := range query {
			if key != "includedNames" {
				return false
			}
		}
	}
	ip := net.ParseIP(parsed.Hostname())
	if ip == nil {
		return false
	}
	return ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast()
}

func validAuthRef(value AuthRef) bool {
	switch value.Type {
	case "bearer":
		return value.TokenFile != "" &&
			value.UsernameFile == "" &&
			value.PasswordFile == ""
	case "basic":
		return value.TokenFile == "" &&
			value.UsernameFile != "" &&
			value.PasswordFile != ""
	default:
		return false
	}
}

func validIdentifier(value string) bool {
	if value == "" || len(value) > 64 || !isASCIILetter(value[0]) {
		return false
	}
	last := value[len(value)-1]
	if !isASCIILetter(last) && (last < '0' || last > '9') {
		return false
	}
	for index := 1; index < len(value); index++ {
		current := value[index]
		if isASCIILetter(current) ||
			(current >= '0' && current <= '9') ||
			current == '.' || current == '_' || current == '-' {
			continue
		}
		return false
	}
	return !strings.Contains(value, "..")
}

func validLabelValue(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for index := 0; index < len(value); index++ {
		if value[index] < 0x20 || value[index] == 0x7f {
			return false
		}
	}
	return true
}

func isASCIILetter(value byte) bool {
	return (value >= 'a' && value <= 'z') ||
		(value >= 'A' && value <= 'Z')
}

func decodeConfig(reader io.Reader, target *Config) error {
	limited := &countingReader{remaining: maxConfigBytes + 1, reader: reader}
	decoder := json.NewDecoder(limited)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return ErrInvalidConfig
	}
	if limited.read > maxConfigBytes {
		return ErrInvalidConfig
	}
	return nil
}

type countingReader struct {
	remaining int
	read      int
	reader    io.Reader
}

func (r *countingReader) Read(buffer []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if len(buffer) > r.remaining {
		buffer = buffer[:r.remaining]
	}
	n, err := r.reader.Read(buffer)
	r.remaining -= n
	r.read += n
	return n, err
}
