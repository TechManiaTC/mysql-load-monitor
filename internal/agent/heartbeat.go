package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"mysql-load-monitor/internal/protocol"
)

const ingestPath = "/api/agent/heartbeat"

type Error struct {
	Code string
}

func (e *Error) Error() string {
	return "agent: " + e.Code
}

func ErrorCode(err error) string {
	var agentError *Error
	if errors.As(err, &agentError) {
		return agentError.Code
	}
	var protocolError *protocol.Error
	if errors.As(err, &protocolError) {
		return protocolError.Code
	}
	return "request_failed"
}

type HeartbeatConfig struct {
	ServerURL string
	Token     string
	CAFile    string
	Batch     protocol.Batch
	Timeout   time.Duration
}

type HTTPSBatchSender struct {
	ServerURL string
	Token     string
	CAFile    string
	Timeout   time.Duration
}

func (s HTTPSBatchSender) Send(
	ctx context.Context,
	encodedBatch []byte,
) (protocol.Ack, error) {
	return sendEncodedBatch(ctx, HeartbeatConfig{
		ServerURL: s.ServerURL,
		Token:     s.Token,
		CAFile:    s.CAFile,
		Timeout:   s.Timeout,
	}, encodedBatch)
}

func SendHeartbeat(ctx context.Context, config HeartbeatConfig) (protocol.Ack, error) {
	encoded, err := protocol.EncodeBatch(config.Batch)
	if err != nil {
		return protocol.Ack{}, err
	}
	return sendEncodedBatch(ctx, config, encoded)
}

func sendEncodedBatch(
	ctx context.Context,
	config HeartbeatConfig,
	encoded []byte,
) (protocol.Ack, error) {
	if _, err := protocol.DecodeBatch(encoded, time.Time{}); err != nil {
		return protocol.Ack{}, err
	}
	endpoint, err := endpointURL(config.ServerURL)
	if err != nil {
		return protocol.Ack{}, err
	}
	if !validToken(config.Token) {
		return protocol.Ack{}, &Error{Code: "invalid_token"}
	}
	if config.Timeout <= 0 {
		config.Timeout = 10 * time.Second
	}
	compressed, err := compressBatch(encoded)
	if err != nil {
		return protocol.Ack{}, err
	}
	client, err := secureHTTPClient(config.CAFile)
	if err != nil {
		var agentError *Error
		if errors.As(err, &agentError) {
			return protocol.Ack{}, agentError
		}
		return protocol.Ack{}, &Error{Code: "invalid_config"}
	}
	defer client.CloseIdleConnections()

	requestContext, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(
		requestContext,
		http.MethodPost,
		endpoint,
		bytes.NewReader(compressed),
	)
	if err != nil {
		return protocol.Ack{}, &Error{Code: "invalid_server_url"}
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Content-Encoding", "gzip")
	request.Header.Set("Authorization", "Bearer "+config.Token)
	request.Header.Set("User-Agent", "loadmon-agent/0.1")

	response, err := client.Do(request)
	if err != nil {
		return protocol.Ack{}, classifyRequestError(requestContext, err)
	}
	defer response.Body.Close()
	if response.StatusCode >= http.StatusMultipleChoices && response.StatusCode < http.StatusBadRequest {
		return protocol.Ack{}, &Error{Code: "redirect_blocked"}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, protocol.MaxWireBytes+1))
	if err != nil {
		return protocol.Ack{}, classifyRequestError(requestContext, err)
	}
	if len(body) > protocol.MaxWireBytes {
		return protocol.Ack{}, &Error{Code: "response_too_large"}
	}
	if response.StatusCode != http.StatusOK {
		if code, ok := safeServerErrorCode(body); ok {
			return protocol.Ack{}, &Error{Code: code}
		}
		if response.StatusCode == http.StatusTooManyRequests {
			return protocol.Ack{}, &Error{Code: "rate_limited"}
		}
		if response.StatusCode >= http.StatusInternalServerError {
			return protocol.Ack{}, &Error{Code: "internal_error"}
		}
		return protocol.Ack{}, &Error{Code: "request_rejected"}
	}
	ack, err := protocol.DecodeAck(body)
	if err != nil {
		return protocol.Ack{}, &Error{Code: "invalid_response"}
	}
	return ack, nil
}

var safeServerErrorCodes = map[string]struct{}{
	"invalid_json":                   {},
	"duplicate_field":                {},
	"unknown_field":                  {},
	"missing_field":                  {},
	"invalid_type":                   {},
	"trailing_data":                  {},
	"invalid_schema_version":         {},
	"invalid_rule_version":           {},
	"invalid_instance_id":            {},
	"invalid_capture_generation":     {},
	"invalid_sequence":               {},
	"invalid_collected_at":           {},
	"invalid_monotonic_ns":           {},
	"invalid_quality":                {},
	"invalid_capability_summary":     {},
	"invalid_capability_details":     {},
	"invalid_budget_state":           {},
	"invalid_observations":           {},
	"payload_too_large":              {},
	"request_too_large":              {},
	"decompressed_payload_too_large": {},
	"invalid_gzip":                   {},
	"unsupported_content_encoding":   {},
	"unsupported_media_type":         {},
	"invalid_request":                {},
	"https_required":                 {},
	"unauthenticated":                {},
	"instance_mismatch":              {},
	"rate_limited":                   {},
	"internal_error":                 {},
}

func safeServerErrorCode(body []byte) (string, bool) {
	if len(body) > 1024 {
		return "", false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	var document struct {
		Error string `json:"error"`
	}
	if err := decoder.Decode(&document); err != nil {
		return "", false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", false
	}
	if _, ok := safeServerErrorCodes[document.Error]; !ok {
		return "", false
	}
	return document.Error, true
}

func endpointURL(serverURL string) (string, error) {
	parsed, err := url.Parse(serverURL)
	if err != nil ||
		parsed.Scheme != "https" ||
		parsed.Host == "" ||
		parsed.User != nil ||
		parsed.RawQuery != "" ||
		parsed.Fragment != "" ||
		(parsed.Path != "" && parsed.Path != "/") {
		return "", &Error{Code: "invalid_server_url"}
	}
	return "https://" + parsed.Host + ingestPath, nil
}

func validToken(token string) bool {
	if token == "" || len(token) > 512 {
		return false
	}
	for index := 0; index < len(token); index++ {
		character := token[index]
		if character <= 0x20 || character >= 0x7f {
			return false
		}
	}
	return true
}

func compressBatch(encoded []byte) ([]byte, error) {
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write(encoded); err != nil {
		_ = writer.Close()
		return nil, &Error{Code: "compression_failed"}
	}
	if err := writer.Close(); err != nil {
		return nil, &Error{Code: "compression_failed"}
	}
	if buffer.Len() > protocol.MaxWireBytes {
		return nil, &Error{Code: "payload_too_large"}
	}
	return buffer.Bytes(), nil
}

func secureHTTPClient(caFile string) (*http.Client, error) {
	baseTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("default HTTP transport is unavailable")
	}
	transport := baseTransport.Clone()
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if transport.TLSClientConfig != nil {
		tlsConfig = transport.TLSClientConfig.Clone()
		if tlsConfig.MinVersion < tls.VersionTLS12 {
			tlsConfig.MinVersion = tls.VersionTLS12
		}
	}
	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil || len(caPEM) > 1<<20 {
			return nil, &Error{Code: "invalid_ca_file"}
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			return nil, &Error{Code: "invalid_ca_file"}
		}
		tlsConfig.RootCAs = roots
	}
	tlsConfig.InsecureSkipVerify = false
	transport.TLSClientConfig = tlsConfig
	transport.Proxy = nil
	transport.DisableCompression = true
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

func classifyRequestError(requestContext context.Context, err error) error {
	if errors.Is(requestContext.Err(), context.DeadlineExceeded) ||
		errors.Is(err, context.DeadlineExceeded) {
		return &Error{Code: "request_timeout"}
	}
	if isTLSVerificationError(err) {
		return &Error{Code: "tls_verification_failed"}
	}
	return &Error{Code: "request_failed"}
}

func isTLSVerificationError(err error) bool {
	var verificationError *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameError x509.HostnameError
	var certificateInvalid x509.CertificateInvalidError
	var systemRootsError x509.SystemRootsError
	return errors.As(err, &verificationError) ||
		errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameError) ||
		errors.As(err, &certificateInvalid) ||
		errors.As(err, &systemRootsError)
}
