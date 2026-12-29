package server

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"

	"mysql-load-monitor/internal/protocol"
	"mysql-load-monitor/internal/store"
)

func (s *Server) handleAgentHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil {
		writeJSON(w, http.StatusUpgradeRequired, map[string]string{"error": "https_required"})
		return
	}
	credential, ok := s.authenticateAgent(r)
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		return
	}
	receivedAt := s.config.Now().UTC()
	if !s.rateLimiter.allow(credential.ID, receivedAt) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate_limited"})
		return
	}
	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		mediaType, _, err := mime.ParseMediaType(contentType)
		if err != nil || mediaType != "application/json" {
			writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "unsupported_media_type"})
			return
		}
	}

	body, code, statusCode := readIngestBody(r)
	if code != "" {
		writeJSON(w, statusCode, map[string]string{"error": code})
		return
	}

	batch, err := protocol.DecodeBatch(body, receivedAt)
	if err != nil {
		var protocolError *protocol.Error
		if errors.As(err, &protocolError) {
			status := http.StatusBadRequest
			if protocolError.Code == "payload_too_large" {
				status = http.StatusRequestEntityTooLarge
			}
			writeJSON(w, status, map[string]string{"error": protocolError.Code})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
		return
	}

	receipt, err := s.store.RecordBatch(r.Context(), credential.ID, batch, receivedAt)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrInstanceMismatch):
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "instance_mismatch"})
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		}
		return
	}

	ackStatus := protocol.AckStatusAccepted
	if receipt.Duplicate {
		ackStatus = protocol.AckStatusDuplicate
	}
	ack, err := protocol.EncodeAck(protocol.Ack{
		SchemaVersion:     protocol.AckSchemaVersion,
		Status:            ackStatus,
		InstanceID:        credential.InstanceID,
		CaptureGeneration: batch.CaptureGeneration,
		Sequence:          batch.Sequence,
		ReceivedAt:        receipt.ReceivedAt,
		Duplicate:         receipt.Duplicate,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
		return
	}
	writeJSONBytes(w, http.StatusOK, ack)
}

type ingestRateLimiter struct {
	mu      sync.Mutex
	limit   int
	windows map[string]ingestRateWindow
}

type ingestRateWindow struct {
	second int64
	count  int
}

func newIngestRateLimiter(limit int) *ingestRateLimiter {
	return &ingestRateLimiter{
		limit:   limit,
		windows: make(map[string]ingestRateWindow),
	}
}

func (l *ingestRateLimiter) allow(credentialID string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	second := now.Unix()
	window, exists := l.windows[credentialID]
	if !exists || window.second != second {
		l.windows[credentialID] = ingestRateWindow{second: second, count: 1}
		return true
	}
	if window.count >= l.limit {
		return false
	}
	window.count++
	l.windows[credentialID] = window
	return true
}

func readIngestBody(r *http.Request) ([]byte, string, int) {
	if r.ContentLength > protocol.MaxWireBytes {
		return nil, "request_too_large", http.StatusRequestEntityTooLarge
	}
	wire, err := io.ReadAll(io.LimitReader(r.Body, protocol.MaxWireBytes+1))
	if err != nil {
		return nil, "invalid_request", http.StatusBadRequest
	}
	if len(wire) > protocol.MaxWireBytes {
		return nil, "request_too_large", http.StatusRequestEntityTooLarge
	}

	encodingValues := r.Header.Values("Content-Encoding")
	encoding := ""
	if len(encodingValues) > 0 {
		encoding = strings.ToLower(strings.TrimSpace(strings.Join(encodingValues, ",")))
	}
	switch encoding {
	case "", "identity":
		return wire, "", 0
	case "gzip":
		reader, err := gzip.NewReader(bytes.NewReader(wire))
		if err != nil {
			return nil, "invalid_gzip", http.StatusBadRequest
		}
		decoded, readErr := io.ReadAll(io.LimitReader(reader, protocol.MaxDecodedBytes+1))
		if len(decoded) > protocol.MaxDecodedBytes {
			_ = reader.Close()
			return nil, "decompressed_payload_too_large", http.StatusRequestEntityTooLarge
		}
		if readErr != nil {
			_ = reader.Close()
			return nil, "invalid_gzip", http.StatusBadRequest
		}
		if err := reader.Close(); err != nil {
			return nil, "invalid_gzip", http.StatusBadRequest
		}
		return decoded, "", 0
	default:
		return nil, "unsupported_content_encoding", http.StatusUnsupportedMediaType
	}
}

func (s *Server) authenticateAgent(r *http.Request) (store.AgentCredential, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return store.AgentCredential{}, false
	}
	fields := strings.Fields(values[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return store.AgentCredential{}, false
	}
	token := fields[1]
	if token == "" || len(token) > 512 {
		return store.AgentCredential{}, false
	}
	tokenHash := sha256.Sum256([]byte(token))
	credential, err := s.store.ActiveAgentCredential(r.Context(), tokenHash[:])
	if err != nil {
		return store.AgentCredential{}, false
	}
	return credential, true
}

func writeJSONBytes(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
