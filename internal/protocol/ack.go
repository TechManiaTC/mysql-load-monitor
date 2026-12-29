package protocol

import (
	"bytes"
	"encoding/json"
	"time"
)

const (
	AckSchemaVersion = "loadmon.batch-ack.v1"

	AckStatusAccepted  = "accepted"
	AckStatusDuplicate = "duplicate"
)

type Ack struct {
	SchemaVersion     string    `json:"schema_version"`
	Status            string    `json:"status"`
	InstanceID        string    `json:"instance_id"`
	CaptureGeneration string    `json:"capture_generation"`
	Sequence          int64     `json:"sequence"`
	ReceivedAt        time.Time `json:"received_at"`
	Duplicate         bool      `json:"duplicate"`
}

type ackWire struct {
	SchemaVersion     string `json:"schema_version"`
	Status            string `json:"status"`
	InstanceID        string `json:"instance_id"`
	CaptureGeneration string `json:"capture_generation"`
	Sequence          int64  `json:"sequence"`
	ReceivedAt        string `json:"received_at"`
	Duplicate         bool   `json:"duplicate"`
}

func EncodeAck(ack Ack) ([]byte, error) {
	if err := validateAck(ack); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(ackWire{
		SchemaVersion:     ack.SchemaVersion,
		Status:            ack.Status,
		InstanceID:        ack.InstanceID,
		CaptureGeneration: ack.CaptureGeneration,
		Sequence:          ack.Sequence,
		ReceivedAt:        ack.ReceivedAt.UTC().Format(time.RFC3339Nano),
		Duplicate:         ack.Duplicate,
	})
	if err != nil {
		return nil, &Error{Code: "invalid_json"}
	}
	if len(encoded) > MaxWireBytes {
		return nil, &Error{Code: "payload_too_large"}
	}
	return encoded, nil
}

func DecodeAck(data []byte) (Ack, error) {
	if len(data) > MaxWireBytes {
		return Ack{}, &Error{Code: "payload_too_large"}
	}
	if err := scanJSON(data); err != nil {
		return Ack{}, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return Ack{}, &Error{Code: "invalid_json"}
	}
	allowed := map[string]struct{}{
		"schema_version":     {},
		"status":             {},
		"instance_id":        {},
		"capture_generation": {},
		"sequence":           {},
		"received_at":        {},
		"duplicate":          {},
	}
	for field := range raw {
		if _, ok := allowed[field]; !ok {
			return Ack{}, &Error{Code: "unknown_field"}
		}
	}
	for field := range allowed {
		if _, ok := raw[field]; !ok {
			return Ack{}, &Error{Code: "missing_field"}
		}
	}

	schemaVersion, err := decodeJSONString(raw["schema_version"], "invalid_schema_version")
	if err != nil {
		return Ack{}, err
	}
	status, err := decodeJSONString(raw["status"], "invalid_status")
	if err != nil {
		return Ack{}, err
	}
	instanceID, err := decodeJSONString(raw["instance_id"], "invalid_instance_id")
	if err != nil {
		return Ack{}, err
	}
	captureGeneration, err := decodeJSONString(raw["capture_generation"], "invalid_capture_generation")
	if err != nil {
		return Ack{}, err
	}
	sequence, err := decodeJSONInt64(raw["sequence"], "invalid_sequence")
	if err != nil {
		return Ack{}, err
	}
	receivedAtText, err := decodeJSONString(raw["received_at"], "invalid_received_at")
	if err != nil {
		return Ack{}, err
	}
	receivedAt, err := parseCollectedAt(receivedAtText, time.Time{})
	if err != nil {
		return Ack{}, &Error{Code: "invalid_received_at"}
	}

	duplicateRaw := bytes.TrimSpace(raw["duplicate"])
	if string(duplicateRaw) != "true" && string(duplicateRaw) != "false" {
		return Ack{}, &Error{Code: "invalid_type"}
	}
	duplicate := string(duplicateRaw) == "true"

	ack := Ack{
		SchemaVersion:     schemaVersion,
		Status:            status,
		InstanceID:        instanceID,
		CaptureGeneration: captureGeneration,
		Sequence:          sequence,
		ReceivedAt:        receivedAt,
		Duplicate:         duplicate,
	}
	if err := validateAck(ack); err != nil {
		return Ack{}, err
	}
	return ack, nil
}

func validateAck(ack Ack) error {
	if ack.SchemaVersion != AckSchemaVersion {
		return &Error{Code: "invalid_schema_version"}
	}
	switch ack.Status {
	case AckStatusAccepted:
		if ack.Duplicate {
			return &Error{Code: "invalid_status"}
		}
	case AckStatusDuplicate:
		if !ack.Duplicate {
			return &Error{Code: "invalid_status"}
		}
	default:
		return &Error{Code: "invalid_status"}
	}
	if !validIdentifier(ack.InstanceID, 128) {
		return &Error{Code: "invalid_instance_id"}
	}
	if !validIdentifier(ack.CaptureGeneration, 128) {
		return &Error{Code: "invalid_capture_generation"}
	}
	if ack.Sequence <= 0 {
		return &Error{Code: "invalid_sequence"}
	}
	if ack.ReceivedAt.IsZero() || ack.ReceivedAt.UTC().Year() < minCollectedYear {
		return &Error{Code: "invalid_received_at"}
	}
	return nil
}
