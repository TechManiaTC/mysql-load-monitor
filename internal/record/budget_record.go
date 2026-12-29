package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"mysql-load-monitor/internal/model"
)

var (
	ErrUnsupportedBudgetSchemaVersion = errors.New("unsupported budget replay schema version")
	ErrBudgetRuleVersionMismatch      = errors.New("budget replay rule version mismatch")
	ErrInvalidBudgetRecord            = errors.New("invalid budget replay record")
)

func ValidateBudgetReplay(value model.BudgetReplayRecord) error {
	if value.SchemaVersion != model.BudgetSchemaVersion {
		return ErrUnsupportedBudgetSchemaVersion
	}
	if value.RuleVersion != model.BudgetRuleVersion {
		return ErrBudgetRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) ||
		value.Config.DenseDurationNS < 0 ||
		value.Config.RecoveryDurationNS < 0 ||
		len(value.Events) == 0 {
		return fmt.Errorf("%w: metadata", ErrInvalidBudgetRecord)
	}

	var previousSequence uint64
	var previousMonotonicNS int64
	for index, event := range value.Events {
		if event.Sequence == 0 || event.Sequence <= previousSequence {
			return fmt.Errorf("%w: event sequence", ErrInvalidBudgetRecord)
		}
		previousSequence = event.Sequence
		if event.At.IsZero() || event.MonotonicNS < 0 ||
			(index > 0 && event.MonotonicNS < previousMonotonicNS) {
			return fmt.Errorf("%w: event time", ErrInvalidBudgetRecord)
		}
		previousMonotonicNS = event.MonotonicNS
		switch event.Kind {
		case model.BudgetReplayEventTrigger:
			if event.Trigger == nil || event.Symptoms != nil ||
				event.TaskKind != "" || event.Rows != 0 || event.Bytes != 0 ||
				event.RowsPresent || event.BytesPresent ||
				event.TaskError {
				return fmt.Errorf("%w: trigger event", ErrInvalidBudgetRecord)
			}
			for _, evidence := range event.Trigger.Evidence {
				if !validBudgetTriggerEvidence(evidence) {
					return fmt.Errorf("%w: trigger evidence", ErrInvalidBudgetRecord)
				}
			}
		case model.BudgetReplayEventSymptoms:
			if event.Symptoms == nil || event.Trigger != nil ||
				event.TaskKind != "" || event.Rows != 0 || event.Bytes != 0 ||
				event.RowsPresent || event.BytesPresent ||
				event.TaskError {
				return fmt.Errorf("%w: symptoms event", ErrInvalidBudgetRecord)
			}
		case model.BudgetReplayEventAdvance:
			if event.Trigger != nil || event.Symptoms != nil ||
				event.TaskKind != "" || event.Rows != 0 || event.Bytes != 0 ||
				event.RowsPresent || event.BytesPresent ||
				event.TaskError {
				return fmt.Errorf("%w: advance event", ErrInvalidBudgetRecord)
			}
		case model.BudgetReplayEventComplete:
			if event.Trigger != nil || event.Symptoms != nil ||
				!validBudgetTaskKind(event.TaskKind) {
				return fmt.Errorf("%w: complete event", ErrInvalidBudgetRecord)
			}
		default:
			return fmt.Errorf("%w: event kind", ErrInvalidBudgetRecord)
		}
	}
	return nil
}

func EncodeBudgetReplay(w io.Writer, value model.BudgetReplayRecord) error {
	if err := ValidateBudgetReplay(value); err != nil {
		return err
	}
	normalized := budgetReplayRecordWire{
		SchemaVersion:     value.SchemaVersion,
		RuleVersion:       value.RuleVersion,
		InstanceID:        value.InstanceID,
		CaptureGeneration: value.CaptureGeneration,
		Config:            value.Config,
		Events:            make([]budgetReplayEventWire, len(value.Events)),
	}
	for index, event := range value.Events {
		wireEvent := budgetReplayEventWire{
			Sequence:    event.Sequence,
			At:          event.At.UTC(),
			MonotonicNS: event.MonotonicNS,
			Kind:        event.Kind,
			TaskKind:    event.TaskKind,
			TaskError:   event.TaskError,
		}
		if event.Trigger != nil {
			trigger := *event.Trigger
			trigger.Evidence = append([]string{}, event.Trigger.Evidence...)
			wireEvent.Trigger = &trigger
		}
		if event.Symptoms != nil {
			symptoms := *event.Symptoms
			wireEvent.Symptoms = &symptoms
		}
		if event.RowsPresent || event.Rows != 0 {
			rows := event.Rows
			wireEvent.Rows = &rows
		}
		if event.BytesPresent || event.Bytes != 0 {
			bytes := event.Bytes
			wireEvent.Bytes = &bytes
		}
		normalized.Events[index] = wireEvent
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(normalized)
}

func DecodeBudgetReplay(r io.Reader) (model.BudgetReplayRecord, error) {
	var wire budgetReplayRecordWire
	if err := json.NewDecoder(r).Decode(&wire); err != nil {
		return model.BudgetReplayRecord{}, err
	}
	value := model.BudgetReplayRecord{
		SchemaVersion:     wire.SchemaVersion,
		RuleVersion:       wire.RuleVersion,
		InstanceID:        wire.InstanceID,
		CaptureGeneration: wire.CaptureGeneration,
		Config:            wire.Config,
		Events:            make([]model.BudgetReplayEvent, len(wire.Events)),
	}
	for index, event := range wire.Events {
		decoded := model.BudgetReplayEvent{
			Sequence:    event.Sequence,
			At:          event.At.UTC(),
			MonotonicNS: event.MonotonicNS,
			Kind:        event.Kind,
			Trigger:     event.Trigger,
			Symptoms:    event.Symptoms,
			TaskKind:    event.TaskKind,
			TaskError:   event.TaskError,
		}
		if event.Rows != nil {
			decoded.Rows = *event.Rows
			decoded.RowsPresent = true
		}
		if event.Bytes != nil {
			decoded.Bytes = *event.Bytes
			decoded.BytesPresent = true
		}
		value.Events[index] = decoded
	}
	if err := ValidateBudgetReplay(value); err != nil {
		return model.BudgetReplayRecord{}, err
	}
	return value, nil
}

type budgetReplayRecordWire struct {
	SchemaVersion     string                   `json:"schema_version"`
	RuleVersion       string                   `json:"rule_version"`
	InstanceID        string                   `json:"instance_id"`
	CaptureGeneration string                   `json:"capture_generation"`
	Config            model.BudgetReplayConfig `json:"config"`
	Events            []budgetReplayEventWire  `json:"events"`
}

type budgetReplayEventWire struct {
	Sequence    uint64                      `json:"sequence"`
	At          time.Time                   `json:"at"`
	MonotonicNS int64                       `json:"monotonic_ns"`
	Kind        string                      `json:"kind"`
	Trigger     *model.BudgetReplayTrigger  `json:"trigger,omitempty"`
	Symptoms    *model.BudgetReplaySymptoms `json:"symptoms,omitempty"`
	TaskKind    string                      `json:"task_kind,omitempty"`
	Rows        *uint64                     `json:"rows,omitempty"`
	Bytes       *uint64                     `json:"bytes,omitempty"`
	TaskError   bool                        `json:"task_error,omitempty"`
}

func WriteBudgetReplayFile(path string, value model.BudgetReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeBudgetReplay(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadBudgetReplayFile(path string) (model.BudgetReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.BudgetReplayRecord{}, err
	}
	defer file.Close()
	return DecodeBudgetReplay(file)
}

func validBudgetTriggerEvidence(value string) bool {
	switch value {
	case model.BudgetEvidenceCPU,
		model.BudgetEvidenceLock,
		model.BudgetEvidenceIO,
		model.BudgetEvidenceConnection,
		model.BudgetEvidenceWorkload,
		model.BudgetEvidenceApp:
		return true
	default:
		return false
	}
}

func validBudgetTaskKind(value string) bool {
	switch value {
	case model.BudgetTaskProcess,
		model.BudgetTaskActivity,
		model.BudgetTaskGlobal,
		model.BudgetTaskDigest,
		model.BudgetTaskHistory,
		model.BudgetTaskLock:
		return true
	default:
		return false
	}
}
