package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"mysql-load-monitor/internal/model"
)

var (
	ErrUnsupportedDiagnosisSchemaVersion = errors.New("unsupported diagnosis record schema version")
	ErrDiagnosisRuleVersionMismatch      = errors.New("diagnosis record rule version mismatch")
	ErrInvalidDiagnosisRecord            = errors.New("invalid diagnosis replay record")
)

func ValidateDiagnosis(value model.DiagnosisReplayRecord) error {
	if value.SchemaVersion != model.DiagnosisSchemaVersion {
		return ErrUnsupportedDiagnosisSchemaVersion
	}
	if value.RuleVersion != model.DiagnosisRuleVersion {
		return ErrDiagnosisRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidDiagnosisRecord)
	}
	if err := ValidateBaseline(value.Baseline); err != nil {
		return fmt.Errorf("%w: baseline", ErrInvalidDiagnosisRecord)
	}
	if value.Baseline.InstanceID != value.InstanceID ||
		value.Baseline.CaptureGeneration != value.CaptureGeneration {
		return fmt.Errorf("%w: baseline identity", ErrInvalidDiagnosisRecord)
	}
	if value.Source != nil {
		if err := ValidateSource(*value.Source); err != nil {
			return fmt.Errorf("%w: source", ErrInvalidDiagnosisRecord)
		}
		if value.Source.InstanceID != value.InstanceID ||
			value.Source.CaptureGeneration != value.CaptureGeneration {
			return fmt.Errorf("%w: source identity", ErrInvalidDiagnosisRecord)
		}
	}
	return nil
}

func EncodeDiagnosis(w io.Writer, value model.DiagnosisReplayRecord) error {
	if err := ValidateDiagnosis(value); err != nil {
		return err
	}
	normalized := value
	normalized.Baseline = cloneBaselineForEncoding(value.Baseline)
	if value.Source != nil {
		source := *value.Source
		source.Samples = append([]model.SourceSample{}, value.Source.Samples...)
		for index := range source.Samples {
			source.Samples[index].CapturedAt =
				source.Samples[index].CapturedAt.UTC()
		}
		normalized.Source = &source
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(normalized)
}

func DecodeDiagnosis(r io.Reader) (model.DiagnosisReplayRecord, error) {
	var value model.DiagnosisReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.DiagnosisReplayRecord{}, err
	}
	normalizeBaselineTimes(&value.Baseline)
	if value.Source != nil {
		for index := range value.Source.Samples {
			value.Source.Samples[index].CapturedAt =
				value.Source.Samples[index].CapturedAt.UTC()
		}
	}
	if err := ValidateDiagnosis(value); err != nil {
		return model.DiagnosisReplayRecord{}, err
	}
	return value, nil
}

func WriteDiagnosisFile(path string, value model.DiagnosisReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeDiagnosis(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadDiagnosisFile(path string) (model.DiagnosisReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.DiagnosisReplayRecord{}, err
	}
	defer file.Close()
	return DecodeDiagnosis(file)
}
