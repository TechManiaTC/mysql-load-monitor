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
	ErrUnsupportedRankingSchemaVersion = errors.New("unsupported ranking record schema version")
	ErrRankingRuleVersionMismatch      = errors.New("ranking record rule version mismatch")
	ErrInvalidRankingRecord            = errors.New("invalid ranking replay record")
)

func ValidateRanking(value model.RankingReplayRecord) error {
	if value.SchemaVersion != model.RankingSchemaVersion {
		return ErrUnsupportedRankingSchemaVersion
	}
	if value.RuleVersion != model.RankingRuleVersion {
		return ErrRankingRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidRankingRecord)
	}
	if err := ValidateBaseline(value.Baseline); err != nil {
		return fmt.Errorf("%w: baseline", ErrInvalidRankingRecord)
	}
	if value.Baseline.InstanceID != value.InstanceID ||
		value.Baseline.CaptureGeneration != value.CaptureGeneration {
		return fmt.Errorf("%w: baseline identity", ErrInvalidRankingRecord)
	}
	return nil
}

func EncodeRanking(w io.Writer, value model.RankingReplayRecord) error {
	if err := ValidateRanking(value); err != nil {
		return err
	}
	normalized := value
	normalized.Baseline = cloneBaselineForEncoding(value.Baseline)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(normalized)
}

func DecodeRanking(r io.Reader) (model.RankingReplayRecord, error) {
	var value model.RankingReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.RankingReplayRecord{}, err
	}
	normalizeBaselineTimes(&value.Baseline)
	if err := ValidateRanking(value); err != nil {
		return model.RankingReplayRecord{}, err
	}
	return value, nil
}

func WriteRankingFile(path string, value model.RankingReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeRanking(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadRankingFile(path string) (model.RankingReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.RankingReplayRecord{}, err
	}
	defer file.Close()
	return DecodeRanking(file)
}
