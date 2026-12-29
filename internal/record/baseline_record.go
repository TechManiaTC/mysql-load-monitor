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
	ErrUnsupportedBaselineSchemaVersion = errors.New("unsupported baseline record schema version")
	ErrBaselineRuleVersionMismatch      = errors.New("baseline record rule version mismatch")
	ErrInvalidBaselineRecord            = errors.New("invalid baseline replay record")
)

func ValidateBaseline(value model.BaselineReplayRecord) error {
	if value.SchemaVersion != model.BaselineSchemaVersion {
		return ErrUnsupportedBaselineSchemaVersion
	}
	if value.RuleVersion != model.BaselineRuleVersion {
		return ErrBaselineRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidBaselineRecord)
	}
	if value.CPU == nil && value.Digest == nil && value.Signal == nil &&
		value.Attribution == nil {
		return fmt.Errorf("%w: missing source", ErrInvalidBaselineRecord)
	}
	if value.CPU != nil {
		if err := ValidateCPU(*value.CPU); err != nil {
			return fmt.Errorf("%w: cpu", ErrInvalidBaselineRecord)
		}
		if value.CPU.InstanceID != value.InstanceID ||
			value.CPU.CaptureGeneration != value.CaptureGeneration {
			return fmt.Errorf("%w: cpu identity", ErrInvalidBaselineRecord)
		}
	}
	if value.Digest != nil {
		if err := ValidateDigest(*value.Digest); err != nil {
			return fmt.Errorf("%w: digest", ErrInvalidBaselineRecord)
		}
		if value.Digest.InstanceID != value.InstanceID ||
			value.Digest.CaptureGeneration != value.CaptureGeneration {
			return fmt.Errorf("%w: digest identity", ErrInvalidBaselineRecord)
		}
	}
	if value.Signal != nil {
		if err := ValidateSignal(*value.Signal); err != nil {
			return fmt.Errorf("%w: signal", ErrInvalidBaselineRecord)
		}
		if value.Signal.InstanceID != value.InstanceID ||
			value.Signal.CaptureGeneration != value.CaptureGeneration {
			return fmt.Errorf("%w: signal identity", ErrInvalidBaselineRecord)
		}
	}
	if value.Attribution != nil {
		if err := ValidateAttribution(*value.Attribution); err != nil {
			return fmt.Errorf("%w: attribution", ErrInvalidBaselineRecord)
		}
		if value.Attribution.InstanceID != value.InstanceID ||
			value.Attribution.CaptureGeneration != value.CaptureGeneration {
			return fmt.Errorf("%w: attribution identity", ErrInvalidBaselineRecord)
		}
	}
	if err := validateBaselineSamplingChanges(value.SamplingChanges); err != nil {
		return err
	}
	return nil
}

func validateBaselineSamplingChanges(values []model.BaselineSamplingChange) error {
	if len(values) == 0 {
		return nil
	}
	extended := values[0].Sequence != 0 || values[0].EffectiveMonotonicNS != nil
	var previousWall time.Time
	var previousSequence uint64
	var previousMonotonicNS int64
	for index, value := range values {
		if value.EffectiveAt.IsZero() ||
			value.ResourceIntervalNS <= 0 ||
			value.DigestIntervalNS <= 0 ||
			value.SignalIntervalNS <= 0 ||
			!validBaselineSamplingTier(value.Tier) ||
			!validBaselineSamplingReason(value.Reason) {
			return fmt.Errorf("%w: sampling change", ErrInvalidBaselineRecord)
		}
		hasSequence := value.Sequence != 0
		hasMonotonic := value.EffectiveMonotonicNS != nil
		if !extended {
			if hasSequence || hasMonotonic {
				return fmt.Errorf("%w: sampling change", ErrInvalidBaselineRecord)
			}
			if index > 0 && !value.EffectiveAt.After(previousWall) {
				return fmt.Errorf("%w: sampling ordering", ErrInvalidBaselineRecord)
			}
			previousWall = value.EffectiveAt
			continue
		}
		if !hasSequence || !hasMonotonic || *value.EffectiveMonotonicNS < 0 {
			return fmt.Errorf("%w: sampling change", ErrInvalidBaselineRecord)
		}
		if index > 0 &&
			(value.Sequence <= previousSequence ||
				*value.EffectiveMonotonicNS <= previousMonotonicNS) {
			return fmt.Errorf("%w: sampling ordering", ErrInvalidBaselineRecord)
		}
		previousSequence = value.Sequence
		previousMonotonicNS = *value.EffectiveMonotonicNS
	}
	return nil
}

func validBaselineSamplingTier(value string) bool {
	switch value {
	case model.BaselineSamplingNormal,
		model.BaselineSamplingElevated,
		model.BaselineSamplingSustained,
		model.BaselineSamplingDegraded:
		return true
	default:
		return false
	}
}

func validBaselineSamplingReason(value string) bool {
	switch value {
	case "normal", "trigger", "recovery", "budget", "manual":
		return true
	default:
		return false
	}
}

func EncodeBaseline(w io.Writer, value model.BaselineReplayRecord) error {
	if err := ValidateBaseline(value); err != nil {
		return err
	}
	normalized := cloneBaselineForEncoding(value)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(normalized)
}

func cloneBaselineForEncoding(
	value model.BaselineReplayRecord,
) model.BaselineReplayRecord {
	normalized := value
	normalized.SamplingChanges = append(
		[]model.BaselineSamplingChange{},
		value.SamplingChanges...,
	)
	for index := range normalized.SamplingChanges {
		normalized.SamplingChanges[index].EffectiveAt =
			normalized.SamplingChanges[index].EffectiveAt.UTC()
	}
	if value.CPU != nil {
		cpu := *value.CPU
		cpu.Samples = append([]model.CPUSample{}, value.CPU.Samples...)
		for index := range cpu.Samples {
			cpu.Samples[index].CapturedAt = cpu.Samples[index].CapturedAt.UTC()
		}
		normalized.CPU = &cpu
	}
	if value.Digest != nil {
		digest := *value.Digest
		digest.Samples = append([]model.DigestSample{}, value.Digest.Samples...)
		for index := range digest.Samples {
			digest.Samples[index].CapturedAt = digest.Samples[index].CapturedAt.UTC()
		}
		normalized.Digest = &digest
	}
	if value.Signal != nil {
		signal := *value.Signal
		signal.Samples = append([]model.SignalSample{}, value.Signal.Samples...)
		for index := range signal.Samples {
			signal.Samples[index].CapturedAt = signal.Samples[index].CapturedAt.UTC()
		}
		normalized.Signal = &signal
	}
	if value.Attribution != nil {
		attribution := *value.Attribution
		attribution.Rounds = append([]model.AttributionRound{}, value.Attribution.Rounds...)
		for index := range attribution.Rounds {
			normalizeBaselineAttributionRound(&attribution.Rounds[index])
		}
		normalized.Attribution = &attribution
	}
	return normalized
}

func DecodeBaseline(r io.Reader) (model.BaselineReplayRecord, error) {
	var value model.BaselineReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.BaselineReplayRecord{}, err
	}
	normalizeBaselineTimes(&value)
	if err := ValidateBaseline(value); err != nil {
		return model.BaselineReplayRecord{}, err
	}
	return value, nil
}

func normalizeBaselineTimes(value *model.BaselineReplayRecord) {
	for index := range value.SamplingChanges {
		value.SamplingChanges[index].EffectiveAt =
			value.SamplingChanges[index].EffectiveAt.UTC()
	}
	if value.CPU != nil {
		for index := range value.CPU.Samples {
			value.CPU.Samples[index].CapturedAt =
				value.CPU.Samples[index].CapturedAt.UTC()
		}
	}
	if value.Digest != nil {
		for index := range value.Digest.Samples {
			value.Digest.Samples[index].CapturedAt =
				value.Digest.Samples[index].CapturedAt.UTC()
		}
	}
	if value.Signal != nil {
		for index := range value.Signal.Samples {
			value.Signal.Samples[index].CapturedAt =
				value.Signal.Samples[index].CapturedAt.UTC()
		}
	}
	if value.Attribution != nil {
		for index := range value.Attribution.Rounds {
			normalizeBaselineAttributionRound(&value.Attribution.Rounds[index])
		}
	}
}

func normalizeBaselineAttributionRound(round *model.AttributionRound) {
	round.Pre.CapturedAt = round.Pre.CapturedAt.UTC()
	round.Activity.CapturedAt = round.Activity.CapturedAt.UTC()
	round.Post.CapturedAt = round.Post.CapturedAt.UTC()
}

func WriteBaselineFile(path string, value model.BaselineReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeBaseline(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadBaselineFile(path string) (model.BaselineReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.BaselineReplayRecord{}, err
	}
	defer file.Close()
	return DecodeBaseline(file)
}
