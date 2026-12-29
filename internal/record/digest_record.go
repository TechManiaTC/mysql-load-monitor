package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

var (
	ErrUnsupportedDigestSchemaVersion = errors.New("unsupported digest record schema version")
	ErrDigestRuleVersionMismatch      = errors.New("digest record rule version mismatch")
	ErrInvalidDigestRecord            = errors.New("invalid digest replay record")
)

func ValidateDigest(value model.DigestReplayRecord) error {
	if value.SchemaVersion != model.DigestSchemaVersion {
		return ErrUnsupportedDigestSchemaVersion
	}
	if value.RuleVersion != model.DigestRuleVersion {
		return ErrDigestRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) ||
		!ValidIdentifier(value.TargetDatabase) {
		return fmt.Errorf("%w: identity", ErrInvalidDigestRecord)
	}
	if value.RequestedIntervalNS <= 0 || len(value.Samples) == 0 {
		return fmt.Errorf("%w: capture metadata", ErrInvalidDigestRecord)
	}
	var previousSequence uint64
	for _, sample := range value.Samples {
		if sample.Sequence == 0 || sample.Sequence <= previousSequence {
			return fmt.Errorf("%w: sample sequence", ErrInvalidDigestRecord)
		}
		previousSequence = sample.Sequence
		if sample.CapturedAt.IsZero() || sample.MonotonicNS < 0 {
			return fmt.Errorf("%w: sample time", ErrInvalidDigestRecord)
		}
		if sample.ActualIntervalNS != nil && *sample.ActualIntervalNS <= 0 {
			return fmt.Errorf("%w: sample interval", ErrInvalidDigestRecord)
		}
		if !validQualityStatus(sample.Quality.Status) ||
			!validDigestFlags(sample.Quality.Flags) ||
			!validDigestReasons(sample.Quality.Missing) ||
			(sample.Quality.GapNS != nil && *sample.Quality.GapNS < 0) {
			return fmt.Errorf("%w: quality", ErrInvalidDigestRecord)
		}
		if sample.ServerGeneration != nil &&
			(!privacy.ValidServerUUID(sample.ServerGeneration.UUID) ||
				sample.ServerGeneration.StartedAtUnixSeconds < 0) {
			return fmt.Errorf("%w: server generation", ErrInvalidDigestRecord)
		}
		if sample.ServerTimeUnixUS != nil && *sample.ServerTimeUnixUS <= 0 {
			return fmt.Errorf("%w: server time", ErrInvalidDigestRecord)
		}
		if sample.Capacity.MaxDigestLength != nil &&
			*sample.Capacity.MaxDigestLength == 0 {
			return fmt.Errorf("%w: capacity", ErrInvalidDigestRecord)
		}
		seenKeys := make(map[digestRecordKey]struct{}, len(sample.Entries))
		for _, entry := range sample.Entries {
			key, valid := digestEntryKey(entry, sample.Capacity.MaxDigestLength)
			if !valid {
				return fmt.Errorf("%w: entry", ErrInvalidDigestRecord)
			}
			if _, exists := seenKeys[key]; exists {
				return fmt.Errorf("%w: duplicate digest key", ErrInvalidDigestRecord)
			}
			seenKeys[key] = struct{}{}
		}
	}
	return nil
}

type digestRecordKey struct {
	common   bool
	scope    model.DigestScope
	database string
	digest   string
}

func digestEntryKey(
	entry model.DigestEntry,
	maxDigestLength *uint64,
) (digestRecordKey, bool) {
	if entry.Digest == nil {
		if entry.Scope != model.DigestScopeUnknown ||
			entry.Database != nil ||
			entry.TemplateStatus != model.DigestTemplateNotApplicable ||
			entry.Template != nil {
			return digestRecordKey{}, false
		}
		return digestRecordKey{common: true}, true
	}
	normalized, ok := privacy.NormalizeMySQLDigest(*entry.Digest)
	if !ok || normalized != *entry.Digest {
		return digestRecordKey{}, false
	}
	key := digestRecordKey{scope: entry.Scope, digest: normalized}
	switch entry.Scope {
	case model.DigestScopeTarget, model.DigestScopeUnknown:
		if entry.Database != nil {
			return digestRecordKey{}, false
		}
	case model.DigestScopeOther:
		if entry.Database == nil {
			return digestRecordKey{}, false
		}
		label, valid := privacy.SafeDatabaseLabel(*entry.Database)
		if !valid || label != *entry.Database {
			return digestRecordKey{}, false
		}
		key.database = label
	default:
		return digestRecordKey{}, false
	}
	if !validDigestTemplate(entry, maxDigestLength) {
		return digestRecordKey{}, false
	}
	return key, true
}

func EncodeDigest(w io.Writer, value model.DigestReplayRecord) error {
	if err := ValidateDigest(value); err != nil {
		return err
	}
	value.Samples = append([]model.DigestSample{}, value.Samples...)
	for index := range value.Samples {
		value.Samples[index].CapturedAt = value.Samples[index].CapturedAt.UTC()
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func DecodeDigest(r io.Reader) (model.DigestReplayRecord, error) {
	var value model.DigestReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.DigestReplayRecord{}, err
	}
	for index := range value.Samples {
		value.Samples[index].CapturedAt = value.Samples[index].CapturedAt.UTC()
	}
	if err := ValidateDigest(value); err != nil {
		return model.DigestReplayRecord{}, err
	}
	return value, nil
}

func WriteDigestFile(path string, value model.DigestReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeDigest(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadDigestFile(path string) (model.DigestReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.DigestReplayRecord{}, err
	}
	defer file.Close()
	return DecodeDigest(file)
}

func validDigestTemplate(
	entry model.DigestEntry,
	maxDigestLength *uint64,
) bool {
	switch entry.TemplateStatus {
	case model.DigestTemplateAvailable:
		if entry.Template == nil ||
			maxDigestLength == nil ||
			*maxDigestLength == 0 {
			return false
		}
		sanitized, status := privacy.SanitizeDigestText(
			*entry.Template,
			*maxDigestLength,
		)
		return status == model.DigestTemplateAvailable && sanitized == *entry.Template
	case model.DigestTemplateMissing,
		model.DigestTemplateUnsafe,
		model.DigestTemplateTruncated:
		return entry.Template == nil
	default:
		return false
	}
}

func validDigestFlags(flags []string) bool {
	for _, flag := range flags {
		if _, ok := allowedDigestFlags[flag]; !ok {
			return false
		}
	}
	return true
}

func validDigestReasons(reasons []string) bool {
	for _, reason := range reasons {
		if _, ok := allowedDigestReasons[reason]; !ok {
			return false
		}
	}
	return true
}

var allowedDigestFlags = map[string]struct{}{
	model.DigestFlagCounterRegression:                 {},
	model.DigestFlagMonotonicRegression:               {},
	model.DigestFlagSamplingGap:                       {},
	model.DigestFlagIncompleteSnapshot:                {},
	model.DigestFlagServerGenerationChanged:           {},
	model.DigestFlagBaselineRebuilt:                   {},
	model.DigestFlagTemplateMissing:                   {},
	model.DigestFlagTemplateFirstObserved:             {},
	model.DigestFlagGapClueCounterRegression:          {},
	model.DigestFlagSummaryCapacityReached:            {},
	model.DigestFlagDigestOverflowObserved:            {},
	model.DigestFlagQueryCacheHitsIncrement:           {},
	model.DigestFlagPreparedStatementExecuteIncrement: {},
	model.DigestFlagDigestLostIncrement:               {},
}

var allowedDigestReasons = map[string]struct{}{
	model.DigestReasonServerGenerationUnavailable:           {},
	model.DigestReasonTemplateDictionaryUnavailable:         {},
	model.DigestReasonQueryCacheHitsUnavailable:             {},
	model.DigestReasonPreparedStatementExecutesUnavailable:  {},
	model.DigestReasonDigestLostUnavailable:                 {},
	model.DigestReasonSummaryUnavailable:                    {},
	model.DigestReasonSummaryDisabled:                       {},
	model.DigestReasonServerGenerationChangedDuringSnapshot: {},
	model.DigestReasonDigestTextLimitUnavailable:            {},
	model.DigestReasonCapacityUnavailable:                   {},
}
