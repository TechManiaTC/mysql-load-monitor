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
	ErrUnsupportedSourceSchemaVersion = errors.New("unsupported source record schema version")
	ErrSourceRuleVersionMismatch      = errors.New("source record rule version mismatch")
	ErrInvalidSourceRecord            = errors.New("invalid source replay record")
)

func ValidateSource(value model.SourceReplayRecord) error {
	if value.SchemaVersion != model.SourceSchemaVersion {
		return ErrUnsupportedSourceSchemaVersion
	}
	if value.RuleVersion != model.SourceRuleVersion {
		return ErrSourceRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) ||
		!ValidIdentifier(value.CaptureGeneration) ||
		!ValidIdentifier(value.TargetDatabase) {
		return fmt.Errorf("%w: identity", ErrInvalidSourceRecord)
	}
	if value.RequestedIntervalNS <= 0 || len(value.Samples) == 0 {
		return fmt.Errorf("%w: capture metadata", ErrInvalidSourceRecord)
	}
	var previousSequence uint64
	for _, sample := range value.Samples {
		if sample.Sequence == 0 || sample.Sequence <= previousSequence {
			return fmt.Errorf("%w: sample sequence", ErrInvalidSourceRecord)
		}
		previousSequence = sample.Sequence
		if sample.CapturedAt.IsZero() || sample.MonotonicNS < 0 {
			return fmt.Errorf("%w: sample time", ErrInvalidSourceRecord)
		}
		if sample.ActualIntervalNS != nil && *sample.ActualIntervalNS <= 0 {
			return fmt.Errorf("%w: sample interval", ErrInvalidSourceRecord)
		}
		if !validSourceQuality(sample.Quality) ||
			!validSourceCoverage(sample.Coverage) ||
			!validSourceGeneration(sample.ServerGeneration) ||
			!validSourceCapacity(sample.Capacity) {
			return fmt.Errorf("%w: sample metadata", ErrInvalidSourceRecord)
		}
		if sample.Complete &&
			(sample.ServerGeneration == nil ||
				!sourceCoverageAvailable(sample.Coverage) ||
				!sourceCapacityComplete(sample.Capacity) ||
				sample.GapClues.QueryCacheHits == nil ||
				sample.GapClues.PreparedStatementExecutes == nil) {
			return fmt.Errorf(
				"%w: incomplete sample identity",
				ErrInvalidSourceRecord,
			)
		}
		seen := make(map[sourceObservationKey]struct{}, len(sample.Observations))
		for _, observation := range sample.Observations {
			key, ok := sourceObservationKeyFor(observation)
			if !ok {
				return fmt.Errorf("%w: observation", ErrInvalidSourceRecord)
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("%w: duplicate observation", ErrInvalidSourceRecord)
			}
			seen[key] = struct{}{}
		}
	}
	return nil
}

type sourceObservationKey struct {
	origin   model.SourceOrigin
	threadID uint64
	eventID  uint64
}

func sourceObservationKeyFor(
	observation model.SourceObservation,
) (sourceObservationKey, bool) {
	switch observation.Origin {
	case model.SourceOriginCurrent,
		model.SourceOriginHistory,
		model.SourceOriginHistoryLong:
	default:
		return sourceObservationKey{}, false
	}
	if observation.ThreadID == 0 || observation.EventID == 0 {
		return sourceObservationKey{}, false
	}
	if observation.EndEventID != nil && *observation.EndEventID == 0 {
		return sourceObservationKey{}, false
	}
	if !privacy.ValidTemplate(observation.TemplateID) ||
		!validSourceScope(observation.Scope) ||
		!privacy.ValidSourceIdentity(observation.Source) {
		return sourceObservationKey{}, false
	}
	if observation.ElapsedNS != nil && *observation.ElapsedNS < 0 {
		return sourceObservationKey{}, false
	}
	if !validSourceDigestText(observation) {
		return sourceObservationKey{}, false
	}
	return sourceObservationKey{
		origin:   observation.Origin,
		threadID: observation.ThreadID,
		eventID:  observation.EventID,
	}, true
}

func validSourceDigestText(observation model.SourceObservation) bool {
	switch observation.DigestStatus {
	case model.DigestTemplateAvailable:
		if observation.DigestText == nil {
			return false
		}
		sanitized, status := privacy.SanitizeDigestText(*observation.DigestText, 1024)
		return status == model.DigestTemplateAvailable && sanitized == *observation.DigestText
	case model.DigestTemplateMissing, model.DigestTemplateUnsafe, model.DigestTemplateTruncated, "":
		return observation.DigestText == nil || observation.DigestStatus != ""
	default:
		return false
	}
}

func validSourceScope(value model.SourceScope) bool {
	switch value {
	case model.SourceScopeTargetDatabase,
		model.SourceScopeOtherDatabase,
		model.SourceScopeUnknown:
		return true
	default:
		return false
	}
}

func EncodeSource(w io.Writer, value model.SourceReplayRecord) error {
	if err := ValidateSource(value); err != nil {
		return err
	}
	value.Samples = append([]model.SourceSample{}, value.Samples...)
	for index := range value.Samples {
		value.Samples[index].CapturedAt = value.Samples[index].CapturedAt.UTC()
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func DecodeSource(r io.Reader) (model.SourceReplayRecord, error) {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	var value model.SourceReplayRecord
	if err := decoder.Decode(&value); err != nil {
		return model.SourceReplayRecord{}, fmt.Errorf(
			"%w: json",
			ErrInvalidSourceRecord,
		)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return model.SourceReplayRecord{}, fmt.Errorf(
			"%w: trailing json",
			ErrInvalidSourceRecord,
		)
	}
	for index := range value.Samples {
		value.Samples[index].CapturedAt = value.Samples[index].CapturedAt.UTC()
	}
	if err := ValidateSource(value); err != nil {
		return model.SourceReplayRecord{}, err
	}
	return value, nil
}

func WriteSourceFile(path string, value model.SourceReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeSource(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadSourceFile(path string) (model.SourceReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.SourceReplayRecord{}, err
	}
	defer file.Close()
	return DecodeSource(file)
}

func validSourceQuality(value model.SourceQuality) bool {
	if !validQualityStatus(value.Status) ||
		(value.GapNS != nil && *value.GapNS < 0) {
		return false
	}
	for _, flag := range value.Flags {
		if _, ok := allowedSourceFlags[flag]; !ok {
			return false
		}
	}
	for _, missing := range value.Missing {
		if _, ok := allowedSourceMissing[missing]; !ok {
			return false
		}
	}
	return true
}

func validSourceCoverage(value model.SourceCoverage) bool {
	return validSourceAvailability(value.Current) &&
		validSourceAvailability(value.History) &&
		validSourceAvailability(value.HistoryLong) &&
		validSourceAvailability(value.StatementInstruments) &&
		validSourceAvailability(value.ThreadInstrumentation) &&
		validSourceAvailability(value.ThreadHistory)
}

func sourceCoverageAvailable(value model.SourceCoverage) bool {
	return value.Current == model.SourceAvailabilityAvailable &&
		value.History == model.SourceAvailabilityAvailable &&
		value.HistoryLong == model.SourceAvailabilityAvailable &&
		value.StatementInstruments == model.SourceAvailabilityAvailable &&
		value.ThreadInstrumentation == model.SourceAvailabilityAvailable &&
		value.ThreadHistory == model.SourceAvailabilityAvailable
}

func validSourceAvailability(value model.SourceAvailability) bool {
	switch value {
	case model.SourceAvailabilityAvailable,
		model.SourceAvailabilityPartial,
		model.SourceAvailabilityDisabled,
		model.SourceAvailabilityPermissionDenied,
		model.SourceAvailabilityTimeout,
		model.SourceAvailabilityUnavailable:
		return true
	default:
		return false
	}
}

func validSourceGeneration(value *model.SourceServerGeneration) bool {
	if value == nil {
		return true
	}
	return privacy.ValidServerUUID(value.UUID) &&
		value.StartedAtUnixSeconds >= 0
}

func validSourceCapacity(value model.SourceCapacitySnapshot) bool {
	return value.MaxSQLTextLength == nil || *value.MaxSQLTextLength > 0
}

func sourceCapacityComplete(value model.SourceCapacitySnapshot) bool {
	return value.HistorySize != nil && *value.HistorySize > 0 &&
		value.HistoryLongSize != nil && *value.HistoryLongSize > 0 &&
		value.MaxSQLTextLength != nil && *value.MaxSQLTextLength > 0
}

var allowedSourceFlags = map[string]struct{}{
	model.FlagSamplingGap:                              {},
	model.FlagMonotonicRegression:                      {},
	model.SourceFlagIncompleteBatch:                    {},
	model.SourceFlagHistoryOverlapDeduplicated:         {},
	model.SourceFlagHistoryRingFull:                    {},
	model.SourceFlagHistoryLongRingFull:                {},
	model.SourceFlagQueryCacheHitsIncrement:            {},
	model.SourceFlagPreparedStatementExecutesIncrement: {},
	model.SourceFlagGapClueCounterRegression:           {},
	model.SourceFlagServerGenerationChanged:            {},
	model.SourceFlagEvidenceUnavailable:                {},
	model.SourceFlagCoverageIncomplete:                 {},
	model.SourceFlagSourceConflict:                     {},
	model.SourceFlagTemplateConflict:                   {},
	model.SourceFlagSQLTextMissing:                     {},
}

var allowedSourceMissing = map[string]struct{}{
	model.SourceMissingServerGeneration:            {},
	model.SourceMissingConsumerStatus:              {},
	model.SourceMissingCurrentDisabled:             {},
	model.SourceMissingCurrentPermissionDenied:     {},
	model.SourceMissingCurrentTimeout:              {},
	model.SourceMissingCurrentUnavailable:          {},
	model.SourceMissingHistoryDisabled:             {},
	model.SourceMissingHistoryPermissionDenied:     {},
	model.SourceMissingHistoryTimeout:              {},
	model.SourceMissingHistoryUnavailable:          {},
	model.SourceMissingHistoryLongDisabled:         {},
	model.SourceMissingHistoryLongPermissionDenied: {},
	model.SourceMissingHistoryLongTimeout:          {},
	model.SourceMissingHistoryLongUnavailable:      {},
	model.SourceMissingSQLTextLength:               {},
	model.SourceMissingHistoryCapacity:             {},
	model.SourceMissingHistoryLongCapacity:         {},
	model.SourceMissingQueryCacheHits:              {},
	model.SourceMissingPreparedStatementExecutes:   {},
	model.SourceMissingInstrumentStatus:            {},
	model.SourceMissingStatementInstruments:        {},
	model.SourceMissingThreadStatus:                {},
	model.SourceMissingThreadInstrumentation:       {},
	model.SourceMissingThreadHistory:               {},
}
