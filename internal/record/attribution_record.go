package record

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
)

var (
	ErrUnsupportedAttributionSchemaVersion = errors.New("unsupported attribution record schema version")
	ErrAttributionRuleVersionMismatch      = errors.New("attribution record rule version mismatch")
	ErrInvalidAttributionRecord            = errors.New("invalid attribution replay record")
)

func EncodeAttribution(w io.Writer, value model.AttributionReplayRecord) error {
	if err := ValidateAttribution(value); err != nil {
		return err
	}
	value.Rounds = append([]model.AttributionRound{}, value.Rounds...)
	for index := range value.Rounds {
		normalizeRoundUTC(&value.Rounds[index])
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func DecodeAttribution(r io.Reader) (model.AttributionReplayRecord, error) {
	var value model.AttributionReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.AttributionReplayRecord{}, err
	}
	for index := range value.Rounds {
		normalizeRoundUTC(&value.Rounds[index])
	}
	if err := ValidateAttribution(value); err != nil {
		return model.AttributionReplayRecord{}, err
	}
	return value, nil
}

func ValidateAttribution(value model.AttributionReplayRecord) error {
	if value.SchemaVersion != model.AttributionSchemaVersion {
		return ErrUnsupportedAttributionSchemaVersion
	}
	if value.RuleVersion != model.AttributionRuleVersion {
		return ErrAttributionRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) || !ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidAttributionRecord)
	}
	if value.RequestedIntervalNS <= 0 || len(value.Rounds) == 0 {
		return fmt.Errorf("%w: capture metadata", ErrInvalidAttributionRecord)
	}

	var previousSequence uint64
	for _, round := range value.Rounds {
		if round.Sequence == 0 || round.Sequence <= previousSequence {
			return fmt.Errorf("%w: round sequence", ErrInvalidAttributionRecord)
		}
		previousSequence = round.Sequence
		if !validThreadSnapshot(round.Pre) || !validThreadSnapshot(round.Post) {
			return fmt.Errorf("%w: thread snapshot", ErrInvalidAttributionRecord)
		}
		if !validActivitySnapshot(round.Activity) {
			return fmt.Errorf("%w: activity snapshot", ErrInvalidAttributionRecord)
		}
	}
	return nil
}

func validThreadSnapshot(value model.ThreadSnapshot) bool {
	if value.CapturedAt.IsZero() || value.MonotonicNS < 0 || value.PID <= 0 {
		return false
	}
	if value.ClockTicksPerSecond != nil && *value.ClockTicksPerSecond == 0 {
		return false
	}
	if !validAttributionQuality(value.Quality) {
		return false
	}
	seen := make(map[int]struct{}, len(value.Threads))
	for _, thread := range value.Threads {
		if thread.TID <= 0 {
			return false
		}
		if _, duplicate := seen[thread.TID]; duplicate {
			return false
		}
		seen[thread.TID] = struct{}{}
		switch thread.CounterSource {
		case model.ThreadCounterSchedstat,
			model.ThreadCounterStat,
			model.ThreadCounterUnavailable:
		default:
			return false
		}
		if !validAttributionReasons(thread.Missing) {
			return false
		}
	}
	return true
}

func validActivitySnapshot(value model.ActivitySnapshot) bool {
	if value.CapturedAt.IsZero() || value.MonotonicNS < 0 {
		return false
	}
	if !validAccessState(value.Access) || !validAccessState(value.WaitAccess) {
		return false
	}
	if !validAttributionQuality(value.Quality) {
		return false
	}
	seen := make(map[uint64]struct{}, len(value.Threads))
	for _, thread := range value.Threads {
		if thread.ThreadID == 0 {
			return false
		}
		if _, duplicate := seen[thread.ThreadID]; duplicate {
			return false
		}
		seen[thread.ThreadID] = struct{}{}
		if thread.OSTID != nil && *thread.OSTID <= 0 {
			return false
		}
		if thread.ProcessListID != nil && *thread.ProcessListID == 0 {
			return false
		}
		switch thread.Type {
		case model.ActivityThreadForeground,
			model.ActivityThreadBackground,
			model.ActivityThreadUnknown:
		default:
			return false
		}
		if !validStatementActivities(thread.Statements, false) ||
			!validStatementActivities(thread.History, true) {
			return false
		}
		if !validWaitActivity(thread.Wait) {
			return false
		}
	}
	return true
}

func validStatementActivities(
	statements []model.StatementActivity,
	requireEnded bool,
) bool {
	seenEvents := make(map[uint64]struct{}, len(statements))
	for _, statement := range statements {
		if statement.EventID == 0 ||
			(statement.EndEventID != nil && *statement.EndEventID == 0) ||
			(requireEnded && statement.EndEventID == nil) {
			return false
		}
		if _, duplicate := seenEvents[statement.EventID]; duplicate {
			return false
		}
		seenEvents[statement.EventID] = struct{}{}
		if !privacy.ValidTemplate(statement.TemplateID) {
			return false
		}
		if statement.ElapsedNS != nil && *statement.ElapsedNS < 0 {
			return false
		}
	}
	return true
}

func validWaitActivity(value model.WaitActivity) bool {
	switch value.State {
	case model.WaitStateWaiting:
		return strings.HasPrefix(value.EventTemplate, "wait-event:") &&
			privacy.ValidTemplate(value.EventTemplate)
	case model.WaitStateNotWaiting:
		return value.EventTemplate == ""
	case model.WaitStateUnknown:
		return value.EventTemplate == ""
	default:
		return false
	}
}

func validAttributionQuality(value model.AttributionQuality) bool {
	if !validQualityStatus(value.Status) || value.GapNS != nil && *value.GapNS < 0 {
		return false
	}
	if !validAttributionFlags(value.Flags) || !validAttributionReasons(value.Missing) {
		return false
	}
	return true
}

func validAccessState(value model.AccessState) bool {
	switch value {
	case model.AccessUnavailable,
		model.AccessOK,
		model.AccessPermissionDenied,
		model.AccessTimeout:
		return true
	default:
		return false
	}
}

func validAttributionFlags(values []string) bool {
	for _, value := range values {
		if _, ok := allowedFlags[value]; ok {
			continue
		}
		if _, ok := attributionFlags[value]; !ok {
			return false
		}
	}
	return true
}

func validAttributionReasons(values []string) bool {
	for _, value := range values {
		if _, ok := allowedReasons[value]; ok {
			continue
		}
		if _, ok := attributionReasons[value]; !ok {
			return false
		}
	}
	return true
}

var attributionFlags = map[string]struct{}{
	model.AttributionFlagThreadStatFallback:      {},
	model.AttributionFlagWaitSnapshotMissing:     {},
	model.AttributionFlagWaitAmbiguity:           {},
	model.AttributionFlagEventChanged:            {},
	model.AttributionFlagThreadIdentityChanged:   {},
	model.AttributionFlagNoOSTID:                 {},
	model.AttributionFlagActivitySnapshotMissing: {},
	model.AttributionFlagNestedAmbiguity:         {},
	model.AttributionFlagThreadCounterRegression: {},
	model.AttributionFlagMappingDrift:            {},
}

var attributionReasons = map[string]struct{}{
	model.ReasonThreadDirectoryUnavailable:      {},
	model.ReasonThreadDirectoryPermissionDenied: {},
	model.ReasonThreadStatUnavailable:           {},
	model.ReasonThreadStatPermissionDenied:      {},
	model.ReasonThreadStatInvalid:               {},
	model.ReasonSchedstatUnavailable:            {},
	model.ReasonSchedstatPermissionDenied:       {},
	model.ReasonSchedstatInvalid:                {},
	model.ReasonActivityUnavailable:             {},
	model.ReasonActivityPermissionDenied:        {},
	model.ReasonActivityInvalid:                 {},
	model.ReasonWaitUnavailable:                 {},
	model.ReasonWaitPermissionDenied:            {},
	model.ReasonWaitInvalid:                     {},
}

func normalizeRoundUTC(round *model.AttributionRound) {
	round.Pre.CapturedAt = round.Pre.CapturedAt.UTC()
	round.Activity.CapturedAt = round.Activity.CapturedAt.UTC()
	round.Post.CapturedAt = round.Post.CapturedAt.UTC()
}

func WriteAttributionFile(path string, value model.AttributionReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeAttribution(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadAttributionFile(path string) (model.AttributionReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.AttributionReplayRecord{}, err
	}
	defer file.Close()
	return DecodeAttribution(file)
}
