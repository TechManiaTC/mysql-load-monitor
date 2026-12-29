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
	ErrUnsupportedSignalSchemaVersion = errors.New("unsupported signal record schema version")
	ErrSignalRuleVersionMismatch      = errors.New("signal record rule version mismatch")
	ErrInvalidSignalRecord            = errors.New("invalid signal replay record")
)

func EncodeSignal(w io.Writer, value model.SignalReplayRecord) error {
	if err := ValidateSignal(value); err != nil {
		return err
	}
	value.Samples = append([]model.SignalSample{}, value.Samples...)
	for i := range value.Samples {
		value.Samples[i].CapturedAt = value.Samples[i].CapturedAt.UTC()
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func DecodeSignal(r io.Reader) (model.SignalReplayRecord, error) {
	var value model.SignalReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.SignalReplayRecord{}, err
	}
	for i := range value.Samples {
		value.Samples[i].CapturedAt = value.Samples[i].CapturedAt.UTC()
	}
	if err := ValidateSignal(value); err != nil {
		return model.SignalReplayRecord{}, err
	}
	return value, nil
}

func ValidateSignal(value model.SignalReplayRecord) error {
	if value.SchemaVersion != model.SignalSchemaVersion {
		return ErrUnsupportedSignalSchemaVersion
	}
	if value.RuleVersion != model.SignalRuleVersion {
		return ErrSignalRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) || !ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidSignalRecord)
	}
	if value.RequestedIntervalNS <= 0 || len(value.Samples) == 0 {
		return fmt.Errorf("%w: capture metadata", ErrInvalidSignalRecord)
	}

	var previousSequence uint64
	for _, sample := range value.Samples {
		if sample.Sequence == 0 || sample.Sequence <= previousSequence {
			return fmt.Errorf("%w: sample sequence", ErrInvalidSignalRecord)
		}
		previousSequence = sample.Sequence
		if sample.CapturedAt.IsZero() || sample.MonotonicNS < 0 {
			return fmt.Errorf("%w: sample time", ErrInvalidSignalRecord)
		}
		if sample.ActualIntervalNS != nil && *sample.ActualIntervalNS <= 0 {
			return fmt.Errorf("%w: sample interval", ErrInvalidSignalRecord)
		}
		if sample.Quality.GapNS != nil && *sample.Quality.GapNS < 0 {
			return fmt.Errorf("%w: sample gap", ErrInvalidSignalRecord)
		}
		if sample.ServerGeneration != "" && !ValidIdentifier(sample.ServerGeneration) {
			return fmt.Errorf("%w: server generation", ErrInvalidSignalRecord)
		}
		if !validQualityStatus(sample.Quality.Status) ||
			!validSignalFlags(sample.Quality.Flags) ||
			!validSignalReasons(sample.Quality.Missing) ||
			!validSignalSources(sample.Sources) {
			return fmt.Errorf("%w: quality", ErrInvalidSignalRecord)
		}
		if err := validateSignalTransactions(sample.Transactions); err != nil {
			return err
		}
		if err := validateSignalLockWaits(sample.RowLockWaits); err != nil {
			return err
		}
		if err := validateSignalMetadata(sample.MetadataLocks); err != nil {
			return err
		}
	}
	return nil
}

func validateSignalTransactions(values []model.SignalTransaction) error {
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if !ValidIdentifier(value.ID) {
			return fmt.Errorf("%w: transaction id", ErrInvalidSignalRecord)
		}
		if _, exists := seen[value.ID]; exists {
			return fmt.Errorf("%w: duplicate transaction id", ErrInvalidSignalRecord)
		}
		seen[value.ID] = struct{}{}
		if !validTransactionState(value.State) ||
			!validConnectionState(value.ConnectionState) {
			return fmt.Errorf("%w: transaction state", ErrInvalidSignalRecord)
		}
		if value.WaitDurationNS != nil && *value.WaitDurationNS < 0 {
			return fmt.Errorf("%w: wait duration", ErrInvalidSignalRecord)
		}
	}
	return nil
}

func validateSignalLockWaits(values []model.SignalLockWait) error {
	for _, value := range values {
		if !ValidIdentifier(value.WaitingTransactionID) ||
			!ValidIdentifier(value.BlockingTransactionID) {
			return fmt.Errorf("%w: lock wait id", ErrInvalidSignalRecord)
		}
	}
	return nil
}

func validateSignalMetadata(values []model.SignalMetadataObject) error {
	for _, value := range values {
		if _, ok := allowedMetadataObjectTypes[value.ObjectType]; !ok {
			return fmt.Errorf("%w: metadata object type", ErrInvalidSignalRecord)
		}
		if value.Schema != "" && !ValidIdentifier(value.Schema) {
			return fmt.Errorf("%w: metadata schema", ErrInvalidSignalRecord)
		}
		if value.Name != "" && !ValidIdentifier(value.Name) {
			return fmt.Errorf("%w: metadata object", ErrInvalidSignalRecord)
		}
		if value.OpaqueID != "" && !ValidIdentifier(value.OpaqueID) {
			return fmt.Errorf("%w: metadata opaque id", ErrInvalidSignalRecord)
		}
		if err := validateMetadataCounts(value.Pending); err != nil {
			return err
		}
		if err := validateMetadataCounts(value.Granted); err != nil {
			return err
		}
	}
	return nil
}

func validateMetadataCounts(values []model.SignalMetadataLockCount) error {
	for _, value := range values {
		if _, ok := allowedMetadataLockTypes[value.LockType]; !ok {
			return fmt.Errorf("%w: metadata lock type", ErrInvalidSignalRecord)
		}
		if _, ok := allowedMetadataLockDurations[value.LockDuration]; !ok {
			return fmt.Errorf("%w: metadata lock duration", ErrInvalidSignalRecord)
		}
		if value.Count == 0 {
			return fmt.Errorf("%w: metadata lock count", ErrInvalidSignalRecord)
		}
	}
	return nil
}

func validSignalSources(sources model.SignalSources) bool {
	return validSignalSource(sources.GlobalStatus) &&
		(sources.InnodbIO == "" || validSignalSource(sources.InnodbIO)) &&
		validSignalSource(sources.Transactions) &&
		validSignalSource(sources.LockWaits) &&
		validSignalSource(sources.Processlist) &&
		validSignalSource(sources.MetadataLocks)
}

func validSignalSource(state model.SignalSourceState) bool {
	switch state {
	case model.SignalSourceAvailable,
		model.SignalSourcePartial,
		model.SignalSourceDisabled,
		model.SignalSourcePermissionDenied,
		model.SignalSourceTimeout,
		model.SignalSourceUnavailable:
		return true
	default:
		return false
	}
}

func validTransactionState(state model.TransactionLockState) bool {
	switch state {
	case model.TransactionRunning,
		model.TransactionLockWait,
		model.TransactionRollingBack,
		model.TransactionCommitting,
		model.TransactionOther:
		return true
	default:
		return false
	}
}

func validConnectionState(state model.TransactionConnectionState) bool {
	switch state {
	case model.ConnectionActive, model.ConnectionIdle, model.ConnectionUnknown:
		return true
	default:
		return false
	}
}

func validSignalFlags(flags []string) bool {
	for _, flag := range flags {
		if _, ok := allowedSignalFlags[flag]; !ok {
			return false
		}
	}
	return true
}

func validSignalReasons(reasons []string) bool {
	for _, reason := range reasons {
		if _, ok := allowedSignalReasons[reason]; !ok {
			return false
		}
	}
	return true
}

var allowedSignalFlags = map[string]struct{}{
	model.FlagSamplingGap:                 {},
	model.FlagMonotonicRegression:         {},
	model.FlagServerGenerationChanged:     {},
	model.FlagConnectionRefusalRegression: {},
	model.FlagInnodbIOCounterRegression:   {},
}

var allowedSignalReasons = map[string]struct{}{
	model.ReasonGlobalStatusUnavailable:                 {},
	model.ReasonGlobalStatusPermissionDenied:            {},
	model.ReasonGlobalStatusTimeout:                     {},
	model.ReasonTransactionsUnavailable:                 {},
	model.ReasonTransactionsPermissionDenied:            {},
	model.ReasonTransactionsTimeout:                     {},
	model.ReasonLockWaitsUnavailable:                    {},
	model.ReasonLockWaitsPermissionDenied:               {},
	model.ReasonLockWaitsTimeout:                        {},
	model.ReasonProcesslistUnavailable:                  {},
	model.ReasonProcesslistPermissionDenied:             {},
	model.ReasonProcesslistTimeout:                      {},
	model.ReasonMetadataLocksUnavailable:                {},
	model.ReasonMetadataLocksPermissionDenied:           {},
	model.ReasonMetadataLocksDisabled:                   {},
	model.ReasonMetadataLocksTimeout:                    {},
	model.ReasonServerGenerationUnavailable:             {},
	model.ReasonMaxConnectionsUnavailable:               {},
	model.ReasonUptimeUnavailable:                       {},
	model.ReasonThreadsConnectedUnavailable:             {},
	model.ReasonThreadsRunningUnavailable:               {},
	model.ReasonRowLockCurrentWaitsUnavailable:          {},
	model.ReasonConnectionRefusalCounterUnavailable:     {},
	model.ReasonConnectionMappingIncomplete:             {},
	model.ReasonInnodbDataReadUnavailable:               {},
	model.ReasonInnodbDataReadsUnavailable:              {},
	model.ReasonInnodbDataWrittenUnavailable:            {},
	model.ReasonInnodbDataWritesUnavailable:             {},
	model.ReasonInnodbLogWaitsUnavailable:               {},
	model.ReasonInnodbLogWriteRequestsUnavailable:       {},
	model.ReasonInnodbLogWritesUnavailable:              {},
	model.ReasonInnodbBufferPoolWaitFreeUnavailable:     {},
	model.ReasonInnodbBufferPoolReadRequestsUnavailable: {},
	model.ReasonInnodbBufferPoolReadsUnavailable:        {},
	model.ReasonInnodbDataPendingReadsUnavailable:       {},
	model.ReasonInnodbDataPendingWritesUnavailable:      {},
	model.ReasonInnodbOSLogPendingFsyncsUnavailable:     {},
	model.ReasonInnodbOSLogPendingWritesUnavailable:     {},
	model.ReasonInnodbIOUnavailable:                     {},
	model.ReasonInnodbIOPermissionDenied:                {},
	model.ReasonInnodbIOTimeout:                         {},
	model.ReasonInnodbIOComparisonUnavailable:           {},
}

var allowedMetadataObjectTypes = map[string]struct{}{
	"GLOBAL":          {},
	"SCHEMA":          {},
	"TABLE":           {},
	"FUNCTION":        {},
	"PROCEDURE":       {},
	"USER_LEVEL_LOCK": {},
	"COMMIT":          {},
	"OTHER":           {},
}

var allowedMetadataLockTypes = map[string]struct{}{
	"SHARED_READ":          {},
	"SHARED_WRITE":         {},
	"SHARED_READ_ONLY":     {},
	"SHARED_NO_WRITE":      {},
	"SHARED_NO_READ_WRITE": {},
	"EXCLUSIVE":            {},
	"INTENTION_EXCLUSIVE":  {},
	"OTHER":                {},
}

var allowedMetadataLockDurations = map[string]struct{}{
	"STATEMENT":   {},
	"TRANSACTION": {},
	"EXPLICIT":    {},
	"SESSION":     {},
	"OTHER":       {},
}

func WriteSignalFile(path string, value model.SignalReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeSignal(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadSignalFile(path string) (model.SignalReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.SignalReplayRecord{}, err
	}
	defer file.Close()
	return DecodeSignal(file)
}
