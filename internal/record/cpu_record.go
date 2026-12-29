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
)

var (
	ErrUnsupportedSchemaVersion = errors.New("unsupported cpu record schema version")
	ErrRuleVersionMismatch      = errors.New("cpu record rule version mismatch")
	ErrInvalidCPURecord         = errors.New("invalid cpu replay record")
)

func EncodeCPU(w io.Writer, value model.CPUReplayRecord) error {
	if err := ValidateCPU(value); err != nil {
		return err
	}
	value.Samples = append([]model.CPUSample{}, value.Samples...)
	for i := range value.Samples {
		value.Samples[i].CapturedAt = value.Samples[i].CapturedAt.UTC()
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func DecodeCPU(r io.Reader) (model.CPUReplayRecord, error) {
	var value model.CPUReplayRecord
	if err := json.NewDecoder(r).Decode(&value); err != nil {
		return model.CPUReplayRecord{}, err
	}
	for i := range value.Samples {
		value.Samples[i].CapturedAt = value.Samples[i].CapturedAt.UTC()
	}
	if err := ValidateCPU(value); err != nil {
		return model.CPUReplayRecord{}, err
	}
	return value, nil
}

func ValidateCPU(value model.CPUReplayRecord) error {
	if value.SchemaVersion != model.CPUSchemaVersion {
		return ErrUnsupportedSchemaVersion
	}
	if value.RuleVersion != model.CPURuleVersion {
		return ErrRuleVersionMismatch
	}
	if !ValidIdentifier(value.InstanceID) || !ValidIdentifier(value.CaptureGeneration) {
		return fmt.Errorf("%w: identity", ErrInvalidCPURecord)
	}
	if value.RequestedIntervalNS <= 0 || len(value.Samples) == 0 {
		return fmt.Errorf("%w: capture metadata", ErrInvalidCPURecord)
	}

	var previousSequence uint64
	for _, sample := range value.Samples {
		if sample.Sequence == 0 || sample.Sequence <= previousSequence {
			return fmt.Errorf("%w: sample sequence", ErrInvalidCPURecord)
		}
		previousSequence = sample.Sequence
		if sample.CapturedAt.IsZero() || sample.MonotonicNS < 0 {
			return fmt.Errorf("%w: sample time", ErrInvalidCPURecord)
		}
		if sample.ActualIntervalNS != nil && *sample.ActualIntervalNS <= 0 {
			return fmt.Errorf("%w: sample interval", ErrInvalidCPURecord)
		}
		if sample.Quality.GapNS != nil && *sample.Quality.GapNS < 0 {
			return fmt.Errorf("%w: sample gap", ErrInvalidCPURecord)
		}
		if !validQualityStatus(sample.Quality.Status) ||
			!validFlags(sample.Quality.Flags) ||
			!validReasons(sample.Quality.Missing) ||
			!validReasons(sample.Capacity.Missing) {
			return fmt.Errorf("%w: quality", ErrInvalidCPURecord)
		}
		if !validHostSample(sample.Host) ||
			!validProcessSample(sample.Target) ||
			!validCapacitySample(sample.Capacity) {
			return fmt.Errorf("%w: sample values", ErrInvalidCPURecord)
		}
	}
	return nil
}

func ValidIdentifier(value string) bool {
	if value == "" || len(value) > 128 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') ||
			(r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') ||
			r == '.' || r == '_' || r == ':' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func validHostSample(host model.HostCPUSnapshot) bool {
	if host.BootID != nil && !ValidIdentifier(*host.BootID) {
		return false
	}
	if host.ClockTicksPerSecond != nil && *host.ClockTicksPerSecond == 0 {
		return false
	}
	return host.LogicalCPUs == nil || *host.LogicalCPUs > 0
}

func validProcessSample(process model.TargetProcessSnapshot) bool {
	return process.PID > 0
}

func validCapacitySample(capacity model.CapacitySnapshot) bool {
	switch capacity.CgroupVersion {
	case "", "1", "2":
	default:
		return false
	}
	if capacity.AffinityCPUs != nil && *capacity.AffinityCPUs == 0 {
		return false
	}
	if capacity.CPUSetCPUs != nil && *capacity.CPUSetCPUs == 0 {
		return false
	}
	return capacity.QuotaCores == nil || *capacity.QuotaCores > 0
}

func validQualityStatus(status model.QualityStatus) bool {
	switch status {
	case model.QualityOK,
		model.QualityPartial,
		model.QualityUnavailable,
		model.QualityInvalid:
		return true
	default:
		return false
	}
}

func validFlags(flags []string) bool {
	for _, flag := range flags {
		if _, ok := allowedFlags[flag]; !ok {
			return false
		}
	}
	return true
}

func validReasons(reasons []string) bool {
	for _, reason := range reasons {
		if _, ok := allowedReasons[reason]; !ok {
			return false
		}
	}
	return true
}

var allowedFlags = map[string]struct{}{
	model.FlagAccountingMismatch:          {},
	model.FlagProcessRestarted:            {},
	model.FlagBootGenerationChanged:       {},
	model.FlagProcessCounterRegression:    {},
	model.FlagHostCounterRegression:       {},
	model.FlagThrottlingCounterRegression: {},
	model.FlagMonotonicRegression:         {},
	model.FlagSamplingGap:                 {},
	model.FlagCapacityChanged:             {},
	model.FlagClockTickChanged:            {},
}

var allowedReasons = map[string]struct{}{
	model.ReasonBootIDUnavailable:                {},
	model.ReasonBootIDPermissionDenied:           {},
	model.ReasonBootIDInvalid:                    {},
	model.ReasonClockTicksUnavailable:            {},
	model.ReasonClockTicksPermissionDenied:       {},
	model.ReasonClockTicksInvalid:                {},
	model.ReasonHostStatUnavailable:              {},
	model.ReasonHostStatPermissionDenied:         {},
	model.ReasonHostStatInvalid:                  {},
	model.ReasonTargetProcessUnavailable:         {},
	model.ReasonTargetProcessPermissionDenied:    {},
	model.ReasonTargetProcessInvalid:             {},
	model.ReasonAffinityUnavailable:              {},
	model.ReasonAffinityPermissionDenied:         {},
	model.ReasonAffinityInvalid:                  {},
	model.ReasonCgroupUnavailable:                {},
	model.ReasonCgroupPermissionDenied:           {},
	model.ReasonCgroupQuotaUnavailable:           {},
	model.ReasonCgroupQuotaPermissionDenied:      {},
	model.ReasonCgroupQuotaIncomplete:            {},
	model.ReasonCgroupQuotaInvalid:               {},
	model.ReasonCgroupThrottlingUnavailable:      {},
	model.ReasonCgroupThrottlingPermissionDenied: {},
	model.ReasonCgroupThrottlingInvalid:          {},
	model.ReasonCPUSetUnavailable:                {},
	model.ReasonCPUSetPermissionDenied:           {},
	model.ReasonCPUSetInvalid:                    {},
}

func WriteCPUFile(path string, value model.CPUReplayRecord) error {
	var buffer bytes.Buffer
	if err := EncodeCPU(&buffer, value); err != nil {
		return err
	}
	return os.WriteFile(path, buffer.Bytes(), 0o600)
}

func ReadCPUFile(path string) (model.CPUReplayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return model.CPUReplayRecord{}, err
	}
	defer file.Close()
	return DecodeCPU(file)
}
