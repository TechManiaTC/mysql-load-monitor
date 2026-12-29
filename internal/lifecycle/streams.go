package lifecycle

import (
	"fmt"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

type normalizedStreams struct {
	CPU                []model.CPUSample
	Digest             []model.DigestSample
	Signal             []model.SignalSample
	Source             []model.SourceSample
	Attribution        []model.AttributionRound
	CPUOrigins         []streamOrigin
	DigestOrigins      []streamOrigin
	SignalOrigins      []streamOrigin
	AttributionOrigins []streamOrigin
}

type streamOrigin struct {
	GapEpoch          int
	CaptureGeneration string
}

func normalizeStreams(
	batches []Batch,
	gapEpochs []int,
) normalizedStreams {
	streams := normalizedStreams{}
	var cpuSequence, digestSequence, signalSequence, sourceSequence, attributionSequence uint64
	cpuLastEpoch, digestLastEpoch, signalLastEpoch, sourceLastEpoch, attributionLastEpoch := -1, -1, -1, -1, -1
	var cpuPreviousMono, digestPreviousMono, signalPreviousMono, sourcePreviousMono int64
	hasCPUPrevious, hasDigestPrevious, hasSignalPrevious, hasSourcePrevious := false, false, false, false
	cpuForceGap, digestForceGap, signalForceGap := false, false, false
	sourceForceGap, attributionForceGap := false, false
	for index, batch := range batches {
		if batch.Observations == nil {
			continue
		}
		observations := batch.Observations
		if observations.CPU != nil {
			sample := cloneCPUSample(*observations.CPU)
			if !validCPUSample(sample) {
				cpuForceGap = true
			} else {
				cpuSequence++
				gap := cpuLastEpoch >= 0 &&
					(gapEpochs[index] != cpuLastEpoch || cpuForceGap)
				cpuForceGap = false
				if gap {
					cpuSequence++
					addCPUQualityFlag(&sample.Quality, model.FlagSamplingGap)
				}
				sample.Sequence = cpuSequence
				if hasCPUPrevious && sample.MonotonicNS > cpuPreviousMono {
					intervalNS := sample.MonotonicNS - cpuPreviousMono
					sample.ActualIntervalNS = &intervalNS
				} else if hasCPUPrevious {
					sample.ActualIntervalNS = nil
				}
				streams.CPU = append(streams.CPU, sample)
				streams.CPUOrigins = append(
					streams.CPUOrigins,
					streamOrigin{
						GapEpoch:          gapEpochs[index],
						CaptureGeneration: batch.CaptureGeneration,
					},
				)
				cpuLastEpoch = gapEpochs[index]
				cpuPreviousMono = sample.MonotonicNS
				hasCPUPrevious = true
			}
		}
		if observations.Digest != nil {
			sample := cloneDigestSample(*observations.Digest)
			if !validDigestSample(sample) {
				digestForceGap = true
			} else {
				digestSequence++
				gap := digestLastEpoch >= 0 &&
					(gapEpochs[index] != digestLastEpoch || digestForceGap)
				digestForceGap = false
				if gap {
					digestSequence++
					addDigestQualityFlag(&sample.Quality, model.DigestFlagSamplingGap)
				}
				sample.Sequence = digestSequence
				if hasDigestPrevious && sample.MonotonicNS > digestPreviousMono {
					intervalNS := sample.MonotonicNS - digestPreviousMono
					sample.ActualIntervalNS = &intervalNS
				} else if hasDigestPrevious {
					sample.ActualIntervalNS = nil
				}
				streams.Digest = append(streams.Digest, sample)
				streams.DigestOrigins = append(
					streams.DigestOrigins,
					streamOrigin{
						GapEpoch:          gapEpochs[index],
						CaptureGeneration: batch.CaptureGeneration,
					},
				)
				digestLastEpoch = gapEpochs[index]
				digestPreviousMono = sample.MonotonicNS
				hasDigestPrevious = true
			}
		}
		if observations.Signal != nil {
			sample := cloneSignalSample(*observations.Signal)
			if !validSignalSample(sample) {
				signalForceGap = true
			} else {
				signalSequence++
				gap := signalLastEpoch >= 0 &&
					(gapEpochs[index] != signalLastEpoch || signalForceGap)
				signalForceGap = false
				if gap {
					signalSequence++
					addSignalQualityFlag(&sample.Quality, model.FlagSamplingGap)
				}
				sample.Sequence = signalSequence
				if hasSignalPrevious && sample.MonotonicNS > signalPreviousMono {
					intervalNS := sample.MonotonicNS - signalPreviousMono
					sample.ActualIntervalNS = &intervalNS
				} else if hasSignalPrevious {
					sample.ActualIntervalNS = nil
				}
				streams.Signal = append(streams.Signal, sample)
				streams.SignalOrigins = append(
					streams.SignalOrigins,
					streamOrigin{
						GapEpoch:          gapEpochs[index],
						CaptureGeneration: batch.CaptureGeneration,
					},
				)
				signalLastEpoch = gapEpochs[index]
				signalPreviousMono = sample.MonotonicNS
				hasSignalPrevious = true
			}
		}
		if observations.Source != nil {
			sample := cloneSourceSample(*observations.Source)
			if !validSourceSample(sample) {
				sourceForceGap = true
			} else {
				sourceSequence++
				gap := sourceLastEpoch >= 0 &&
					(gapEpochs[index] != sourceLastEpoch || sourceForceGap)
				sourceForceGap = false
				if gap {
					sourceSequence++
					addSourceQualityFlag(&sample.Quality, model.FlagSamplingGap)
				}
				sample.Sequence = sourceSequence
				if hasSourcePrevious && sample.MonotonicNS > sourcePreviousMono {
					intervalNS := sample.MonotonicNS - sourcePreviousMono
					sample.ActualIntervalNS = &intervalNS
				} else if hasSourcePrevious {
					sample.ActualIntervalNS = nil
				}
				streams.Source = append(streams.Source, sample)
				sourceLastEpoch = gapEpochs[index]
				sourcePreviousMono = sample.MonotonicNS
				hasSourcePrevious = true
			}
		}
		if observations.Attribution != nil {
			round := cloneAttributionRound(*observations.Attribution)
			if !validAttributionRound(round) {
				attributionForceGap = true
			} else {
				attributionSequence++
				gap := attributionLastEpoch >= 0 &&
					(gapEpochs[index] != attributionLastEpoch || attributionForceGap)
				attributionForceGap = false
				if gap {
					attributionSequence++
					addAttributionQualityFlag(&round.Pre.Quality, model.FlagSamplingGap)
					addAttributionQualityFlag(&round.Activity.Quality, model.FlagSamplingGap)
					addAttributionQualityFlag(&round.Post.Quality, model.FlagSamplingGap)
				}
				round.Sequence = attributionSequence
				streams.Attribution = append(streams.Attribution, round)
				streams.AttributionOrigins = append(
					streams.AttributionOrigins,
					streamOrigin{
						GapEpoch:          gapEpochs[index],
						CaptureGeneration: batch.CaptureGeneration,
					},
				)
				attributionLastEpoch = gapEpochs[index]
			}
		}
	}
	return streams
}

const lifecycleValidationTargetDatabase = "lifecycle_validation"

func validCPUSample(sample model.CPUSample) bool {
	return record.ValidateCPU(model.CPUReplayRecord{
		SchemaVersion:       model.CPUSchemaVersion,
		RuleVersion:         model.CPURuleVersion,
		InstanceID:          "lifecycle-validation",
		CaptureGeneration:   "lifecycle-validation",
		RequestedIntervalNS: int64(time.Second),
		Samples:             []model.CPUSample{sample},
	}) == nil
}

func validDigestSample(sample model.DigestSample) bool {
	return record.ValidateDigest(model.DigestReplayRecord{
		SchemaVersion:       model.DigestSchemaVersion,
		RuleVersion:         model.DigestRuleVersion,
		InstanceID:          "lifecycle-validation",
		CaptureGeneration:   "lifecycle-validation",
		TargetDatabase:      lifecycleValidationTargetDatabase,
		RequestedIntervalNS: int64(10 * time.Second),
		Samples:             []model.DigestSample{sample},
	}) == nil
}

func validSignalSample(sample model.SignalSample) bool {
	return record.ValidateSignal(model.SignalReplayRecord{
		SchemaVersion:       model.SignalSchemaVersion,
		RuleVersion:         model.SignalRuleVersion,
		InstanceID:          "lifecycle-validation",
		CaptureGeneration:   "lifecycle-validation",
		RequestedIntervalNS: int64(5 * time.Second),
		Samples:             []model.SignalSample{sample},
	}) == nil
}

func validSourceSample(sample model.SourceSample) bool {
	return record.ValidateSource(model.SourceReplayRecord{
		SchemaVersion:       model.SourceSchemaVersion,
		RuleVersion:         model.SourceRuleVersion,
		InstanceID:          "lifecycle-validation",
		CaptureGeneration:   "lifecycle-validation",
		TargetDatabase:      lifecycleValidationTargetDatabase,
		RequestedIntervalNS: int64(time.Second),
		Samples:             []model.SourceSample{sample},
	}) == nil
}

func validAttributionRound(round model.AttributionRound) bool {
	return record.ValidateAttribution(model.AttributionReplayRecord{
		SchemaVersion:       model.AttributionSchemaVersion,
		RuleVersion:         model.AttributionRuleVersion,
		InstanceID:          "lifecycle-validation",
		CaptureGeneration:   "lifecycle-validation",
		RequestedIntervalNS: int64(time.Second),
		Rounds:              []model.AttributionRound{round},
	}) == nil
}

func buildReplayRecords(
	input Input,
	streamGeneration string,
	streams normalizedStreams,
) (
	model.BaselineReplayRecord,
	*model.SourceReplayRecord,
	error,
) {
	baseline := model.BaselineReplayRecord{
		SchemaVersion:     model.BaselineSchemaVersion,
		RuleVersion:       model.BaselineRuleVersion,
		InstanceID:        input.InstanceID,
		CaptureGeneration: streamGeneration,
	}
	if len(streams.CPU) > 0 {
		baseline.CPU = &model.CPUReplayRecord{
			SchemaVersion:       model.CPUSchemaVersion,
			RuleVersion:         model.CPURuleVersion,
			InstanceID:          input.InstanceID,
			CaptureGeneration:   streamGeneration,
			RequestedIntervalNS: int64(time.Second),
			Samples:             streams.CPU,
		}
	}
	if len(streams.Digest) > 0 {
		if !record.ValidIdentifier(input.TargetDatabase) {
			return model.BaselineReplayRecord{}, nil, fmt.Errorf(
				"%w: target database for digest stream",
				ErrInvalidInput,
			)
		}
		baseline.Digest = &model.DigestReplayRecord{
			SchemaVersion:       model.DigestSchemaVersion,
			RuleVersion:         model.DigestRuleVersion,
			InstanceID:          input.InstanceID,
			CaptureGeneration:   streamGeneration,
			TargetDatabase:      input.TargetDatabase,
			RequestedIntervalNS: int64(10 * time.Second),
			Samples:             streams.Digest,
		}
	}
	if len(streams.Signal) > 0 {
		baseline.Signal = &model.SignalReplayRecord{
			SchemaVersion:       model.SignalSchemaVersion,
			RuleVersion:         model.SignalRuleVersion,
			InstanceID:          input.InstanceID,
			CaptureGeneration:   streamGeneration,
			RequestedIntervalNS: int64(5 * time.Second),
			Samples:             streams.Signal,
		}
	}
	if len(streams.Attribution) > 0 {
		baseline.Attribution = &model.AttributionReplayRecord{
			SchemaVersion:       model.AttributionSchemaVersion,
			RuleVersion:         model.AttributionRuleVersion,
			InstanceID:          input.InstanceID,
			CaptureGeneration:   streamGeneration,
			RequestedIntervalNS: int64(time.Second),
			Rounds:              streams.Attribution,
		}
	}
	var source *model.SourceReplayRecord
	if len(streams.Source) > 0 {
		if !record.ValidIdentifier(input.TargetDatabase) {
			return model.BaselineReplayRecord{}, nil, fmt.Errorf(
				"%w: target database for source stream",
				ErrInvalidInput,
			)
		}
		value := model.SourceReplayRecord{
			SchemaVersion:       model.SourceSchemaVersion,
			RuleVersion:         model.SourceRuleVersion,
			InstanceID:          input.InstanceID,
			CaptureGeneration:   streamGeneration,
			TargetDatabase:      input.TargetDatabase,
			RequestedIntervalNS: int64(time.Second),
			Samples:             streams.Source,
		}
		source = &value
	}
	return baseline, source, nil
}

func sliceBaselineRecord(
	value model.BaselineReplayRecord,
	end time.Time,
) model.BaselineReplayRecord {
	result := value
	if value.CPU != nil {
		samples := make([]model.CPUSample, 0, len(value.CPU.Samples))
		for _, sample := range value.CPU.Samples {
			if !sample.CapturedAt.After(end) {
				samples = append(samples, sample)
			}
		}
		if len(samples) == 0 {
			result.CPU = nil
		} else {
			copyRecord := *value.CPU
			copyRecord.Samples = samples
			result.CPU = &copyRecord
		}
	}
	if value.Digest != nil {
		samples := make([]model.DigestSample, 0, len(value.Digest.Samples))
		for _, sample := range value.Digest.Samples {
			if !sample.CapturedAt.After(end) {
				samples = append(samples, sample)
			}
		}
		if len(samples) == 0 {
			result.Digest = nil
		} else {
			copyRecord := *value.Digest
			copyRecord.Samples = samples
			result.Digest = &copyRecord
		}
	}
	if value.Signal != nil {
		samples := make([]model.SignalSample, 0, len(value.Signal.Samples))
		for _, sample := range value.Signal.Samples {
			if !sample.CapturedAt.After(end) {
				samples = append(samples, sample)
			}
		}
		if len(samples) == 0 {
			result.Signal = nil
		} else {
			copyRecord := *value.Signal
			copyRecord.Samples = samples
			result.Signal = &copyRecord
		}
	}
	if value.Attribution != nil {
		rounds := make([]model.AttributionRound, 0, len(value.Attribution.Rounds))
		for _, round := range value.Attribution.Rounds {
			if !round.Activity.CapturedAt.After(end) {
				rounds = append(rounds, round)
			}
		}
		if len(rounds) == 0 {
			result.Attribution = nil
		} else {
			copyRecord := *value.Attribution
			copyRecord.Rounds = rounds
			result.Attribution = &copyRecord
		}
	}
	result.SamplingChanges = nil
	return result
}

func sliceSourceRecord(
	value *model.SourceReplayRecord,
	end time.Time,
) *model.SourceReplayRecord {
	if value == nil {
		return nil
	}
	samples := make([]model.SourceSample, 0, len(value.Samples))
	for _, sample := range value.Samples {
		if !sample.CapturedAt.After(end) {
			samples = append(samples, sample)
		}
	}
	if len(samples) == 0 {
		return nil
	}
	copyRecord := *value
	copyRecord.Samples = samples
	return &copyRecord
}

func cloneCPUSample(value model.CPUSample) model.CPUSample {
	output := value
	output.Quality.Flags = append([]string{}, value.Quality.Flags...)
	output.Quality.Missing = append([]string{}, value.Quality.Missing...)
	output.Capacity.Missing = append([]string{}, value.Capacity.Missing...)
	return output
}

func cloneDigestSample(value model.DigestSample) model.DigestSample {
	output := value
	output.Quality.Flags = append([]string{}, value.Quality.Flags...)
	output.Quality.Missing = append([]string{}, value.Quality.Missing...)
	return output
}

func cloneSignalSample(value model.SignalSample) model.SignalSample {
	output := value
	output.Quality.Flags = append([]string{}, value.Quality.Flags...)
	output.Quality.Missing = append([]string{}, value.Quality.Missing...)
	return output
}

func cloneSourceSample(value model.SourceSample) model.SourceSample {
	output := value
	output.Quality.Flags = append([]string{}, value.Quality.Flags...)
	output.Quality.Missing = append([]string{}, value.Quality.Missing...)
	return output
}

func cloneAttributionRound(value model.AttributionRound) model.AttributionRound {
	output := value
	output.Pre.Quality = cloneAttributionQuality(value.Pre.Quality)
	output.Activity.Quality = cloneAttributionQuality(value.Activity.Quality)
	output.Post.Quality = cloneAttributionQuality(value.Post.Quality)
	return output
}

func cloneAttributionQuality(value model.AttributionQuality) model.AttributionQuality {
	output := value
	output.Flags = append([]string{}, value.Flags...)
	output.Missing = append([]string{}, value.Missing...)
	return output
}

func addDigestQualityFlag(quality *model.DigestQuality, flag string) {
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func addSignalQualityFlag(quality *model.SignalQuality, flag string) {
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func addSourceQualityFlag(quality *model.SourceQuality, flag string) {
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}

func addAttributionQualityFlag(quality *model.AttributionQuality, flag string) {
	for _, existing := range quality.Flags {
		if existing == flag {
			return
		}
	}
	quality.Flags = append(quality.Flags, flag)
	if quality.Status != model.QualityInvalid {
		quality.Status = model.QualityPartial
	}
}
