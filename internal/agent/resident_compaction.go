package agent

import (
	"mysql-load-monitor/internal/protocol"
)

func compactBatchForTransport(batch protocol.Batch) (protocol.Batch, error) {
	working := cloneBatchForTransport(batch)
	for attempt := 0; attempt <= 5; attempt++ {
		encoded, err := protocol.EncodeBatch(working)
		if err != nil {
			if ErrorCode(err) != "invalid_observations" ||
				!dropApplicationObservation(&working) {
				return protocol.Batch{}, err
			}
			markDroppedApplication(&working)
			encoded, err = protocol.EncodeBatch(working)
			if err != nil {
				return protocol.Batch{}, err
			}
		}
		if _, err := compressBatch(encoded); err == nil {
			return working, nil
		} else if ErrorCode(err) != "payload_too_large" {
			return protocol.Batch{}, err
		}
		if !dropLargestObservation(&working) {
			return protocol.Batch{}, &Error{Code: "payload_too_large"}
		}
		working.Quality.Flags = appendUniqueString(
			working.Quality.Flags,
			"observation_truncated",
		)
		working.Quality.Flags = appendUniqueString(
			working.Quality.Flags,
			"sampling_gap",
		)
		if working.Quality.Status == protocol.QualityStatusOK {
			working.Quality.Status = protocol.QualityStatusPartial
		}
	}
	return protocol.Batch{}, &Error{Code: "payload_too_large"}
}

func dropApplicationObservation(batch *protocol.Batch) bool {
	if batch == nil ||
		batch.Observations == nil ||
		batch.Observations.Application == nil {
		return false
	}
	batch.Observations.Application = nil
	if batch.Observations.CPU == nil &&
		batch.Observations.Digest == nil &&
		batch.Observations.Source == nil &&
		batch.Observations.Signal == nil &&
		batch.Observations.Attribution == nil {
		batch.Observations = nil
	}
	return true
}

func markDroppedApplication(batch *protocol.Batch) {
	batch.Quality.Flags = appendUniqueString(
		batch.Quality.Flags,
		"application_degraded",
	)
	if batch.Quality.Status == protocol.QualityStatusOK {
		batch.Quality.Status = protocol.QualityStatusPartial
	}
}

func cloneBatchForTransport(batch protocol.Batch) protocol.Batch {
	output := batch
	output.Quality.Flags = append([]string{}, batch.Quality.Flags...)
	output.CapabilitySummary.Available = append(
		[]string{},
		batch.CapabilitySummary.Available...,
	)
	output.CapabilitySummary.Missing = append(
		[]string{},
		batch.CapabilitySummary.Missing...,
	)
	output.CapabilityDetails = append(
		[]protocol.CapabilityDetail{},
		batch.CapabilityDetails...,
	)
	if batch.BudgetState != nil {
		state := *batch.BudgetState
		state.Reasons = append([]string{}, batch.BudgetState.Reasons...)
		state.StoppedTasks = append([]string{}, batch.BudgetState.StoppedTasks...)
		output.BudgetState = &state
	}
	if batch.Observations != nil {
		observations := *batch.Observations
		observations.Application = cloneApplicationObservation(
			batch.Observations.Application,
		)
		output.Observations = &observations
	}
	return output
}

func dropLargestObservation(batch *protocol.Batch) bool {
	if batch.Observations == nil {
		return false
	}
	switch {
	case batch.Observations.Attribution != nil:
		batch.Observations.Attribution = nil
	case batch.Observations.Source != nil:
		batch.Observations.Source = nil
	case batch.Observations.Signal != nil:
		batch.Observations.Signal = nil
	case batch.Observations.Digest != nil:
		batch.Observations.Digest = nil
	case batch.Observations.CPU != nil:
		batch.Observations.CPU = nil
	case batch.Observations.Application != nil:
		batch.Observations.Application = nil
	default:
		batch.Observations = nil
		return false
	}
	if batch.Observations.CPU == nil &&
		batch.Observations.Digest == nil &&
		batch.Observations.Source == nil &&
		batch.Observations.Signal == nil &&
		batch.Observations.Attribution == nil &&
		batch.Observations.Application == nil {
		batch.Observations = nil
	}
	return true
}
