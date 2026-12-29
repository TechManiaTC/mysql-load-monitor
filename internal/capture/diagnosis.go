package capture

import (
	"context"
	"errors"
	"sync"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/record"
)

var ErrInvalidDiagnosisOptions = errors.New("invalid diagnosis capture options")

type diagnosisFailure struct {
	stream string
	err    error
}

func (e *diagnosisFailure) Error() string {
	return e.err.Error()
}

func (e *diagnosisFailure) Unwrap() error {
	return e.err
}

func FailureStream(err error) string {
	var failure *diagnosisFailure
	if errors.As(err, &failure) {
		return failure.stream
	}
	return ""
}

type DiagnosisReaders struct {
	CPU                 CPUReader
	Digest              DigestReader
	Source              SourceReader
	AttributionThreads  ThreadReader
	AttributionActivity ActivityReader
	Signal              SignalReader
}

type DiagnosisClocks struct {
	CPU         Clock
	Digest      Clock
	Source      Clock
	Attribution Clock
	Signal      Clock
}

type DiagnosisOptions struct {
	InstanceID        string
	PID               int
	TargetDatabase    string
	CaptureGeneration string
	SampleInterval    time.Duration
	Samples           int
}

func CaptureDiagnosis(
	ctx context.Context,
	readers DiagnosisReaders,
	clocks DiagnosisClocks,
	options DiagnosisOptions,
) (model.DiagnosisReplayRecord, error) {
	if !validDiagnosisCapture(readers, clocks, options) {
		return model.DiagnosisReplayRecord{}, ErrInvalidDiagnosisOptions
	}
	if err := ctx.Err(); err != nil {
		return model.DiagnosisReplayRecord{}, err
	}

	var (
		cpu         model.CPUReplayRecord
		digest      model.DigestReplayRecord
		source      model.SourceReplayRecord
		attribution model.AttributionReplayRecord
		signal      model.SignalReplayRecord
		workers     sync.WaitGroup
		primaryErr  error
		primaryOnce sync.Once
	)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	run := func(stream string, capture func() error) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := capture(); err != nil {
				primaryOnce.Do(func() {
					primaryErr = &diagnosisFailure{stream: stream, err: err}
					cancel()
				})
			}
		}()
	}
	run("cpu", func() error {
		var err error
		cpu, err = CaptureCPU(
			runCtx,
			readers.CPU,
			clocks.CPU,
			CPUOptions{
				InstanceID:        options.InstanceID,
				PID:               options.PID,
				CaptureGeneration: options.CaptureGeneration,
				SampleInterval:    options.SampleInterval,
				Samples:           options.Samples,
			},
		)
		return err
	})
	run("digest", func() error {
		var err error
		digest, err = CaptureDigest(
			runCtx,
			readers.Digest,
			clocks.Digest,
			DigestOptions{
				InstanceID:        options.InstanceID,
				TargetDatabase:    options.TargetDatabase,
				CaptureGeneration: options.CaptureGeneration,
				SampleInterval:    options.SampleInterval,
				Samples:           options.Samples,
			},
		)
		return err
	})
	run("source", func() error {
		var err error
		source, err = CaptureSource(
			runCtx,
			readers.Source,
			clocks.Source,
			SourceOptions{
				InstanceID:        options.InstanceID,
				TargetDatabase:    options.TargetDatabase,
				CaptureGeneration: options.CaptureGeneration,
				SampleInterval:    options.SampleInterval,
				Samples:           options.Samples,
			},
		)
		return err
	})
	run("attribution", func() error {
		var err error
		attribution, err = CaptureAttribution(
			runCtx,
			readers.AttributionThreads,
			readers.AttributionActivity,
			clocks.Attribution,
			AttributionOptions{
				InstanceID:        options.InstanceID,
				PID:               options.PID,
				CaptureGeneration: options.CaptureGeneration,
				SampleInterval:    options.SampleInterval,
				Samples:           options.Samples,
			},
		)
		return err
	})
	run("signal", func() error {
		var err error
		signal, err = CaptureSignal(
			runCtx,
			readers.Signal,
			clocks.Signal,
			SignalOptions{
				InstanceID:        options.InstanceID,
				CaptureGeneration: options.CaptureGeneration,
				SampleInterval:    options.SampleInterval,
				Samples:           options.Samples,
			},
		)
		return err
	})
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return model.DiagnosisReplayRecord{}, err
	}
	if primaryErr != nil {
		return model.DiagnosisReplayRecord{}, primaryErr
	}

	return model.DiagnosisReplayRecord{
		SchemaVersion:     model.DiagnosisSchemaVersion,
		RuleVersion:       model.DiagnosisRuleVersion,
		InstanceID:        options.InstanceID,
		CaptureGeneration: options.CaptureGeneration,
		Baseline: model.BaselineReplayRecord{
			SchemaVersion:     model.BaselineSchemaVersion,
			RuleVersion:       model.BaselineRuleVersion,
			InstanceID:        options.InstanceID,
			CaptureGeneration: options.CaptureGeneration,
			CPU:               &cpu,
			Digest:            &digest,
			Attribution:       &attribution,
			Signal:            &signal,
		},
		Source: &source,
	}, nil
}

func validDiagnosisCapture(
	readers DiagnosisReaders,
	clocks DiagnosisClocks,
	options DiagnosisOptions,
) bool {
	return readers.CPU != nil &&
		readers.Digest != nil &&
		readers.Source != nil &&
		readers.AttributionThreads != nil &&
		readers.AttributionActivity != nil &&
		readers.Signal != nil &&
		clocks.CPU != nil &&
		clocks.Digest != nil &&
		clocks.Source != nil &&
		clocks.Attribution != nil &&
		clocks.Signal != nil &&
		options.PID > 0 &&
		options.SampleInterval > 0 &&
		options.Samples > 0 &&
		record.ValidIdentifier(options.InstanceID) &&
		record.ValidIdentifier(options.TargetDatabase) &&
		record.ValidIdentifier(options.CaptureGeneration)
}
