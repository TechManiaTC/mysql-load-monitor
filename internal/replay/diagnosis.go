package replay

import (
	"fmt"
	"sort"
	"time"

	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

type DiagnosisEvaluation struct {
	Focus       *diagnosis.EventFocus
	Record      model.DiagnosisReplayRecord
	Baseline    model.BaselineReplayReport
	Ranking     model.RankingReplayReport
	Attribution *model.AttributionReplayReport
	Source      *model.SourceReplayReport
	Diagnosis   model.DiagnosisReplayReport
	Timebase    diagnosis.DiagnosisTimebase
}

func ReplayDiagnosis(
	value model.DiagnosisReplayRecord,
) (model.DiagnosisReplayReport, error) {
	evaluation, err := EvaluateDiagnosis(value)
	if err != nil {
		return model.DiagnosisReplayReport{}, err
	}
	return evaluation.Diagnosis, nil
}

func EvaluateDiagnosis(
	value model.DiagnosisReplayRecord,
) (DiagnosisEvaluation, error) {
	if err := recordpkg.ValidateDiagnosis(value); err != nil {
		return DiagnosisEvaluation{}, err
	}
	baseline, err := ReplayBaseline(value.Baseline)
	if err != nil {
		return DiagnosisEvaluation{}, err
	}
	rankingInput := diagnosis.RankingInput{Baseline: baseline}
	if value.Baseline.Digest != nil {
		rankingInput.DigestSamples = value.Baseline.Digest.Samples
	}
	if value.Baseline.Attribution != nil {
		rankingInput.AttributionRounds = value.Baseline.Attribution.Rounds
		rankingInput.AttributionRequestedInterval =
			value.Baseline.Attribution.RequestedIntervalNS
	}

	var attributionReport *model.AttributionReplayReport
	if value.Baseline.Attribution != nil {
		replayed, replayErr := ReplayAttribution(
			*value.Baseline.Attribution,
		)
		if replayErr != nil {
			return DiagnosisEvaluation{}, replayErr
		}
		attributionReport = &replayed
	}
	var sourceReport *model.SourceReplayReport
	if value.Source != nil {
		replayed, replayErr := ReplaySource(*value.Source)
		if replayErr != nil {
			return DiagnosisEvaluation{}, replayErr
		}
		sourceReport = &replayed
	}
	timebase := buildDiagnosisTimebase(
		value.Baseline,
		baseline,
		attributionReport,
		value.Source,
	)
	ranking, focus := diagnosis.RankDiagnosis(rankingInput, timebase, attributionReport)
	diagnosisReport := diagnosis.BuildDiagnosis(diagnosis.DiagnosisInput{
		Focus:       focus,
		Baseline:    baseline,
		Ranking:     ranking,
		Attribution: attributionReport,
		Source:      sourceReport,
		Timebase:    timebase,
	})
	return DiagnosisEvaluation{
		Focus:       focus,
		Record:      value,
		Baseline:    baseline,
		Ranking:     ranking,
		Attribution: attributionReport,
		Source:      sourceReport,
		Diagnosis:   diagnosisReport,
		Timebase:    timebase,
	}, nil
}

func buildDiagnosisTimebase(
	record model.BaselineReplayRecord,
	report model.BaselineReplayReport,
	attribution *model.AttributionReplayReport,
	source *model.SourceReplayRecord,
) diagnosis.DiagnosisTimebase {
	timebase := diagnosis.DiagnosisTimebase{
		CPUIntervals:    []diagnosis.DiagnosisTimeRange{},
		TemplateWindows: []diagnosis.DiagnosisTimeRange{},
		Signals:         []diagnosis.DiagnosisTimeRange{},
		Attribution:     []diagnosis.DiagnosisTimeRange{},
		Sources:         []diagnosis.DiagnosisTimeRange{},
		Branches:        []diagnosis.DiagnosisBranchTiming{},
	}
	cpuWall := diagnosisWallIndex{}
	workloadWall := diagnosisWallIndex{}
	signalWall := diagnosisWallIndex{}

	if record.CPU != nil {
		samples := append([]model.CPUSample{}, record.CPU.Samples...)
		bySequence := make(map[uint64]model.CPUSample, len(samples))
		previousBySequence := make(map[uint64]uint64, len(samples))
		var previousSequence uint64
		for _, sample := range samples {
			bySequence[sample.Sequence] = sample
			if previousSequence != 0 {
				previousBySequence[sample.Sequence] = previousSequence
			}
			previousSequence = sample.Sequence
		}
		for _, interval := range report.CPUIntervals {
			endSequence := interval.CPU.Sequence
			if endSequence == 0 {
				continue
			}
			startSequence, startOK := previousBySequence[endSequence]
			if !startOK {
				continue
			}
			start := bySequence[startSequence]
			end, endOK := bySequence[endSequence]
			if !endOK ||
				start.MonotonicNS < 0 ||
				end.MonotonicNS < start.MonotonicNS {
				continue
			}
			timebase.CPUIntervals = append(
				timebase.CPUIntervals,
				diagnosis.DiagnosisTimeRange{
					ID:          interval.ID,
					StartMonoNS: start.MonotonicNS,
					EndMonoNS:   end.MonotonicNS,
				},
			)
			cpuWall.add(interval.CPU.StartAt, start.MonotonicNS)
			cpuWall.add(interval.CPU.EndAt, end.MonotonicNS)
		}
	}

	if record.Digest != nil {
		samples := make(
			map[uint64]model.DigestSample,
			len(record.Digest.Samples),
		)
		for _, sample := range record.Digest.Samples {
			samples[sample.Sequence] = sample
		}
		for _, window := range report.TemplateWindows {
			if len(window.SourceIntervalSequences) == 0 ||
				window.SourceIntervalSequences[0] == 0 {
				continue
			}
			startSequence := window.SourceIntervalSequences[0] - 1
			lastIndex := len(window.SourceIntervalSequences) - 1
			endSequence := window.SourceIntervalSequences[lastIndex]
			start, startOK := samples[startSequence]
			end, endOK := samples[endSequence]
			if !startOK || !endOK ||
				start.MonotonicNS < 0 ||
				end.MonotonicNS < start.MonotonicNS ||
				!diagnosisDigestSequencesContinuous(
					samples,
					startSequence,
					endSequence,
				) {
				continue
			}
			timebase.TemplateWindows = append(
				timebase.TemplateWindows,
				diagnosis.DiagnosisTimeRange{
					ID:          window.ID,
					StartMonoNS: start.MonotonicNS,
					EndMonoNS:   end.MonotonicNS,
				},
			)
			workloadWall.add(window.StartAt, start.MonotonicNS)
			workloadWall.add(window.EndAt, end.MonotonicNS)
		}
	}

	for _, snapshot := range report.SignalSnapshots {
		if snapshot.Signal.MonotonicNS < 0 {
			continue
		}
		timebase.Signals = append(
			timebase.Signals,
			diagnosis.DiagnosisTimeRange{
				ID:          snapshot.ID,
				StartMonoNS: snapshot.Signal.MonotonicNS,
				EndMonoNS:   snapshot.Signal.MonotonicNS,
			},
		)
		signalWall.add(
			snapshot.Signal.CapturedAt,
			snapshot.Signal.MonotonicNS,
		)
	}

	if source != nil {
		for _, sample := range source.Samples {
			if sample.MonotonicNS < 0 {
				continue
			}
			timebase.Sources = append(
				timebase.Sources,
				diagnosis.DiagnosisTimeRange{
					ID: fmt.Sprintf(
						"source-%d",
						sample.Sequence,
					),
					StartMonoNS: sample.MonotonicNS,
					EndMonoNS:   sample.MonotonicNS,
				},
			)
		}
	}

	if record.Attribution != nil && attribution != nil {
		rounds := append(
			[]model.AttributionRound{},
			record.Attribution.Rounds...,
		)
		sort.SliceStable(rounds, func(i, j int) bool {
			return rounds[i].Sequence < rounds[j].Sequence
		})
		for _, interval := range report.AttributionIntervals {
			currentIndex := -1
			for index := range rounds {
				if rounds[index].Sequence == interval.Sequence {
					currentIndex = index
					break
				}
			}
			if currentIndex <= 0 {
				continue
			}
			previous := rounds[currentIndex-1]
			current := rounds[currentIndex]
			if previous.Post.MonotonicNS < 0 ||
				current.Pre.MonotonicNS < previous.Post.MonotonicNS {
				continue
			}
			timebase.Attribution = append(
				timebase.Attribution,
				diagnosis.DiagnosisTimeRange{
					ID:          diagnosis.DiagnosisAttributionRangeID(interval.Sequence),
					StartMonoNS: previous.Post.MonotonicNS,
					EndMonoNS:   current.Pre.MonotonicNS,
				},
			)
		}
	}

	for _, branch := range report.Branches {
		wall := diagnosisWallIndex{}
		switch branch.Kind {
		case model.BaselineBranchCPU:
			wall = cpuWall
		case model.BaselineBranchLock,
			model.BaselineBranchConnection,
			model.BaselineBranchIO:
			wall = signalWall
		case model.BaselineBranchWorkload:
			wall = workloadWall
		default:
			continue
		}
		timebase.Branches = append(
			timebase.Branches,
			diagnosis.DiagnosisBranchTiming{
				BranchID:        branch.ID,
				StartedMonoNS:   wall.lookup(branch.StartedAt),
				ConfirmedMonoNS: wall.lookupPointer(branch.ConfirmedAt),
				EndedMonoNS:     wall.lookupPointer(branch.EndedAt),
				RecoveredMonoNS: wall.lookupPointer(branch.RecoveredAt),
			},
		)
	}
	return timebase
}

func diagnosisDigestSequencesContinuous(
	samples map[uint64]model.DigestSample,
	start uint64,
	end uint64,
) bool {
	previousMono := int64(-1)
	found := false
	for sequence := start; sequence <= end; sequence++ {
		sample, ok := samples[sequence]
		if !ok || sample.MonotonicNS < 0 {
			return false
		}
		if found && sample.MonotonicNS < previousMono {
			return false
		}
		found = true
		previousMono = sample.MonotonicNS
		if sequence == end {
			break
		}
	}
	return found
}

type diagnosisWallIndex map[int64]int64

func (index diagnosisWallIndex) add(value time.Time, monotonicNS int64) {
	if value.IsZero() || monotonicNS < 0 {
		return
	}
	key := value.UTC().UnixNano()
	if existing, ok := index[key]; ok && existing != monotonicNS {
		index[key] = -1
		return
	}
	index[key] = monotonicNS
}

func (index diagnosisWallIndex) lookup(value time.Time) *int64 {
	if value.IsZero() {
		return nil
	}
	monotonicNS, ok := index[value.UTC().UnixNano()]
	if !ok || monotonicNS < 0 {
		return nil
	}
	return &monotonicNS
}

func (index diagnosisWallIndex) lookupPointer(
	value *time.Time,
) *int64 {
	if value == nil {
		return nil
	}
	return index.lookup(*value)
}
