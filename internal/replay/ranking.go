package replay

import (
	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
	recordpkg "mysql-load-monitor/internal/record"
)

func ReplayRanking(value model.RankingReplayRecord) (model.RankingReplayReport, error) {
	if err := recordpkg.ValidateRanking(value); err != nil {
		return model.RankingReplayReport{}, err
	}
	baseline, err := ReplayBaseline(value.Baseline)
	if err != nil {
		return model.RankingReplayReport{}, err
	}
	input := diagnosis.RankingInput{Baseline: baseline}
	if value.Baseline.Digest != nil {
		input.DigestSamples = value.Baseline.Digest.Samples
	}
	if value.Baseline.Attribution != nil {
		input.AttributionRounds = value.Baseline.Attribution.Rounds
		input.AttributionRequestedInterval =
			value.Baseline.Attribution.RequestedIntervalNS
	}
	return diagnosis.BuildRanking(input), nil
}
