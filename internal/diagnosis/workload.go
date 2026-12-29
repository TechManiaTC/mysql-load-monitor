package diagnosis

import (
	"math"
	"sort"

	"mysql-load-monitor/internal/model"
)

const minimumBaselineWindows = 12

type WorkloadDimensionDefinition struct {
	Metric                 string
	Minimum                float64
	ZeroBaselineWhenAbsent bool
	CurrentRate            func(model.DigestMetrics) float64
	BaselineSeries         func(model.BaselineTemplateProfile) []float64
}

func WorkloadDimensions() []WorkloadDimensionDefinition {
	return []WorkloadDimensionDefinition{
		{
			Metric:                 model.RankingMetricCompletions,
			Minimum:                20,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.CompletionsPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.CompletionsPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricRowsExamined,
			Minimum:                1_000,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.RowsExaminedPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.RowsExaminedPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricRowsSent,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.RowsSentPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.RowsSentPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricRowsAffected,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.RowsAffectedPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.RowsAffectedPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricSortRows,
			Minimum:                1_000,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.SortRowsPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.SortRowsPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricTmpDisk,
			Minimum:                1,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.TmpDiskTablesPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.TmpDiskTablesPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricNoIndex,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.NoIndexUsedPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.NoIndexUsedPerSecond
			},
		},
		{
			Metric:                 model.RankingMetricErrors,
			ZeroBaselineWhenAbsent: true,
			CurrentRate: func(metrics model.DigestMetrics) float64 {
				return metrics.ErrorsPerSecond
			},
			BaselineSeries: func(profile model.BaselineTemplateProfile) []float64 {
				return profile.ErrorsPerSecond
			},
		},
	}
}

type SignificantGrowth struct {
	Baseline  float64
	MAD       float64
	Threshold float64
	Triggered bool
}

func DecomposeRowsExamined(
	normal model.DigestMetrics,
	anomaly model.DigestMetrics,
) (model.DigestRowsExaminedDecomposition, bool) {
	if normal.CompletionsPerSecond <= 0 ||
		anomaly.CompletionsPerSecond <= 0 ||
		normal.RowsExaminedPerCompletion == nil ||
		anomaly.RowsExaminedPerCompletion == nil {
		return model.DigestRowsExaminedDecomposition{}, false
	}
	normalRate := normal.CompletionsPerSecond
	anomalyRate := anomaly.CompletionsPerSecond
	normalPerCompletion := *normal.RowsExaminedPerCompletion
	anomalyPerCompletion := *anomaly.RowsExaminedPerCompletion
	return model.DigestRowsExaminedDecomposition{
		TotalDeltaPerSecond: anomaly.RowsExaminedPerSecond - normal.RowsExaminedPerSecond,
		FrequencyContributionPerSecond: (anomalyRate - normalRate) *
			normalPerCompletion,
		PerCompletionContributionPerSecond: anomalyRate *
			(anomalyPerCompletion - normalPerCompletion),
	}, true
}

func EvaluateSignificantGrowth(
	value float64,
	samples []float64,
	absoluteMinimum float64,
) SignificantGrowth {
	if len(samples) < minimumBaselineWindows {
		return SignificantGrowth{}
	}
	baseline := median(samples)
	deviations := make([]float64, len(samples))
	for index, sample := range samples {
		deviations[index] = math.Abs(sample - baseline)
	}
	mad := median(deviations)
	threshold := math.Max(
		math.Max(4*1.4826*mad, 0.5*baseline),
		absoluteMinimum,
	)
	return SignificantGrowth{
		Baseline:  baseline,
		MAD:       mad,
		Threshold: threshold,
		Triggered: value-baseline > threshold,
	}
}

func median(values []float64) float64 {
	ordered := append([]float64{}, values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 0 {
		return (ordered[middle-1] + ordered[middle]) / 2
	}
	return ordered[middle]
}
