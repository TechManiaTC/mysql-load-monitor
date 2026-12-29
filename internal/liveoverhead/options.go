package liveoverhead

import (
	"time"

	"mysql-load-monitor/internal/measure"
)

type Options struct {
	LoadDSN        string
	CollectorDSN   string
	Database       string
	TargetPID      int
	Rows           int
	Concurrency    int
	TruthDir       string
	SampleInterval time.Duration
	Clock          measure.CycleClock
}

func New(options Options) (*measure.LiveOverheadCollector, error) {
	runner, err := newWorkloadCycleRunner(options)
	if err != nil {
		return nil, err
	}
	database, err := newSQLDatabaseService(
		options.CollectorDSN,
		options.Database,
	)
	if err != nil {
		return nil, err
	}
	clock := options.Clock
	if clock == nil {
		clock = measure.NewSystemCycleClock()
	}
	collector, err := measure.NewLiveOverheadCollector(
		measure.LiveOverheadCollectorOptions{
			TargetPID:      options.TargetPID,
			SampleInterval: options.SampleInterval,
			Clock:          clock,
		},
		measure.LiveOverheadCollectorDependencies{
			Runner:   runner,
			Metrics:  newOSProcessSnapshotReader(),
			Database: database,
		},
	)
	if err != nil {
		_ = database.Close()
		return nil, err
	}
	return collector, nil
}
