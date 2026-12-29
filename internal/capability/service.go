package capability

import (
	"context"

	"mysql-load-monitor/internal/model"
)

type Collector interface {
	Collect(ctx context.Context, targetDatabase string) (model.ProbeSnapshot, error)
}

func Check(ctx context.Context, collector Collector, metadata model.CapabilityMetadata) (model.CapabilityReport, error) {
	snapshot, err := collector.Collect(ctx, metadata.TargetDatabase)
	if err != nil {
		return model.CapabilityReport{}, err
	}
	return BuildReport(metadata, snapshot), nil
}
