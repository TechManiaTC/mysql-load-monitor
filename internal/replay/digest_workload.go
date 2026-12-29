package replay

import (
	"mysql-load-monitor/internal/diagnosis"
	"mysql-load-monitor/internal/model"
)

func DecomposeRowsExamined(
	normal model.DigestMetrics,
	anomaly model.DigestMetrics,
) (model.DigestRowsExaminedDecomposition, bool) {
	return diagnosis.DecomposeRowsExamined(normal, anomaly)
}
