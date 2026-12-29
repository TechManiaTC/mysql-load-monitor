package mysqlro

import (
	"context"
	"database/sql"

	"mysql-load-monitor/internal/model"
)

type SignalCollector struct {
	db *sql.DB
}

type SignalReader struct {
	db *sql.DB
}

func NewSignalReader(db *sql.DB) *SignalReader {
	return &SignalReader{db: db}
}

func (r *SignalReader) ReadSignal(
	ctx context.Context,
) (model.SignalObservation, error) {
	return SnapshotSignal(ctx, r.db)
}

func NewSignalCollector(dsn string) (*SignalCollector, error) {
	db, err := Open(dsn)
	if err != nil {
		return nil, err
	}
	return &SignalCollector{db: db}, nil
}

func (c *SignalCollector) ReadSignal(
	ctx context.Context,
) (model.SignalObservation, error) {
	return SnapshotSignal(ctx, c.db)
}

func (c *SignalCollector) Close() error {
	return c.db.Close()
}
