package mysqlro

import (
	"context"
	"database/sql"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/linuxproc"
	"mysql-load-monitor/internal/model"
)

func TargetDatabaseFromDSN(dsn string) (string, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", &Error{Code: ErrorInvalidDSN}
	}
	return config.DBName, nil
}

func Open(dsn string) (*sql.DB, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, &Error{Code: ErrorInvalidDSN}
	}
	config.InterpolateParams = true
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, &Error{Code: ErrorInvalidDSN}
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

type Collector struct {
	dsn              string
	threadVisibility ThreadVisibilityChecker
}

func NewCollector(dsn string) *Collector {
	return &Collector{
		dsn:              dsn,
		threadVisibility: linuxproc.NewThreadVisibilityChecker(),
	}
}

func (c *Collector) Collect(ctx context.Context, targetDatabase string) (model.ProbeSnapshot, error) {
	db, err := Open(c.dsn)
	if err != nil {
		return model.ProbeSnapshot{}, err
	}
	defer db.Close()
	return Probe(ctx, db, targetDatabase, c.threadVisibility)
}
