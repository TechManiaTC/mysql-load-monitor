package workload

import (
	"errors"
	"strings"
)

var (
	ErrTargetRequired           = errors.New("explicit isolated database is required")
	ErrIsolationNotConfirmed    = errors.New("isolated database confirmation is required")
	ErrSystemDatabaseNotAllowed = errors.New("system databases cannot be workload targets")
)

type Target struct {
	Database  string `json:"database"`
	Confirmed bool   `json:"-"`
}

func (target Target) Validate() error {
	database := strings.TrimSpace(target.Database)
	if database == "" {
		return ErrTargetRequired
	}
	if !target.Confirmed {
		return ErrIsolationNotConfirmed
	}
	switch strings.ToLower(database) {
	case "information_schema", "performance_schema", "mysql", "sys":
		return ErrSystemDatabaseNotAllowed
	}
	return nil
}
