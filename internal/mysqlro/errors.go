package mysqlro

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"os"

	"github.com/go-sql-driver/mysql"

	"mysql-load-monitor/internal/model"
)

type ErrorCode string

type FailureClass string

const (
	ErrorInvalidDSN           ErrorCode = "invalid_dsn"
	ErrorConnectionFailed     ErrorCode = "connection_failed"
	ErrorAuthenticationFailed ErrorCode = "authentication_failed"
	ErrorPermissionDenied     ErrorCode = "permission_denied"
	ErrorTimeout              ErrorCode = "timeout"
	ErrorProbeFailed          ErrorCode = "probe_failed"
)

const (
	FailureClassMySQL            FailureClass = "mysql_error"
	FailureClassTimeout          FailureClass = "timeout"
	FailureClassConnection       FailureClass = "connection"
	FailureClassPermissionDenied FailureClass = "permission_denied"
	FailureClassAuthentication   FailureClass = "authentication_failed"
	FailureClassUnclassified     FailureClass = "unclassified"
)

type Error struct {
	Code             ErrorCode
	FailureClass     FailureClass
	MySQLErrorNumber uint16
}

func (e *Error) Error() string {
	return string(e.Code)
}

func sanitizeFatal(err error) error {
	if err == nil {
		return nil
	}
	var existing *Error
	if errors.As(err, &existing) {
		return existing
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, os.ErrDeadlineExceeded) {
		return &Error{Code: ErrorTimeout, FailureClass: FailureClassTimeout}
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		switch mysqlErr.Number {
		case 1044, 1142, 1143, 1227, 1370:
			return &Error{
				Code:             ErrorPermissionDenied,
				FailureClass:     FailureClassPermissionDenied,
				MySQLErrorNumber: mysqlErr.Number,
			}
		case 1045:
			return &Error{
				Code:             ErrorAuthenticationFailed,
				FailureClass:     FailureClassAuthentication,
				MySQLErrorNumber: mysqlErr.Number,
			}
		}
		return &Error{
			Code:             ErrorProbeFailed,
			FailureClass:     FailureClassMySQL,
			MySQLErrorNumber: mysqlErr.Number,
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return &Error{Code: ErrorTimeout, FailureClass: FailureClassTimeout}
		}
		return &Error{Code: ErrorConnectionFailed, FailureClass: FailureClassConnection}
	}
	if errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) {
		return &Error{Code: ErrorConnectionFailed, FailureClass: FailureClassConnection}
	}
	return &Error{Code: ErrorProbeFailed, FailureClass: FailureClassUnclassified}
}

func classifyOptionalError(err error) (model.AccessState, error) {
	if err == nil {
		return model.AccessOK, nil
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		switch mysqlErr.Number {
		case 1044, 1142, 1143, 1227, 1370:
			return model.AccessPermissionDenied, nil
		case 1054, 1146:
			return model.AccessUnavailable, nil
		}
	}
	return model.AccessUnavailable, sanitizeFatal(err)
}

func combineAccess(states ...model.AccessState) model.AccessState {
	result := model.AccessOK
	for _, state := range states {
		switch {
		case state == model.AccessTimeout:
			return model.AccessTimeout
		case state == model.AccessPermissionDenied:
			result = model.AccessPermissionDenied
		case state != model.AccessOK && result == model.AccessOK:
			result = model.AccessUnavailable
		}
	}
	return result
}
