package mysqlro

import (
	"context"
	"database/sql"
	"strings"
)

func readPreparedStatementExecutes(
	ctx context.Context,
	db *sql.DB,
	performanceSchemaValue *uint64,
) *uint64 {
	if performanceSchemaValue != nil {
		value := *performanceSchemaValue
		return &value
	}

	var variableName sql.NullString
	var value nullableUint64
	if err := db.QueryRowContext(ctx, comStmtExecuteQuery).Scan(
		&variableName,
		&value,
	); err != nil {
		return nil
	}
	if !variableName.Valid ||
		!strings.EqualFold(strings.TrimSpace(variableName.String), "Com_stmt_execute") ||
		!value.Valid {
		return nil
	}
	result := value.Value
	return &result
}
