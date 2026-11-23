package gateway

import (
	"errors"
	"fmt"
	"log/slog"
)

// StorageError preserves native errors for errors.Is/As while its printable
// representation and diagnostic attributes contain no SQL, values or secrets.
type StorageError struct {
	Operation          string
	IntegrationID      int64
	TransactionState   string
	MySQLCode          uint16
	SQLState           string
	CompletionObserved bool
	Attempts           int
	WaitMillis         int64
	ExecutionMillis    int64
	Cause              error `json:"-"`
}

func (e *StorageError) Error() string {
	if hint := storageSchemaHint(e.MySQLCode); hint != "" {
		return fmt.Sprintf("gateway storage operation %s failed (MySQL %d): %s", e.Operation, e.MySQLCode, hint)
	}
	return "gateway storage operation failed"
}

func (e *StorageError) Unwrap() error { return e.Cause }

func storageSchemaHint(code uint16) string {
	switch code {
	case 1054:
		return "a required database column is missing; compare the deployed schema with script/mysql/schema_versioned.ddl for this gateway version"
	case 1146:
		return "a required database table is missing; compare the deployed schema with script/mysql/schema_versioned.ddl for this gateway version"
	default:
		return ""
	}
}

func LogStorageError(log *slog.Logger, err error) {
	var issue *StorageError
	if !errors.As(err, &issue) || log == nil {
		return
	}
	attributes := []any{"operation", issue.Operation, "integration_id", issue.IntegrationID,
		"transaction_state", issue.TransactionState, "completion_observed", issue.CompletionObserved,
		"mysql_code", issue.MySQLCode, "sqlstate", issue.SQLState, "attempts", issue.Attempts,
		"wait_ms", issue.WaitMillis, "execution_ms", issue.ExecutionMillis}
	if hint := storageSchemaHint(issue.MySQLCode); hint != "" {
		attributes = append(attributes, "hint", hint)
	}
	log.Error("storage_operation_failed", attributes...)
}
