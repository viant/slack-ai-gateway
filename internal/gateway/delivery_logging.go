package gateway

import (
	"context"
	"errors"
	"log/slog"
)

func (w *DeliveryWorker) logReceiptFailure(d SlackOutgoingMessage, result DeliveryResult, err error) {
	log := w.Log
	if log == nil {
		log = slog.Default()
	}
	category := "storage_error"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		category = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		category = "canceled"
	case errors.Is(err, ErrConflict):
		category = "conflict"
	}
	attrs := []any{"job_id", d.JobID, "outgoing_message_id", d.ID, "attempt_number", d.Attempts,
		"operation", result.Operation, "stage", result.Stage, "outcome", result.Outcome,
		"slack_code", result.Code, "error_category", result.Category, "error_origin", result.ErrorOrigin,
		"receipt_error_category", category, "details", DeliveryDiagnosticsJSON(*DeliveryResultDiagnostics(result))}
	if result.HTTPStatus != 0 {
		attrs = append(attrs, "http_status", result.HTTPStatus)
	}
	if result.DurationMS != nil {
		attrs = append(attrs, "duration_ms", *result.DurationMS)
	}
	if result.RetryAfterMS != nil {
		attrs = append(attrs, "retry_after_ms", *result.RetryAfterMS)
	}
	if result.SlackTS != "" {
		// Returned IDs are native facts, but must still pass the diagnostic
		// redaction boundary before leaving a failed persistence operation.
		safe := SafeDeliveryDiagnostics(&DeliveryDiagnostics{Receipt: &DeliveryReceiptDiagnostics{MessageTS: result.SlackTS}})
		attrs = append(attrs, "slack_message_id", safe.Receipt.MessageTS)
	}
	var storage *StorageError
	if errors.As(err, &storage) {
		attrs = append(attrs, "storage_operation", storage.Operation, "transaction_state", storage.TransactionState,
			"mysql_code", storage.MySQLCode, "sqlstate", storage.SQLState, "completion_observed", storage.CompletionObserved)
	}
	log.Error("delivery_receipt_persistence_failed", attrs...)
}
