package gateway

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

func statusOperation(s GatewayJobProgress) string {
	if s.Target == StatusTargetAgentSession {
		return "agents.sessions.setStatus"
	}
	if s.SlackTS != "" {
		return "chat.update"
	}
	return "chat.postMessage"
}

func statusFailure(s GatewayJobProgress, err error, stage, category string) *SlackFailure {
	failure, _ := WithSlackDiagnostics(nil, err).(*SlackFailure)
	if failure == nil {
		failure = NewSlackFailure("bot", "", nil)
	}
	if failure.Operation == "" {
		failure.Operation = statusOperation(s)
	}
	if failure.Stage == "" {
		failure.Stage = stage
	}
	if failure.Category == "" {
		failure.Category = category
	}
	return failure
}

// StatusLogAttrs retains the existing job_progress event and correlation. Only
// failed operations add the selected diagnostics; their text never drives policy.
func StatusLogAttrs(s GatewayJobProgress, result StatusResult, now time.Time) []any {
	attrs := []any{"job_id", s.JobID, "job_integration_id", s.IntegrationID, "workspace_id", s.WorkspaceID, "channel_id", s.ChannelID,
		"mode", s.Mode, "target", s.Target, "slack_thread_root_message_id", s.RootTS, "phase", s.Phase,
		"acknowledged", result.Acknowledged || result.SlackTS != "", "agent_status", result.AgentStatus, "session_status", result.SessionStatus,
		"warning", result.Warning, "revision", s.Revision, "state", result.State, "reason", result.Reason}
	if !result.RetryAt.IsZero() {
		attrs = append(attrs, "retry_at", result.RetryAt)
	}
	if s.SlackTS == "" && result.SlackTS != "" {
		attrs = append(attrs, "ack_latency_ms", max(int64(0), now.Sub(s.CreatedAt).Milliseconds()))
	}
	if f := result.Failure; f != nil {
		attrs = append(attrs, "outcome", result.Outcome, "operation", f.Operation, "stage", f.Stage, "error_origin", f.ErrorOrigin,
			"slack_code", f.Code, "error_category", f.Category)
		if f.Phase != "" {
			attrs = append(attrs, "slack_phase", f.Phase)
		}
		if f.HTTPStatus != 0 {
			attrs = append(attrs, "http_status", f.HTTPStatus)
		}
		if f.Diagnostics != nil {
			attrs = append(attrs, "details", DeliveryDiagnosticsJSON(*f.Diagnostics))
		}
		if result.RetryAfterMS != nil {
			attrs = append(attrs, "retry_after_ms", *result.RetryAfterMS)
		}
	}
	return attrs
}

// Use the existing outbound receipt-failure hook for both Step and asynchronous
// scheduler commits. This records an observation, never replays a Slack request.
func (w *StatusWorker) logStatusReceiptFailure(s GatewayJobProgress, result StatusResult, err error) {
	log := w.Log
	if log == nil {
		log = slog.Default()
	}
	if result.Failure == nil {
		result.Failure = statusFailure(s, nil, "receipt", "")
		result.Failure.Diagnostics = SafeDeliveryDiagnostics(&DeliveryDiagnostics{Receipt: &DeliveryReceiptDiagnostics{
			ExpectedChannelID: s.ChannelID, ExpectedThreadTS: s.RootTS, ExpectedMessageTS: s.SlackTS, MessageTS: result.SlackTS,
		}})
	}
	attrs := StatusLogAttrs(s, result, w.now())
	category := "storage_error"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		category = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		category = "canceled"
	case errors.Is(err, ErrConflict):
		category = "conflict"
	}
	attrs = append(attrs, "receipt_error_category", category)
	if result.SlackTS != "" {
		safe := SafeDeliveryDiagnostics(&DeliveryDiagnostics{Receipt: &DeliveryReceiptDiagnostics{MessageTS: result.SlackTS}})
		attrs = append(attrs, "slack_message_id", safe.Receipt.MessageTS)
	}
	var storage *StorageError
	if errors.As(err, &storage) {
		attrs = append(attrs, "storage_operation", storage.Operation, "transaction_state", storage.TransactionState,
			"mysql_code", storage.MySQLCode, "sqlstate", storage.SQLState, "completion_observed", storage.CompletionObserved)
	}
	log.Error("status_receipt_persistence_failed", attrs...)
}
