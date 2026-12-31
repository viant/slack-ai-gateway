package gateway

import (
	"errors"
	"time"
)

// SlackFailure carries only diagnostics selected at a known Slack operation.
// Its cause is a gateway sentinel, never an upstream error or credential.
type SlackFailure struct {
	TokenType   string
	Phase       string
	Category    string
	Code        string
	HTTPStatus  int
	RetryAfter  time.Duration
	Operation   string
	Stage       string
	ErrorOrigin string
	Diagnostics *DeliveryDiagnostics
	cause       error
}

func NewSlackFailure(tokenType, phase string, cause error) *SlackFailure {
	switch cause {
	case ErrSlackAuth, ErrMetadataUnavailable, ErrDenied:
	default:
		cause = nil
	}
	return &SlackFailure{TokenType: tokenType, Phase: phase, cause: cause}
}

func (e *SlackFailure) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return "Slack operation failed"
}

func (e *SlackFailure) Unwrap() error { return e.cause }

// IsTransientSlack applies only to idempotent identity and directory reads.
// In particular, a transport error during a post says nothing about delivery.
func IsTransientSlack(err error) bool {
	var failure *SlackFailure
	if !errors.As(err, &failure) || errors.Is(err, ErrDenied) || errors.Is(err, ErrSlackAuth) {
		return false
	}
	if failure.Phase != "metadata" && failure.Phase != "preflight" {
		return false
	}
	if failure.HTTPStatus == 408 || failure.HTTPStatus == 429 || failure.HTTPStatus >= 500 && failure.HTTPStatus < 600 {
		return true
	}
	switch failure.Category {
	case "timeout", "network_error", "invalid_json", "incomplete_metadata", "rate_limited":
		return true
	case "circuit_open", "canceled":
		// A coalesced lookup can outlive the caller that initiated it.
		return failure.Phase == "metadata"
	}
	switch failure.Code {
	case "ratelimited", "internal_error", "fatal_error", "service_unavailable", "request_timeout",
		"team_added_to_org", "org_login_required", "external_channel_migrating":
		return true
	}
	return false
}

func SlackRetryDelay(err error, minimum time.Duration) time.Duration {
	var failure *SlackFailure
	if errors.As(err, &failure) {
		return max(minimum, failure.RetryAfter)
	}
	return minimum
}

// WithSlackDiagnostics preserves selected metadata when an existing workflow
// translates a dependency failure to its established gateway sentinel.
func WithSlackDiagnostics(cause, err error) error {
	var diagnostic *SlackFailure
	if errors.As(err, &diagnostic) {
		result := NewSlackFailure(diagnostic.TokenType, diagnostic.Phase, cause)
		result.Category, result.Code, result.HTTPStatus = diagnostic.Category, diagnostic.Code, diagnostic.HTTPStatus
		result.RetryAfter = diagnostic.RetryAfter
		result.Operation, result.Stage, result.ErrorOrigin = diagnostic.Operation, diagnostic.Stage, diagnostic.ErrorOrigin
		result.Diagnostics = SafeDeliveryDiagnostics(diagnostic.Diagnostics)
		return result
	}
	var send *SendError
	if errors.As(err, &send) {
		result := NewSlackFailure(send.TokenType, send.Phase, cause)
		result.Category, result.Code, result.HTTPStatus = send.Category, send.Code, send.HTTPStatus
		result.RetryAfter = send.RetryAfter
		result.Operation, result.Stage, result.ErrorOrigin = send.Operation, send.Stage, send.ErrorOrigin
		result.Diagnostics = SafeDeliveryDiagnostics(send.Diagnostics)
		return result
	}
	return cause
}

// SlackLogAttrs accepts only errors sanitized by the Slack adapter or loader.
// Missing native details remain absent instead of being inferred from text.
func SlackLogAttrs(err error) []any {
	var diagnostic *SlackFailure
	if !errors.As(err, &diagnostic) {
		var send *SendError
		if !errors.As(err, &send) {
			return nil
		}
		diagnostic = &SlackFailure{TokenType: send.TokenType, Phase: send.Phase, Category: send.Category, Code: send.Code, HTTPStatus: send.HTTPStatus, Operation: send.Operation, Stage: send.Stage, ErrorOrigin: send.ErrorOrigin, Diagnostics: send.Diagnostics}
	}
	var attrs []any
	if diagnostic.TokenType == "app" || diagnostic.TokenType == "bot" {
		attrs = append(attrs, "token_type", diagnostic.TokenType)
	}
	switch diagnostic.Phase {
	case "load_secret", "preflight", "socket_connect", "socket_transport", "send_message", "update_message", "set_session_status", "metadata", "file_download":
		attrs = append(attrs, "phase", diagnostic.Phase)
	}
	if diagnostic.Category != "" {
		attrs = append(attrs, "category", diagnostic.Category)
	}
	if diagnostic.Code != "" {
		attrs = append(attrs, "slack_code", diagnostic.Code)
	}
	if diagnostic.HTTPStatus != 0 {
		attrs = append(attrs, "http_status", diagnostic.HTTPStatus)
	}
	if diagnostic.Operation != "" {
		attrs = append(attrs, "operation", diagnostic.Operation)
	}
	if diagnostic.Stage != "" {
		attrs = append(attrs, "stage", diagnostic.Stage)
	}
	if diagnostic.ErrorOrigin != "" {
		attrs = append(attrs, "error_origin", diagnostic.ErrorOrigin)
	}
	if diagnostic.Diagnostics != nil {
		attrs = append(attrs, "details", DeliveryDiagnosticsJSON(*diagnostic.Diagnostics))
	}
	return attrs
}
