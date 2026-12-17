package gateway

import "time"

const MaxDeliveryAttempts = 3
const DefaultMarkdownMaxSplitDepth = 3

type DeliveryOutcome string

const (
	DeliveryOutcomeStarted   DeliveryOutcome = "started"
	DeliveryOutcomeDelivered DeliveryOutcome = "delivered"
	DeliveryOutcomeRejected  DeliveryOutcome = "rejected"
	DeliveryOutcomeUnknown   DeliveryOutcome = "unknown"
	DeliveryOutcomeNotSent   DeliveryOutcome = "not_sent"
)

type DeliveryReplacementMode string

const (
	ReplacementShorten       DeliveryReplacementMode = "shorten"
	ReplacementPlainFallback DeliveryReplacementMode = "plain_fallback"
	ReplacementMarkdownSplit DeliveryReplacementMode = "markdown_split"
)

// DeliveryReplacement is committed with the rejected attempt. Shortening
// retains the legacy single-part behavior; a plain fallback preserves the
// complete source as a new, durable sequence of ordinary response messages.
type DeliveryReplacement struct {
	Mode  DeliveryReplacementMode
	Parts []ReplyPart
	// MaxSplitDepth is the effective configuration used for this decision.
	// The durable source depth, not the HTTP attempt number, fences recursion.
	MaxSplitDepth int
	Reason        string
}

// Expands distinguishes lossless replacement rows from in-place shortening.
func (r *DeliveryReplacement) Expands() bool {
	return r != nil && (r.Mode == ReplacementPlainFallback || r.Mode == ReplacementMarkdownSplit)
}

// MarkdownRejection only recognizes machine codes of definite format/size
// rejection. Descriptive diagnostics never determine a recovery decision.
func MarkdownRejection(code string) bool {
	switch code {
	case "invalid_blocks", "invalid_blocks_format", "msg_too_long", "msg_blocks_too_long":
		return true
	}
	return false
}

// DeliveryResult records observed facts for one claimed publication attempt.
// Diagnostics contain selected, redacted facts, never upstream error bodies.
type DeliveryResult struct {
	Outcome          DeliveryOutcome
	SlackTS          string
	Code             string
	Category         string
	HTTPStatus       int
	DurationMS       *int64
	FinishedAt       time.Time
	RateLimitedUntil time.Time
	Replacement      *DeliveryReplacement
	FailureNotice    *ReplyPart
	Details          string
	Operation        string
	Stage            string
	ErrorOrigin      string
	Permanent        bool // preserves terminal local validation when Outcome is not_sent
	RetryAfterMS     *int64
	SlackRequestID   string
	Diagnostics      *DeliveryDiagnostics
}

// DeliveryRetryDelay is the durable per-message backoff, not a bot cooldown.
func DeliveryRetryDelay(attempts int) time.Duration {
	if attempts >= MaxDeliveryAttempts {
		return 0
	}
	if attempts <= 1 {
		return 15 * time.Second
	}
	return time.Minute
}

func ResponseDelivery(kind string) bool {
	return kind == DeliveryResponse || kind == DeliveryResponseTruncated
}

// ConversationURLProvider supplies the backend's existing browser route without
// authenticating, querying a conversation or introducing another configured URL.
type ConversationURLProvider interface {
	ConversationURL(string) string
}
