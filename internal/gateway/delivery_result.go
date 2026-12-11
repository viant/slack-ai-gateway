package gateway

import "time"

const MaxDeliveryAttempts = 3

type DeliveryOutcome string

const (
	DeliveryOutcomeStarted   DeliveryOutcome = "started"
	DeliveryOutcomeDelivered DeliveryOutcome = "delivered"
	DeliveryOutcomeRejected  DeliveryOutcome = "rejected"
	DeliveryOutcomeUnknown   DeliveryOutcome = "unknown"
	DeliveryOutcomeNotSent   DeliveryOutcome = "not_sent"
)

// DeliveryResult records observed facts for one claimed publication attempt.
// Diagnostics contain controlled codes/details, never upstream error bodies.
type DeliveryResult struct {
	Outcome          DeliveryOutcome
	SlackTS          string
	Code             string
	Category         string
	HTTPStatus       int
	DurationMS       *int64
	FinishedAt       time.Time
	RateLimitedUntil time.Time
	Replacement      *ReplyPart
	FailureNotice    *ReplyPart
	Details          string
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
