package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"
)

type SendErrorKind string

const (
	SendRateLimited SendErrorKind = "rate_limited"
	SendRejected    SendErrorKind = "rejected"
	SendCredentials SendErrorKind = "credentials"
	SendUnknown     SendErrorKind = "unknown"
)

// SendError retains selected, redacted diagnostics, never an upstream error or body.
type SendError struct {
	TokenType   string // role of the credential used by the known operation
	Phase       string // fixed operation name; never inferred from error text
	Code        string // bounded Slack API error identifier, sanitized by the adapter
	Kind        SendErrorKind
	RetryAfter  time.Duration
	Category    string // fixed diagnostic category; never an upstream error string
	HTTPStatus  int    // zero when the SDK did not expose an HTTP status
	Operation   string
	Stage       string
	ErrorOrigin string
	NotSent     bool // local validation stopped the operation before a Slack request
	Diagnostics *DeliveryDiagnostics
}

func (e *SendError) Error() string { return "Slack delivery: " + string(e.Kind) }

// DeliveryIssue denotes a publication failure handled by the durable retry
// budget, not a fatal runtime error. Other threads can continue. Store errors
// and credential failures stop the runtime after the observed receipt is saved.
type DeliveryIssue struct {
	ID            int64
	JobID         int64
	State         string
	Reason        string
	Category      string
	Code          string
	HTTPStatus    int
	DurationMS    *int64
	AttemptNumber int
	Operation     string
	Stage         string
	ErrorOrigin   string
	Diagnostics   *DeliveryDiagnostics
}

func (e *DeliveryIssue) Error() string { return fmt.Sprintf("delivery %d: %s", e.ID, e.State) }

type DeliveryWorker struct {
	Store           Store
	Slack           SlackAvailability
	Sender          SlackSender
	Policy          DeliveryPolicy
	DisplayName     string
	Log             *slog.Logger
	ConversationURL func(string) string
	// Nil preserves the documented default; explicit zero disables Markdown splitting.
	MaxMarkdownSplitDepth *int
	// Interval is zero for isolated worker tests; the runtime enforces >=1s.
	Interval    time.Duration
	OnDelivered func(SlackOutgoingMessage)
	nextSend    time.Time
	verifiedJob int64
	verifiedAt  time.Time
}

// Step composes the same prepare/send/commit stages used by the process
// scheduler. Only the native stages run under thread ownership.
func (w *DeliveryWorker) Step(ctx context.Context) (bool, error) {
	if time.Now().Before(w.nextSend) {
		return false, nil
	}
	var prepared *PreparedOutbound
	err := InThread(ctx, w.Store, func(local Store) error {
		var prepareErr error
		prepared, prepareErr = w.Prepare(ctx, local)
		if prepareErr == nil && prepared != nil {
			prepareErr = prepared.AcquireContext(ctx, local)
		}
		return prepareErr
	})
	if err != nil || prepared == nil {
		return false, err
	}
	defer prepared.Release()
	result := prepared.Send(ctx)
	w.nextSend = result.NotBefore
	return true, commitOutbound(prepared.Context(ctx), w.Store, result)
}

// Prepare claims and captures authorization metadata. The returned closures do
// not retain local: a local native facade is valid only during this command.
func (w *DeliveryWorker) Prepare(ctx context.Context, local Store) (*PreparedOutbound, error) {
	if w.Slack != nil && w.Slack.Blocked() {
		return nil, nil
	}
	claimed, err := local.ClaimDelivery(ctx)
	if err != nil || claimed == nil {
		return nil, err
	}
	d := *claimed
	var metadata *DeliveryContext
	if w.Policy != nil || w.ConversationURL != nil || d.FinalizeOnly {
		metadata, err = local.GetDeliveryContext(ctx, d)
	}
	if err != nil {
		metadata = nil
	}
	notice := w.failureNotice(d, metadata)
	prepared := &PreparedOutbound{ContextOwned: d.ContextOwned}
	prepared.notSent = func(cause error) OutboundResult { return w.notSent(d, notice, cause, "context") }
	if d.FinalizeOnly {
		// This is a local disposition of legacy/exhausted work, even if its
		// publication metadata is no longer available. Complete it under the
		// current owner so retention cannot remove its target before receipt.
		result := DeliveryResult{Outcome: DeliveryOutcomeNotSent, Code: "budget_exhausted", Category: "budget_exhausted", FailureNotice: notice, FinishedAt: time.Now(), Operation: "chat.postMessage", Stage: "finalize", ErrorOrigin: "local"}
		if err := local.FinishDelivery(ctx, d, result); err != nil {
			return nil, err
		}
		// Keep the ordinary worked/permit lifecycle without retaining a local
		// facade, context lease, HTTP operation or deferred native mutation.
		return &PreparedOutbound{send: func(context.Context) OutboundResult { return OutboundResult{} }}, nil
	}
	if err != nil {
		prepareErr := err
		prepared.send = func(context.Context) OutboundResult { return w.notSent(d, notice, prepareErr, "prepare") }
		return prepared, nil
	}
	fresh := w.verifiedJob != d.JobID || time.Since(w.verifiedAt) >= time.Minute
	prepared.send = func(sendCtx context.Context) OutboundResult {
		if err := sendCtx.Err(); err != nil {
			return w.notSent(d, notice, err, "context")
		}
		if w.Policy != nil {
			if err := w.Policy.AuthorizeDelivery(sendCtx, *metadata, fresh); err != nil {
				if sendCtx.Err() != nil {
					return w.notSent(d, notice, sendCtx.Err(), "context")
				}
				if errors.Is(err, ErrDenied) {
					result := prerequisiteDeliveryResult(DeliveryResult{Outcome: DeliveryOutcomeNotSent, Code: "policy_denied", Category: "policy_denied", FailureNotice: notice, Stage: "policy", ErrorOrigin: "local", Permanent: true}, err)
					return w.deliveryResult(d, result,
						&DeliveryIssue{ID: d.ID, JobID: d.JobID, State: "abandoned", Reason: "policy_denied"})
				}
				cause := ErrMetadataUnavailable
				if errors.Is(err, ErrSlackAuth) {
					cause = ErrSlackAuth
				}
				return w.notSent(d, notice, WithSlackDiagnostics(cause, err), "policy")
			}
			if fresh {
				w.verifiedJob, w.verifiedAt = d.JobID, time.Now()
			}
		}
		if err := sendCtx.Err(); err != nil {
			return w.notSent(d, notice, err, "context")
		}
		started := time.Now()
		ts, sendErr := w.Sender.Send(sendCtx, d)
		now := time.Now()
		duration := now.Sub(started).Milliseconds()
		result := DeliveryResult{Outcome: DeliveryOutcomeUnknown, DurationMS: &duration, FinishedAt: now, Category: "unknown", FailureNotice: notice, Operation: "chat.postMessage", Stage: "call"}
		if sendErr == nil && ts != "" {
			result.Outcome, result.SlackTS, result.Category = DeliveryOutcomeDelivered, ts, ""
			result.Stage, result.ErrorOrigin = "receipt", ""
			return w.deliveryResult(d, result, nil)
		}
		var classified *SendError
		if errors.As(sendErr, &classified) {
			result.Diagnostics = SafeDeliveryDiagnostics(classified.Diagnostics)
			if classified.Operation != "" {
				result.Operation = classified.Operation
			}
			if classified.Stage != "" {
				result.Stage = classified.Stage
			}
			if classified.ErrorOrigin != "" {
				result.ErrorOrigin = classified.ErrorOrigin
			}
			if classified.Category != "" {
				result.Category = classified.Category
			}
			result.Code, result.HTTPStatus = classified.Code, classified.HTTPStatus
			if classified.NotSent {
				result.Outcome = DeliveryOutcomeNotSent
				result.Permanent = classified.Kind == SendRejected
				result.ErrorOrigin = "local"
			} else {
				switch classified.Kind {
				case SendRateLimited:
					if classified.RetryAfter > 0 {
						result.Outcome, result.Category = DeliveryOutcomeRejected, "rate_limited"
						result.RateLimitedUntil = now.Add(classified.RetryAfter)
						retryMS := classified.RetryAfter.Milliseconds()
						result.RetryAfterMS = &retryMS
						return w.deliveryResult(d, result, nil)
					}
				case SendCredentials:
					result.Outcome, result.Category = DeliveryOutcomeRejected, "slack_auth_rejected"
					return w.deliveryResult(d, result, classified)
				case SendRejected:
					result.Outcome = DeliveryOutcomeRejected
					if d.Format == ReplyMarkdown && ResponseDelivery(d.Kind) && MarkdownRejection(classified.Code) {
						result.Replacement = w.markdownRecovery(d)
						if result.Diagnostics == nil {
							result.Diagnostics = &DeliveryDiagnostics{}
						}
						result.Diagnostics.Recovery = RecoveryDiagnostics(d, result.Replacement)
					} else if d.Attempts < MaxDeliveryAttempts && (classified.Code == "msg_too_long" || classified.Code == "msg_blocks_too_long") {
						if replacement, ok := ShortenDelivery(d, w.conversationURL(metadata), w.DisplayName); ok {
							result.Replacement = &DeliveryReplacement{Mode: ReplacementShorten, Parts: []ReplyPart{*replacement}}
							result.Details = fmt.Sprintf("payload_shortened from_characters=%d to_characters=%d", utf8.RuneCountInString(d.Text), utf8.RuneCountInString(replacement.Text))
							if result.Diagnostics == nil {
								result.Diagnostics = &DeliveryDiagnostics{}
							}
							result.Diagnostics.Shortening = &DeliveryShorteningDiagnostics{FromCharacters: utf8.RuneCountInString(d.Text), ToCharacters: utf8.RuneCountInString(replacement.Text)}
						}
					}
				}
			}
		}
		return w.deliveryIssue(d, result, string(result.Outcome))
	}
	return prepared, nil
}

func (w *DeliveryWorker) markdownRecovery(d SlackOutgoingMessage) *DeliveryReplacement {
	limit := DefaultMarkdownMaxSplitDepth
	if w.MaxMarkdownSplitDepth != nil {
		limit = *w.MaxMarkdownSplitDepth
	}
	reason := "split_depth_exhausted"
	if d.MarkdownSplitDepth < limit {
		if parts, ok := SplitMarkdown(d.Text); ok {
			return &DeliveryReplacement{Mode: ReplacementMarkdownSplit, Parts: parts, MaxSplitDepth: limit}
		}
		reason = "no_safe_markdown_split"
	}
	return &DeliveryReplacement{Mode: ReplacementPlainFallback, Parts: RenderText(d.Text), MaxSplitDepth: limit, Reason: reason}
}

func (w *DeliveryWorker) conversationURL(metadata *DeliveryContext) string {
	if w.ConversationURL == nil || metadata == nil || metadata.ConversationBinding == nil {
		return ""
	}
	return w.ConversationURL(metadata.ConversationBinding.ConversationID)
}

func (w *DeliveryWorker) failureNotice(d SlackOutgoingMessage, metadata *DeliveryContext) *ReplyPart {
	return DeliveryFailureNoticePart(d, w.conversationURL(metadata), w.DisplayName)
}

func (w *DeliveryWorker) notSent(d SlackOutgoingMessage, notice *ReplyPart, cause error, stage string) OutboundResult {
	result := DeliveryResult{Outcome: DeliveryOutcomeNotSent, Code: "send_not_started", Category: "not_sent", FailureNotice: notice, Operation: "chat.postMessage", Stage: stage, ErrorOrigin: "local"}
	result = prerequisiteDeliveryResult(result, cause)
	if errors.Is(cause, context.Canceled) {
		result.Code, result.Category = "canceled", "canceled"
	} else if errors.Is(cause, context.DeadlineExceeded) {
		result.Code, result.Category = "deadline_exceeded", "timeout"
	} else if errors.Is(cause, ErrMetadataUnavailable) {
		result.Category = "metadata_unavailable"
		if stage == "policy" && IsTransientSlack(cause) {
			// FinishDelivery owns the durable attempt budget and retry delay.
			// Only a server-provided cooldown should pause other publications.
			if delay := SlackRetryDelay(cause, 0); delay > 0 {
				ms := delay.Milliseconds()
				result.RetryAfterMS = &ms
				result.FinishedAt = time.Now()
				result.RateLimitedUntil = result.FinishedAt.Add(delay)
			}
			return w.deliveryIssue(d, result, "policy_unavailable")
		}
	} else if errors.Is(cause, ErrSlackAuth) {
		result.Category = "slack_auth_rejected"
	}
	if (d.Kind == DeliveryAuthenticationNotice || d.Kind == DeliveryElicitationNotice) && errors.Is(cause, ErrMetadataUnavailable) {
		cause = nil // Existing temporary per-user metadata failure is nonfatal.
	}
	return w.deliveryResult(d, result, cause)
}

func (w *DeliveryWorker) deliveryIssue(d SlackOutgoingMessage, result DeliveryResult, reason string) OutboundResult {
	state := "pending"
	if result.Replacement.Expands() {
		state = "skipped"
	} else if d.Attempts >= MaxDeliveryAttempts || result.Permanent || result.Outcome == DeliveryOutcomeRejected && result.Replacement == nil {
		state = "abandoned"
	}
	return w.deliveryResult(d, result, &DeliveryIssue{ID: d.ID, JobID: d.JobID, State: state, Reason: reason})
}

func prerequisiteDeliveryResult(result DeliveryResult, cause error) DeliveryResult {
	var diagnostic *SlackFailure
	if errors.As(cause, &diagnostic) {
		if diagnostic.Code != "" {
			result.Code = diagnostic.Code
		}
		if diagnostic.Category != "" {
			result.Category = diagnostic.Category
		}
		result.HTTPStatus = diagnostic.HTTPStatus
		result.Diagnostics = SafeDeliveryDiagnostics(diagnostic.Diagnostics)
		result.ErrorOrigin = diagnostic.ErrorOrigin
		if diagnostic.Operation != "" || diagnostic.Phase != "" || diagnostic.Stage != "" {
			if result.Diagnostics == nil {
				result.Diagnostics = &DeliveryDiagnostics{}
			}
			result.Diagnostics.Cause = &DeliveryCauseDiagnostics{Operation: diagnostic.Operation, Phase: diagnostic.Phase, Stage: diagnostic.Stage, Category: diagnostic.Category}
		}
	}
	return result
}

func (w *DeliveryWorker) deliveryResult(d SlackOutgoingMessage, result DeliveryResult, cause error) OutboundResult {
	if result.FinishedAt.IsZero() {
		result.FinishedAt = time.Now()
	}
	if result.Operation == "" {
		result.Operation = "chat.postMessage"
	}
	result.Diagnostics = DeliveryResultDiagnostics(result)
	if result.Diagnostics.Receipt == nil && result.Outcome == DeliveryOutcomeDelivered {
		result.Diagnostics.Receipt = &DeliveryReceiptDiagnostics{ExpectedChannelID: d.ChannelID, ExpectedThreadTS: d.RootTS, MessageTS: result.SlackTS}
	}
	var issue *DeliveryIssue
	if errors.As(cause, &issue) {
		issue.AttemptNumber, issue.Operation, issue.Stage, issue.ErrorOrigin = d.Attempts, result.Operation, result.Stage, result.ErrorOrigin
		issue.Diagnostics = result.Diagnostics
		issue.Code, issue.Category, issue.HTTPStatus = result.Code, result.Category, result.HTTPStatus
		issue.DurationMS = result.DurationMS
	}
	next := result.RateLimitedUntil
	if result.DurationMS != nil && result.FinishedAt.Add(w.Interval).After(next) {
		next = result.FinishedAt.Add(w.Interval)
	}
	return OutboundResult{Err: cause, NotBefore: next, commitFailed: func(err error) { w.logReceiptFailure(d, result, err) }, commit: func(ctx context.Context, local Store) error {
		if err := local.FinishDelivery(ctx, d, result); err != nil {
			return err
		}
		if result.Outcome == DeliveryOutcomeDelivered && w.OnDelivered != nil {
			delivered := d
			delivered.SlackTS = result.SlackTS
			w.OnDelivered(delivered)
		}
		return nil
	}}
}
