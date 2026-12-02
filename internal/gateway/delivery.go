package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type SendErrorKind string

const (
	SendRateLimited SendErrorKind = "rate_limited"
	SendRejected    SendErrorKind = "rejected"
	SendCredentials SendErrorKind = "credentials"
	SendUnknown     SendErrorKind = "unknown"
)

// SendError never retains upstream errors, bodies, URLs, credentials or content.
type SendError struct {
	TokenType  string // role of the credential used by the known operation
	Phase      string // fixed operation name; never inferred from error text
	Code       string // bounded Slack API error identifier, sanitized by the adapter
	Kind       SendErrorKind
	RetryAfter time.Duration
	Category   string // fixed diagnostic category; never an upstream error string
	HTTPStatus int    // zero when the SDK did not expose an HTTP status
}

func (e *SendError) Error() string { return "Slack delivery: " + string(e.Kind) }

// DeliveryIssue denotes a durably quarantined delivery, not a fatal runtime
// error. Other threads can continue. Store errors and credential failures stop
// the runtime instead of leaving an invisible claimed job behind.
type DeliveryIssue struct {
	ID         int64
	JobID      int64
	State      string
	Reason     string
	Category   string
	Code       string
	HTTPStatus int
	DurationMS int64
}

func (e *DeliveryIssue) Error() string { return fmt.Sprintf("delivery %d: %s", e.ID, e.State) }

type DeliveryWorker struct {
	Store  Store
	Sender SlackSender
	Policy DeliveryPolicy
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
	claimed, err := local.ClaimDelivery(ctx)
	if err != nil || claimed == nil {
		return nil, err
	}
	d := *claimed
	var metadata *DeliveryContext
	if w.Policy != nil {
		metadata, err = local.GetDeliveryContext(ctx, d)
	}
	if err != nil {
		prepareErr := err
		return &PreparedOutbound{ContextOwned: d.ContextOwned, send: func(context.Context) OutboundResult {
			return deliveryNotSent(d, prepareErr)
		}}, nil
	}
	fresh := w.verifiedJob != d.JobID || time.Since(w.verifiedAt) >= time.Minute
	return &PreparedOutbound{ContextOwned: d.ContextOwned, send: func(sendCtx context.Context) OutboundResult {
		if err := sendCtx.Err(); err != nil {
			return deliveryNotSent(d, err)
		}
		if w.Policy != nil {
			if err := w.Policy.AuthorizeDelivery(sendCtx, *metadata, fresh); err != nil {
				if sendCtx.Err() != nil {
					return deliveryNotSent(d, sendCtx.Err())
				}
				if errors.Is(err, ErrDenied) {
					return OutboundResult{Err: &DeliveryIssue{ID: d.ID, JobID: d.JobID, State: "failed", Reason: "policy_denied"},
						commit: func(ctx context.Context, local Store) error { return local.FailDelivery(ctx, d.ID) }}
				}
				cause := ErrMetadataUnavailable
				if errors.Is(err, ErrSlackAuth) {
					cause = ErrSlackAuth
				}
				return deliveryNotSent(d, WithSlackDiagnostics(cause, err))
			}
			if fresh {
				w.verifiedJob, w.verifiedAt = d.JobID, time.Now()
			}
		}
		if err := sendCtx.Err(); err != nil {
			return deliveryNotSent(d, err)
		}
		started := time.Now()
		ts, sendErr := w.Sender.Send(sendCtx, d)
		now := time.Now()
		result := OutboundResult{NotBefore: now.Add(w.Interval)}
		if sendErr == nil && ts != "" {
			result.commit = func(ctx context.Context, local Store) error {
				if err := local.Delivered(ctx, d.ID, ts); err != nil {
					return err
				}
				if w.OnDelivered != nil {
					delivered := d
					delivered.SlackTS = ts
					w.OnDelivered(delivered)
				}
				return nil
			}
			return result
		}
		issue := &DeliveryIssue{ID: d.ID, JobID: d.JobID, Category: "unknown", DurationMS: now.Sub(started).Milliseconds()}
		var classified *SendError
		if errors.As(sendErr, &classified) {
			if classified.Category != "" {
				issue.Category = classified.Category
			}
			issue.Code, issue.HTTPStatus = classified.Code, classified.HTTPStatus
			switch classified.Kind {
			case SendRateLimited:
				if classified.RetryAfter > 0 {
					retry := now.Add(classified.RetryAfter)
					if retry.After(result.NotBefore) {
						result.NotBefore = retry
					}
					result.commit = func(ctx context.Context, local Store) error { return local.RetryDelivery(ctx, d.ID, retry) }
					return result
				}
			case SendCredentials:
				result.Err = classified
				result.commit = func(ctx context.Context, local Store) error { return local.RetryDelivery(ctx, d.ID, now) }
				return result
			case SendRejected:
				issue.State = "failed"
				result.Err = issue
				result.commit = func(ctx context.Context, local Store) error { return local.FailDelivery(ctx, d.ID) }
				return result
			}
		}
		issue.State = "delivery_unknown"
		result.Err = issue
		result.commit = func(ctx context.Context, local Store) error { return local.DeliveryUnknown(ctx, d.ID) }
		return result
	}}, nil
}

func deliveryNotSent(d SlackOutgoingMessage, cause error) OutboundResult {
	retry := time.Now()
	// No Slack message request was sent. A temporary metadata lookup failure
	// can safely retry the existing delivery without stopping the integration.
	if d.Kind == DeliveryAuthenticationNotice && errors.Is(cause, ErrMetadataUnavailable) {
		retry = retry.Add(5 * time.Second)
		// Delay only this row. NotBefore is a physical-bot cooldown and would
		// unnecessarily delay other users whose Slack metadata is available.
		return OutboundResult{commit: func(ctx context.Context, local Store) error {
			return local.RetryDelivery(ctx, d.ID, retry)
		}}
	}
	return OutboundResult{Err: cause, commit: func(ctx context.Context, local Store) error {
		return local.RetryDelivery(ctx, d.ID, retry)
	}}
}
