package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

const (
	DefaultStatusRefresh      = 30 * time.Second
	StatusRetry               = 30 * time.Second
	AgentSessionRefresh       = 10 * time.Minute
	DeliveryStatusFinalPrefix = "delivery_status_final:"
)

type StatusMode string

const (
	StatusMessage      StatusMode = "message"
	StatusAgentSession StatusMode = "agent_session"
	StatusHybrid       StatusMode = "hybrid"
)

// StatusTarget identifies one concrete operation, independently of the question's
// persisted presentation mode. Hybrid questions publish to both targets.
type StatusTarget string

const (
	StatusTargetMessage      StatusTarget = "message"
	StatusTargetAgentSession StatusTarget = "agent_session"
)

// StatusReceipt separates a message timestamp from a session acknowledgement.
// AgentStatus is our app's state; SessionStatus may include other apps' work.
type StatusReceipt struct {
	SlackTS                             string
	Acknowledged                        bool
	AgentStatus, SessionStatus, Warning string
}

// GatewayJobProgress is a claimed snapshot. Destination and author must be checked
// against the durable job before any Slack operation, including updates.
type GatewayJobProgress struct {
	IntegrationID         int64
	JobID                 int64
	ConversationBindingID int64
	ContextOwned          bool
	Mode                  StatusMode
	Target                StatusTarget
	Surface               MessageSurface
	InitiatorUserID       string
	SessionState          string
	ThreadKey
	MessageTS       string
	SlackTS         string
	Phase           string
	Revision        int64
	CreatedAt       time.Time
	ObservedState   string
	ObservedAt      time.Time
	Terminal        bool
	Submitted       bool
	DeliveryBlocked bool
}

// FinalDeliveryStatus consumes one terminal message edit; its failure must not
// keep a completed response in an endless status-update retry cycle.
func (s GatewayJobProgress) FinalDeliveryStatus() bool {
	if s.Target != StatusTargetMessage || !s.Terminal {
		return false
	}
	switch s.Phase {
	case "delivery_uncertain", "completed", "completed_shortened", "delivered":
		return true
	}
	return false
}

type StatusSender interface {
	SendStatus(context.Context, GatewayJobProgress, string) (StatusReceipt, error)
}

type StatusResult struct {
	SlackTS                             string
	Acknowledged                        bool
	AgentStatus, SessionStatus, Warning string
	State                               string // ready, settled, failed, delivery_unknown
	Reason                              string
	RetryAt                             time.Time
	RateLimitedUntil                    time.Time
	NextRefreshAt                       time.Time
	// Observation-only fields share the existing Slack diagnostic contract.
	// FinishStatus persists the established state/reason and scheduling fields.
	Outcome      DeliveryOutcome
	Failure      *SlackFailure
	RetryAfterMS *int64
}

type StatusStore interface {
	RecordObservation(context.Context, int64, string, time.Time) error
	// kind is urgent, heartbeat, backend_recovering, backend_blocked, or
	// integration_terminal, or terminal (legacy authentication shutdown only).
	ClaimStatus(context.Context, time.Time, string) (*GatewayJobProgress, error)
	GetStatusContext(context.Context, GatewayJobProgress) (*DeliveryContext, error)
	FinishStatus(context.Context, GatewayJobProgress, StatusResult, time.Time) error
}

func StatusText(s GatewayJobProgress, now time.Time, displayName string) string {
	if ConversationClosed(s.Phase) {
		return "This Slack thread is closed for further requests. Start a new thread to continue."
	}
	name := strings.TrimSpace(displayName)
	connection, contacting := "Connection to the agent", "Contacting the agent…"
	working, queued := "Processing your request.", "Your request is queued."
	failed, canceled := "The request could not be completed.", "The request was canceled."
	signIn, session, destination := "Sign in", "Your session", ""
	if name != "" {
		connection, contacting = "Connection to "+name, "Contacting "+name+"…"
		working, queued = name+" is working on your request.", name+" has queued your request."
		failed, canceled = name+" could not complete this request.", name+" canceled this request."
		signIn, session, destination = "Sign in to "+name, "Your "+name+" session", " to "+name
	}
	text := map[string]string{
		"received":                   "Received your request. Waiting to start.",
		"queued":                     "Your request is queued behind an earlier request in this thread.",
		"blocked":                    "This request is blocked by an earlier request that needs operator attention.",
		"contacting":                 contacting,
		"uploading":                  "Preparing your files…",
		"waiting_for_user":           "Needs your input. Open the form in this thread to continue.",
		"attachment_failed":          "The files could not be prepared. Your question was not submitted.",
		"running":                    working,
		"backend_queued":             queued,
		"backend_recovering":         connection + " is temporarily unavailable. We are checking your existing request; it will not be submitted again.",
		"backend_blocked":            connection + " requires administrator attention. Your existing request will not be submitted again.",
		"authentication_required":    signIn + " using the link in this thread. An existing request will not be submitted again.",
		"authentication_unavailable": session + " is temporarily unavailable. An existing request will not be submitted again.",
		"authentication_completed":   "Sign-in has completed. Your question was not submitted. Send it again.",
		"not_submitted":              "This question was not submitted" + destination + ". Please try again after the connection is restored.",
		"checking":                   "Checking your existing request; it will not be submitted again.",
		"delivering":                 "The response is ready. Delivering it to this thread…",
		"delivered":                  "The response has been posted below.",
		"completed":                  "Completed. The response has been posted below.",
		"completed_shortened":        "Completed. A shortened response has been posted below.",
		"failed":                     failed,
		"canceled":                   canceled,
		"needs_review":               "This request needs operator attention. It will not be retried automatically.",
		"delivery_uncertain":         "The full response could not be confirmed as delivered to Slack.",
		"integration_changed":        IntegrationNotice("integration_changed"),
		"integration_removed":        IntegrationNotice("integration_removed"),
	}[s.Phase]
	if text == "" {
		text = "Checking the request status."
	}
	if s.Phase == "delivery_uncertain" && s.DeliveryBlocked {
		text = "Delivery of this response is paused because an earlier response in this thread could not be confirmed as delivered."
	}
	if !s.Submitted {
		switch s.Phase {
		case "authentication_required":
			text = "This question was not submitted. " + signIn + " using the link in this thread, then send your question again."
		case "authentication_unavailable":
			text = session + " is temporarily unavailable. This question was not submitted; please try again later."
		}
	}
	if s.Phase == "waiting_for_user" {
		return RenderText(text)[0].Text
	}
	elapsed := max(time.Duration(0), now.Sub(s.CreatedAt)).Truncate(time.Second)
	return RenderText(fmt.Sprintf("%s Elapsed: %s.", text, elapsed))[0].Text
}

type StatusWorker struct {
	Store           Store
	Slack           SlackAvailability
	Sender          StatusSender
	Policy          DeliveryPolicy
	Backend         BackendAvailability
	Now             func() time.Time
	RefreshInterval time.Duration
	DisplayName     string
	Log             *slog.Logger
	OnStatus        func(GatewayJobProgress, StatusResult, time.Time)
}

func (w *StatusWorker) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *StatusWorker) Step(ctx context.Context, kind string) (bool, error) {
	var prepared *PreparedOutbound
	err := InThread(ctx, w.Store, func(local Store) error {
		var prepareErr error
		prepared, prepareErr = w.Prepare(ctx, local, kind)
		if prepareErr == nil && prepared != nil {
			prepareErr = prepared.AcquireContext(ctx, local)
		}
		return prepareErr
	})
	if err != nil || prepared == nil {
		return false, err
	}
	defer prepared.Release()
	return true, commitOutbound(prepared.Context(ctx), w.Store, prepared.Send(ctx))
}

// Prepare performs only native claims/context reads. Policy and Slack calls are
// deferred until Send, after the owner and its DB executor have been released.
func (w *StatusWorker) Prepare(ctx context.Context, local Store, kind string) (*PreparedOutbound, error) {
	if w.Slack != nil && w.Slack.Blocked() {
		return nil, nil
	}
	if w.Backend != nil && kind != "terminal" && kind != "integration_terminal" {
		switch w.Backend.State() {
		case BackendStarting, BackendRecovering:
			kind = "backend_recovering"
		case BackendBlocked:
			kind = "backend_blocked"
		}
	}
	claimed, err := local.ClaimStatus(ctx, w.now(), kind)
	if err != nil || claimed == nil {
		return nil, err
	}
	s := *claimed
	prepared := &PreparedOutbound{ContextOwned: s.ContextOwned}
	if s.FinalDeliveryStatus() {
		prepared.notSent = func(cause error) OutboundResult { return w.statusNotSent(s, cause) }
	}
	metadata, err := local.GetStatusContext(ctx, s)
	if err != nil {
		prepareErr := err
		prepared.send = func(context.Context) OutboundResult {
			return w.statusNotSent(s, prepareErr)
		}
		return prepared, nil
	}
	prepared.send = func(sendCtx context.Context) OutboundResult {
		if err := sendCtx.Err(); err != nil {
			return w.statusNotSent(s, err)
		}
		var policyErr error
		if w.Policy == nil {
			policyErr = ErrMetadataUnavailable
		} else {
			// Preserve the original author and verify every status operation.
			policyErr = w.Policy.AuthorizeDelivery(sendCtx, *metadata, true)
		}
		if policyErr != nil {
			if sendCtx.Err() != nil {
				return w.statusNotSent(s, sendCtx.Err())
			}
			now := w.now()
			result := StatusResult{State: "ready", Reason: "policy_unavailable", RetryAt: now.Add(StatusRetry), Outcome: DeliveryOutcomeNotSent}
			var cause error = ErrMetadataUnavailable
			if errors.Is(policyErr, ErrDenied) {
				result.State, result.Reason, cause = "failed", "policy_denied", nil
			} else if errors.Is(policyErr, ErrSlackAuth) {
				cause = ErrSlackAuth
			} else if IsTransientSlack(policyErr) {
				// The scheduler can retry this status after fresh authorization.
				// Returning a metadata error here would stop the whole integration.
				cause = nil
				if delay := SlackRetryDelay(policyErr, 0); delay > 0 {
					ms := delay.Milliseconds()
					result.RetryAfterMS = &ms
					result.RateLimitedUntil = now.Add(delay)
					result.RetryAt = now.Add(max(StatusRetry, delay))
				}
			}
			if cause != nil {
				cause = WithSlackDiagnostics(cause, policyErr)
			}
			result.Failure = statusFailure(s, policyErr, "policy", result.Reason)
			if result.Failure.ErrorOrigin == "" {
				result.Failure.ErrorOrigin = "local"
			}
			return w.statusResult(s, result, cause)
		}
		if err := sendCtx.Err(); err != nil {
			return w.statusNotSent(s, err)
		}
		text := ""
		visible := s
		if w.Backend != nil && s.Submitted && !s.Terminal && s.Phase != "delivering" {
			switch w.Backend.State() {
			case BackendStarting, BackendRecovering:
				visible.Phase = "backend_recovering"
			case BackendBlocked:
				visible.Phase = "backend_blocked"
			}
		}
		if s.Target != StatusTargetAgentSession {
			text = StatusText(visible, w.now(), w.DisplayName)
		}
		receipt, sendErr := w.Sender.SendStatus(sendCtx, s, text)
		result := StatusResult{State: "ready", SlackTS: receipt.SlackTS, Acknowledged: receipt.Acknowledged, Outcome: DeliveryOutcomeDelivered,
			AgentStatus: receipt.AgentStatus, SessionStatus: receipt.SessionStatus, Warning: receipt.Warning}
		var fatal error
		valid := receipt.SlackTS != "" && (s.SlackTS == "" || receipt.SlackTS == s.SlackTS)
		if s.Target == StatusTargetAgentSession {
			valid = receipt.Acknowledged && receipt.SlackTS == ""
		}
		if sendErr == nil && valid {
			if s.Terminal {
				result.State = "settled"
			}
		} else {
			result.Outcome = DeliveryOutcomeUnknown
			result.Failure = statusFailure(s, sendErr, "call", "unknown")
			if sendErr == nil {
				// This is the existing receipt check, not another send attempt.
				result.Failure.Stage, result.Failure.ErrorOrigin, result.Failure.Category = "receipt", "local", "invalid_receipt"
				result.Failure.Diagnostics = SafeDeliveryDiagnostics(&DeliveryDiagnostics{Receipt: &DeliveryReceiptDiagnostics{
					ExpectedChannelID: s.ChannelID, ExpectedThreadTS: s.RootTS, ExpectedMessageTS: s.SlackTS, MessageTS: receipt.SlackTS,
				}})
			}
			result.SlackTS, result.Acknowledged, result.AgentStatus, result.SessionStatus, result.Warning = "", false, "", "", ""
			result.Reason, result.RetryAt = "send_unknown", w.now().Add(StatusRetry)
			if s.Target != StatusTargetAgentSession && s.SlackTS == "" {
				result.State = "delivery_unknown"
			}
			var classified *SendError
			if errors.As(sendErr, &classified) {
				switch classified.Kind {
				case SendRateLimited, SendCredentials, SendRejected:
					result.Outcome = DeliveryOutcomeRejected
				}
				if classified.NotSent {
					result.Outcome = DeliveryOutcomeNotSent
				}
				if classified.RetryAfter > 0 {
					ms := classified.RetryAfter.Milliseconds()
					result.RetryAfterMS = &ms
				}
				switch classified.Kind {
				case SendRateLimited:
					if classified.RetryAfter > 0 {
						result.State, result.Reason, result.RetryAt = "ready", "rate_limited", w.now().Add(classified.RetryAfter)
						result.RateLimitedUntil = result.RetryAt
					}
				case SendCredentials:
					result.State, result.Reason, fatal = "ready", "slack_auth_rejected", ErrSlackAuth
					fatal = WithSlackDiagnostics(fatal, classified)
				case SendRejected:
					result.State, result.Reason = "failed", "slack_rejected"
					if classified.Code != "" {
						result.Reason = classified.Code
					}
				}
			}
		}
		return w.statusResult(s, result, fatal)
	}
	return prepared, nil
}

func (w *StatusWorker) statusNotSent(s GatewayJobProgress, cause error) OutboundResult {
	result := StatusResult{State: "ready", Reason: "send_not_started", RetryAt: w.now(), Outcome: DeliveryOutcomeNotSent,
		Failure: statusFailure(s, cause, "prepare", "preparation_failed")}
	if result.Failure.ErrorOrigin == "" {
		result.Failure.ErrorOrigin = "local"
	}
	switch {
	case errors.Is(cause, context.Canceled):
		result.Failure.Stage, result.Failure.Category = "context", "canceled"
	case errors.Is(cause, context.DeadlineExceeded):
		result.Failure.Stage, result.Failure.Category = "context", "deadline_exceeded"
	}
	return w.statusResult(s, result, cause)
}

func (w *StatusWorker) statusResult(s GatewayJobProgress, result StatusResult, cause error) OutboundResult {
	if s.FinalDeliveryStatus() {
		reason := result.Reason
		result.State = "failed"
		if result.SlackTS != "" {
			result.State, reason = "settled", "confirmed"
		} else if reason == "" {
			reason = "unconfirmed"
		}
		result.Reason = DeliveryStatusFinalPrefix + reason
		result.RetryAt, result.NextRefreshAt = time.Time{}, time.Time{}
	}
	return OutboundResult{Err: cause, NotBefore: result.RateLimitedUntil,
		commitFailed: func(err error) { w.logStatusReceiptFailure(s, result, err) }, commit: func(ctx context.Context, local Store) error {
			now := w.now()
			if (result.SlackTS != "" || result.Acknowledged) && !s.FinalDeliveryStatus() && s.Phase != "waiting_for_user" {
				interval := w.RefreshInterval
				if interval <= 0 {
					interval = DefaultStatusRefresh
				}
				if s.Target == StatusTargetAgentSession {
					interval = AgentSessionRefresh
				}
				result.NextRefreshAt = now.Add(interval)
			}
			if err := local.FinishStatus(ctx, s, result, now); err != nil {
				return err
			}
			if w.OnStatus != nil {
				w.OnStatus(s, result, now)
			}
			return nil
		}}
}

// OutboundWorker owns every Slack write. Urgent status changes alternate with
// final parts; heartbeats run only when neither higher priority group is ready.
// The Store gates both groups using durable workspace Retry-After deadlines.
type OutboundWorker struct {
	SlackOutgoingMessage *DeliveryWorker
	Status               *StatusWorker
	Interval             time.Duration
	Now                  func() time.Time
	nextSend             time.Time
	preferStatus         bool
}

func (w *OutboundWorker) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

// NextReadyAt is read by the dispatch owner only between Step calls.
func (w *OutboundWorker) NextReadyAt() time.Time { return w.nextSend }

func (w *OutboundWorker) Step(ctx context.Context) (bool, error) {
	if w.now().Before(w.nextSend) {
		return false, nil
	}
	store := w.SlackOutgoingMessage.Store
	var prepared *PreparedOutbound
	err := InThread(ctx, store, func(local Store) error {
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
	return true, commitOutbound(prepared.Context(ctx), store, result)
}

// Prepare retains existing priorities/fairness using only local native work.
// The process bot coordinator owns pacing while the returned operation runs.
func (w *OutboundWorker) Prepare(ctx context.Context, local Store) (*PreparedOutbound, error) {
	prepared, err := w.Status.Prepare(ctx, local, "integration_terminal")
	if prepared != nil || err != nil {
		return w.paced(prepared), err
	}
	if w.preferStatus {
		prepared, err = w.Status.Prepare(ctx, local, "urgent")
		if prepared != nil || err != nil {
			w.preferStatus = false
			return w.paced(prepared), err
		}
	}
	prepared, err = w.SlackOutgoingMessage.Prepare(ctx, local)
	if prepared != nil || err != nil {
		w.preferStatus = true
		return w.paced(prepared), err
	}
	prepared, err = w.Status.Prepare(ctx, local, "urgent")
	if prepared != nil || err != nil {
		w.preferStatus = false
		return w.paced(prepared), err
	}
	prepared, err = w.Status.Prepare(ctx, local, "heartbeat")
	return w.paced(prepared), err
}

func (w *OutboundWorker) paced(prepared *PreparedOutbound) *PreparedOutbound {
	if prepared == nil {
		return nil
	}
	paced := *prepared
	paced.send = func(ctx context.Context) OutboundResult {
		result := prepared.Send(ctx)
		if next := w.now().Add(w.Interval); result.NotBefore.Before(next) {
			result.NotBefore = next
		}
		return result
	}
	return &paced
}

// TerminalStep is used only after normal workers have joined during a backend
// authentication shutdown. It cannot claim queries, final replies or heartbeats.
func (w *OutboundWorker) TerminalStep(ctx context.Context) (bool, error) {
	if delay := w.nextSend.Sub(w.now()); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	worked, err := w.Status.Step(ctx, "terminal")
	if worked {
		w.nextSend = w.now().Add(w.Interval)
	}
	return worked, err
}
