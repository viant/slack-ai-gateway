package gateway

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	slackpresentation "github.com/viant/agently-core/sdk/slack"
)

// Worker handles one durably claimed job at a time. Multiple workers can serve
// different threads; the Store prevents concurrent queries in the same thread.
type Worker struct {
	Store              Store
	Policy             AccessPolicy
	Clients            AgentlyClientFactory
	Backend            BackendLifecycle
	Slack              SlackAvailability
	UserAuthentication UserAuthentication
	Files              FileDownloader
	ElicitationUI      ElicitationUI
	AgentID            string
	Timing             QueryTiming
	ResponseMode       slackpresentation.ResponseMode
	DisplayName        string
	Log                *slog.Logger
	// Execute transfers a durably marked query/attachment to runtime ownership.
	// When unset, Step executes synchronously (e.g. command and contract tests).
	Execute func(func() error)
	// OnThreadClosed runs only after the local thread closure is persisted.
	// It receives correlation metadata and a fixed reason code, never query text.
	OnThreadClosed func(jobID int64, requestID, reason string)
	finalSince     time.Time
	finalDeadline  time.Time
	contextLease   *queryContextLease
	slackEpoch     uint64
}

type queryContextLease struct {
	ctx         context.Context
	release     func()
	transferred bool
}

// Zero values select the stage C defaults. Shorter values are useful in tests.
type QueryTiming struct {
	Timeout       time.Duration
	PollInitial   time.Duration
	PollMax       time.Duration
	UserInputPoll time.Duration
	MaxWait       time.Duration
}

// ReconciliationMaxWait bounds one continuous loss of observation, not the
// duration of an execution whose current state has been confirmed.
const ReconciliationMaxWait = 20 * time.Minute

func (t QueryTiming) defaults() QueryTiming {
	if t.Timeout <= 0 {
		t.Timeout = 120 * time.Second
	}
	if t.PollInitial <= 0 {
		t.PollInitial = 2 * time.Second
	}
	if t.PollMax <= 0 {
		t.PollMax = 15 * time.Second
	}
	if t.UserInputPoll <= 0 {
		t.UserInputPoll = 30 * time.Second
	}
	if t.MaxWait <= 0 {
		t.MaxWait = ReconciliationMaxWait
	}
	return t
}

func (w Worker) Step(ctx context.Context) (worked bool, resultErr error) {
	defer func() {
		resultErr = contextRetirementResult(ctx, resultErr)
	}()
	release := RetainThread(w.Store)
	defer release()
	var j *GatewayJob
	var releaseContext func()
	closedUnbound := false
	err := InThread(ctx, w.Store, func(local Store) error {
		var err error
		if w.Slack != nil {
			w.slackEpoch = w.Slack.Epoch()
		}
		if w.Slack != nil && w.Slack.Blocked() {
			// The outage sweep owns pending prompts. An existing uncertainty
			// deadline must still expire even when normal work is paused.
			final, ok := local.(interface {
				ClaimFinalJob(context.Context, time.Time) (*GatewayJob, error)
			})
			if !ok {
				return nil
			}
			j, err = final.ClaimFinalJob(ctx, time.Now().Add(-w.Timing.defaults().MaxWait))
		} else {
			j, err = local.ClaimJob(ctx)
		}
		if err != nil || j == nil {
			return err
		}
		if j.ContextClosed && j.ConversationBindingID == 0 && j.BackendSubmissionStartedAt.IsZero() {
			text := ConversationClosureNotice("conversation_closed", false, "")
			closedUnbound = true
			return local.Reject(ctx, j.ID, "conversation_closed", ReplyPart{Text: text, Format: ReplyPlain})
		}
		leased, release, err := AcquireContext(ctx, local)
		if errors.Is(err, ErrThreadRetiring) && j.ConversationBindingID == 0 && j.BackendSubmissionStartedAt.IsZero() {
			text := ConversationClosureNotice("conversation_closed", false, "")
			closedUnbound = true
			return local.Reject(ctx, j.ID, "conversation_closed", ReplyPart{Text: text, Format: ReplyPlain})
		}
		if err == nil {
			ctx, releaseContext = leased, release
		}
		return err
	})
	if err != nil || j == nil {
		return false, err
	}
	if closedUnbound {
		return true, nil
	}
	w.contextLease = &queryContextLease{ctx: ctx, release: releaseContext}
	defer func() {
		if !w.contextLease.transferred {
			releaseContext()
		}
	}()
	if w.uncertaintyExpired(j, time.Now()) {
		return true, w.execute(func() error {
			final := w
			final.Execute = nil
			final.finalSince = j.BackendObservationUncertainSince
			final.finalDeadline = time.Now().Add(w.Timing.defaults().Timeout)
			if final.slackInterrupted() {
				return final.closeThread(ctx, j, "reconciliation_deadline")
			}
			if err := final.waitForBackend(ctx); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if errors.Is(err, ErrBackendAuth) {
					return final.authCloseThread(ctx, j, err)
				}
				return final.closeThread(ctx, j, "reconciliation_deadline")
			}
			return final.step(ctx, j)
		})
	}
	return true, w.step(ctx, j)
}

func (w Worker) step(ctx context.Context, j *GatewayJob) (result error) {
	runtimeContext := ctx
	preparing := true
	if !w.finalDeadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, w.finalDeadline)
		defer cancel()
		defer func() {
			if preparing && ctx.Err() != nil && runtimeContext.Err() == nil {
				result = w.closeThread(runtimeContext, j, "reconciliation_deadline")
			}
		}()
	}
	if paused, err := w.pauseUnavailable(ctx, j); paused {
		return err
	}
	b, err := w.Store.GetBinding(ctx, j.ThreadKey)
	if err != nil {
		return err
	}
	d, err := w.Policy.Authorize(ctx, j.Message, b)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if IsTransientSlack(err) {
			return w.slackUnavailable(ctx, j, err)
		}
		if handled, authErr := w.handleUserAuthentication(ctx, j, err); handled {
			return authErr
		}
		if errors.Is(err, ErrSlackAuth) {
			return errors.Join(err, w.finishBeforeSubmission(ctx, j, func(local Store) error { return w.closeThreadStore(ctx, local, j, "slack_auth_rejected") }))
		}
		if errors.Is(err, ErrDenied) && j.BackendSubmissionStartedAt.IsZero() {
			return w.finishBeforeSubmission(ctx, j, func(local Store) error { return local.Reject(ctx, j.ID, "policy_denied") })
		}
		if errors.Is(err, ErrDenied) {
			return w.closeThread(ctx, j, "policy_denied")
		}
		return w.finishBeforeSubmission(ctx, j, func(local Store) error { return w.closeThreadStore(ctx, local, j, "policy_unavailable") })
	}
	if w.slackInterrupted() {
		return w.slackUnavailable(ctx, j, nil)
	}
	if strings.TrimSpace(j.Text) == "" && !j.HasAttachments && len(j.Attachments) == 0 {
		text := "Mention the bot and include a question."
		return w.finishBeforeSubmission(ctx, j, func(local Store) error { return local.Complete(ctx, j.ID, "", text, RenderText(text)) })
	}
	if j.BackendSubmissionStartedAt.IsZero() {
		if reason := attachmentPreparationReason(j); reason != "" {
			return w.rejectAttachments(ctx, j, attachedBinding(j, b), reason)
		}
	}
	err = w.withReady(ctx, func(local Store) error {
		var bindErr error
		b, bindErr = local.BindJob(ctx, j.ID, d)
		return bindErr
	})
	if err != nil {
		if errors.Is(err, ErrBackendUnavailable) {
			return w.deferUnavailable(ctx, j)
		}
		if errors.Is(err, ErrConflict) {
			return w.closeThread(ctx, j, "binding_conflict")
		}
		return err
	}
	identity := ExecutionIdentity{PrincipalID: b.PrincipalID, SlackUserID: j.AuthorID}
	client, err := w.Clients.ForIdentity(ctx, identity)
	if err != nil {
		if handled, authErr := w.handleUserAuthentication(ctx, j, err); handled {
			return authErr
		}
		if w.Backend != nil && (errors.Is(err, ErrBackendAuth) || errors.Is(err, ErrBackendUnavailable)) {
			return w.deferUnavailable(ctx, j)
		}
		if errors.Is(err, ErrBackendAuth) {
			return w.authCloseThread(ctx, j, err)
		}
		if errors.Is(err, ErrDenied) {
			return w.closeThread(ctx, j, "policy_denied")
		}
		return w.closeThread(ctx, j, "credentials_unavailable")
	}
	timing := w.Timing.defaults()
	if !j.BackendSubmissionStartedAt.IsZero() {
		if b.ConversationID == "" || j.GatewayRequestID == "" {
			return w.closeThread(ctx, j, "invalid_reconciliation_state")
		}
		preparing = false
		return w.execute(func() error {
			if w.slackInterrupted() {
				return w.slackUnavailable(runtimeContext, j, nil)
			}
			return w.observeAttempt(runtimeContext, j, func(attempt context.Context, observe func(Turn) error) (Turn, error) {
				return client.ReadTurn(attempt, b.ConversationID, j.GatewayRequestID, observe)
			})
		})
	}
	if len(j.Attachments) != 0 {
		if _, ok := client.(FileUploader); !ok || w.Files == nil {
			return w.rejectAttachments(ctx, j, b, "attachment_backend_unsupported")
		}
	}
	var createEpoch uint64
	var created, hasCreateEpoch bool
	if b.ConversationID == "" {
		if err = w.withReadyEpoch(ctx, func(local Store, epoch uint64, known bool) error {
			createEpoch, hasCreateEpoch = epoch, known
			return local.BeginCreate(ctx, b.ID)
		}); err != nil {
			if errors.Is(err, ErrBackendUnavailable) {
				err = w.deferUnavailable(ctx, j)
			}
			return err
		}
		createCtx, cancel := context.WithTimeout(ctx, timing.Timeout)
		id, createErr := client.CreateConversation(createCtx, CreateConversationInput{AgentID: w.AgentID, Title: conversationTitle(j.Text)})
		cancel()
		persistCtx, persistCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer persistCancel()
		if createErr != nil || id == "" {
			if errors.Is(createErr, ErrConversationNotSent) {
				j.CreationNotSent = true
				if handled, authErr := w.handleUserAuthentication(persistCtx, j, createErr); handled {
					return authErr
				}
				// A create timeout may have expired during its identity GET.
				// The wrappers deliberately retain that error when their context
				// is canceled; proof that POST was not dispatched still permits
				// the existing unavailable disposition using this fresh context.
				if !errors.Is(createErr, ErrDenied) {
					if w.UserAuthentication != nil {
						return w.UserAuthentication.Unavailable(persistCtx, j)
					}
					if w.Backend != nil {
						return w.Store.Reject(persistCtx, j.ID, CreationNotSubmittedReason)
					}
				}
			}
			if errors.Is(createErr, ErrBackendAuth) && w.Backend == nil {
				return w.authCloseThread(ctx, j, createErr)
			}
			return w.closeThread(persistCtx, j, "creation_unknown")
		}
		if err = w.Store.SetConversation(persistCtx, b.ID, id); err != nil {
			return err
		}
		b.ConversationID = id
		created = true
		if w.slackInterrupted() {
			return w.slackUnavailable(persistCtx, j, nil)
		}
		// Creation may have outlived the authenticated client generation. Obtain
		// its replacement outside the thread owner before durable submission.
		client, err = w.Clients.ForIdentity(ctx, identity)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if handled, authErr := w.handleUserAuthentication(persistCtx, j, err); handled {
				return authErr
			}
			if w.Backend != nil && (errors.Is(err, ErrBackendAuth) || errors.Is(err, ErrBackendUnavailable)) {
				return w.deferUnavailable(persistCtx, j)
			}
			if errors.Is(err, ErrBackendAuth) {
				return w.authCloseThread(persistCtx, j, err)
			}
			if errors.Is(err, ErrDenied) {
				return w.closeThread(persistCtx, j, "policy_denied")
			}
			return w.closeThread(persistCtx, j, "credentials_unavailable")
		}
	}
	attachments, handled, err := w.prepareAttachments(ctx, j, b, client)
	if err != nil || handled {
		return err
	}
	// The durable marker precedes the external side effect. Never blindly replay
	// an interrupted query; stable MessageID is correlation, not idempotency.
	if err = w.withReadyEpoch(ctx, func(local Store, epoch uint64, known bool) error {
		if created && hasCreateEpoch && known && epoch != createEpoch {
			return ErrBackendUnavailable
		}
		return local.BeginQuery(ctx, j.ID)
	}); err != nil {
		if errors.Is(err, ErrBackendUnavailable) {
			err = w.deferUnavailable(ctx, j)
		}
		return err
	}
	j.BackendSubmissionStartedAt = time.Now()
	preparing = false
	return w.execute(func() error {
		return w.observeAttempt(runtimeContext, j, func(attempt context.Context, observe func(Turn) error) (Turn, error) {
			// BeginQuery and the runtime continuation are separate. If Slack
			// failed in between, only this invocation can prove no dispatch.
			var turn Turn
			queryErr := ErrQueryNotSent
			if !w.slackInterrupted() {
				turn, queryErr = client.Query(attempt, Query{ConversationID: b.ConversationID, MessageID: j.GatewayRequestID, AgentID: w.AgentID, Text: j.Text, Attachments: attachments, ProtocolMessages: b.ProtocolMessages, ProtocolState: b.ProtocolState}, observe)
			}
			if errors.Is(queryErr, ErrQueryNotSent) {
				// Only this fresh invocation can authorize releasing its provisional
				// marker. Reconciliation through ReadTurn never reconstructs proof.
				j.QueryNotSent = &QueryNotSentProof{ThreadKey: j.ThreadKey, Decision: b.Decision,
					JobID: j.ID, GatewayRequestID: j.GatewayRequestID, ClaimCount: j.ClaimCount,
					ConversationBindingID: b.ID, ConversationID: b.ConversationID}
			}
			return turn, queryErr
		})
	})
}

func (w Worker) withReady(ctx context.Context, fn func(Store) error) error {
	return w.withReadyEpoch(ctx, func(local Store, _ uint64, _ bool) error { return fn(local) })
}

func (w Worker) withReadyEpoch(ctx context.Context, fn func(Store, uint64, bool) error) error {
	return InThread(ctx, w.Store, func(local Store) error {
		ready := func(epoch uint64, known bool) error {
			if w.slackInterrupted() {
				return ErrBackendUnavailable
			}
			return fn(local, epoch, known)
		}
		if epochs, ok := w.Backend.(ReadyEpochLifecycle); ok {
			return epochs.WithReadyEpoch(func(epoch uint64) error { return ready(epoch, true) })
		}
		if w.Backend != nil {
			return w.Backend.WithReady(func() error { return ready(0, false) })
		}
		return ready(0, false)
	})
}

func (w Worker) slackInterrupted() bool {
	return slackInterrupted(w.Slack, w.slackEpoch)
}

func (w Worker) pauseUnavailable(ctx context.Context, j *GatewayJob) (bool, error) {
	if w.slackInterrupted() {
		return true, w.slackUnavailable(ctx, j, nil)
	}
	if w.Backend == nil || w.Backend.State() == BackendReady {
		return false, nil
	}
	return true, w.deferUnavailable(ctx, j)
}

const SlackAuthorizationDeferred = "slack_authorization_deferred"

func (w Worker) slackUnavailable(ctx context.Context, j *GatewayJob, cause error) error {
	if j.BackendSubmissionStartedAt.IsZero() {
		if w.Log != nil {
			attrs := []any{"job_id", j.ID, "gateway_request_id", j.GatewayRequestID}
			w.Log.Warn(SlackUnavailableReason, append(attrs, SlackLogAttrs(cause)...)...)
		}
		return w.rejectUnstarted(ctx, j, SlackUnavailableReason)
	}
	// A Slack outage must not start or renew the backend uncertainty budget.
	// If a backend outage already exhausted it, this was the final check.
	if !w.finalSince.IsZero() {
		return w.closeThread(ctx, j, "reconciliation_deadline")
	}
	now := time.Now()
	delay := StatusRetry
	if !j.BackendObservationUncertainSince.IsZero() {
		deadline := j.BackendObservationUncertainSince.Add(w.Timing.defaults().MaxWait)
		delay = min(delay, deadline.Sub(now))
	}
	// A server-specified Retry-After also applies to the final check.
	retryAt := now.Add(SlackRetryDelay(cause, delay))
	return InThread(ctx, w.Store, func(local Store) error {
		if err := local.DeferSlackAuthorization(ctx, j.ID, j.ClaimCount, retryAt); err != nil {
			return err
		}
		if w.Log != nil {
			attrs := []any{"job_id", j.ID, "retry_at", retryAt, "submitted", !j.BackendSubmissionStartedAt.IsZero()}
			w.Log.Warn(SlackAuthorizationDeferred, append(attrs, SlackLogAttrs(cause)...)...)
		}
		return nil
	})
}

func (w Worker) deferUnavailable(ctx context.Context, j *GatewayJob) error {
	if w.slackInterrupted() {
		return w.slackUnavailable(ctx, j, nil)
	}
	if !j.BackendSubmissionStartedAt.IsZero() {
		if err := w.observer(ctx, j)(Turn{ID: j.GatewayRequestID, State: "unknown"}); err != nil {
			return err
		}
		return w.poll(ctx, j)
	}
	// An in-flight create can succeed after the transition's sweep skipped its
	// uncertain binding. Close only this still-unsubmitted question; a repeated
	// global sweep could close new questions admitted after recovery.
	reason := "backend_unavailable"
	if w.Backend != nil && w.Backend.State() == BackendBlocked {
		reason = "backend_blocked"
	}
	return w.rejectUnstarted(ctx, j, reason)
}

func (w Worker) rejectUnstarted(ctx context.Context, j *GatewayJob, reason string) error {
	err := w.Store.Reject(ctx, j.ID, reason)
	if errors.Is(err, ErrBackendUnavailable) {
		return nil // The transition already closed this exact question.
	}
	return err
}

func (w Worker) finishBeforeSubmission(ctx context.Context, j *GatewayJob, fn func(Store) error) error {
	if w.Backend == nil && w.Slack == nil || !j.BackendSubmissionStartedAt.IsZero() {
		return InThread(ctx, w.Store, fn)
	}
	err := w.withReady(ctx, fn)
	if errors.Is(err, ErrBackendUnavailable) {
		return w.deferUnavailable(ctx, j)
	}
	return err
}

func (w Worker) execute(task func() error) error {
	release := func() {}
	if w.contextLease == nil {
		release = RetainThread(w.Store)
	}
	if w.Execute != nil {
		lease := w.contextLease
		if lease != nil {
			lease.transferred = true
		}
		w.Execute(func() error {
			defer release()
			if lease != nil {
				defer lease.release()
			}
			err := task()
			if lease != nil {
				return contextRetirementResult(lease.ctx, err)
			}
			return err
		})
		return nil
	}
	defer release()
	return task()
}
func (w Worker) observer(ctx context.Context, j *GatewayJob) func(Turn) error {
	return func(turn Turn) error { return w.recordObservation(ctx, j, turn) }
}

func (w Worker) settle(ctx context.Context, j *GatewayJob, turn Turn, err error) error {
	err = contextRetirementResult(ctx, err)
	var storage *StorageError
	if errors.As(err, &storage) || IsExpectedThreadRetirement(err) {
		return err
	}
	// A shutdown preserves the durable deadline for the next process. A canceled
	// final attachment must not close a thread solely because shutdown interrupted it.
	if ctx.Err() != nil {
		w.finalSince = time.Time{}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err != nil {
		if handled, saveErr := w.settleUnsubmittedQuery(ctx, j, err); handled {
			return saveErr
		}
		if handled, authErr := w.handleUserAuthentication(ctx, j, err); handled {
			return authErr
		}
		if w.Backend != nil && (errors.Is(err, ErrBackendAuth) || errors.Is(err, ErrBackendUnavailable)) {
			if saveErr := w.recordObservation(ctx, j, Turn{ID: j.GatewayRequestID, State: "unknown"}); saveErr != nil {
				return saveErr
			}
			return w.poll(ctx, j)
		}
		if errors.Is(err, ErrBackendAuth) {
			return w.authCloseThread(ctx, j, err)
		}
		if errors.Is(err, ErrDenied) {
			return w.closeThread(ctx, j, "policy_denied")
		}
		if errors.Is(err, ErrBackendProtocol) {
			return w.closeThread(ctx, j, "backend_protocol_or_access_error")
		}
		if saveErr := w.recordObservation(ctx, j, Turn{ID: j.GatewayRequestID, State: "unknown"}); saveErr != nil {
			return saveErr
		}
		return w.poll(ctx, j)
	}
	if turn.ID != j.GatewayRequestID {
		return w.closeThread(ctx, j, "turn_identity_mismatch")
	}
	switch turn.State {
	case "queued", "running", "completed", "failed", "canceled", "waiting_for_user", "unknown":
		if err := w.recordObservation(ctx, j, turn); err != nil {
			return err
		}
	}
	var text string
	switch turn.State {
	case "completed":
		text = turn.Content
		if strings.TrimSpace(text) == "" {
			text = "The query completed without a text response."
		}
	case "failed", "canceled":
		text = "The query did not complete successfully."
	case "queued", "running", "unknown":
		return w.poll(ctx, j)
	case "waiting_for_user":
		return w.waitForElicitation(ctx, j, turn)
	default:
		return w.closeThread(ctx, j, "unsupported_turn_state")
	}
	result := text
	var linkParts []ReplyPart
	if turn.State == "completed" {
		started := time.Now()
		// Keep result_text's final-only contract, but do not add a misleading
		// empty-final notice when standalone public text is available.
		for _, message := range turn.StandaloneMessages {
			if message != nil && strings.TrimSpace(message.Content) != "" {
				text = turn.Content
				break
			}
		}
		presented, presentErr := slackpresentation.PresentResponse(slackpresentation.ResponseInput{
			Content: text, StandaloneMessages: turn.StandaloneMessages, DisplayName: w.DisplayName, Mode: w.ResponseMode,
		})
		if presentErr != nil {
			return presentErr
		}
		text = qualifyGeneratedFileLinks(presented.Text, turn.ResourceBaseURL)
		if strings.TrimSpace(turn.ConversationURL) != "" {
			link, linkErr := slackpresentation.PresentResponse(slackpresentation.ResponseInput{
				ConversationURL: turn.ConversationURL, DisplayName: w.DisplayName, Mode: w.ResponseMode,
			})
			if linkErr != nil {
				return linkErr
			}
			linkParts = RenderMarkdown(link.Text)
		}
		if w.Log != nil {
			mode := w.ResponseMode
			if mode == "" {
				mode = slackpresentation.ResponseRaw
			}
			w.Log.Info("response_presented", "job_id", j.ID, "mode", mode, "duration_ms", time.Since(started).Milliseconds(),
				"characters", utf8.RuneCountInString(text), "diagnostics", presented.Diagnostics)
		}
	}
	if j.HasAttachments && len(j.Attachments) == 0 {
		text += "\n\nAttachments were not read; paste relevant text if needed."
	}
	parts := RenderText(text)
	if turn.State == "completed" {
		parts = append(linkParts, RenderMarkdown(text)...)
	}
	if turn.ProtocolMessages != nil || turn.ProtocolState != nil {
		return w.Store.Complete(ctx, j.ID, turn.ID, result, parts, ProtocolSnapshot{Messages: turn.ProtocolMessages, State: turn.ProtocolState})
	}
	return w.Store.Complete(ctx, j.ID, turn.ID, result, parts)
}

func contextRetirementResult(ctx context.Context, err error) error {
	var storage *StorageError
	if errors.As(err, &storage) {
		return err
	}
	if errors.Is(context.Cause(ctx), ErrThreadRetiring) || IsExpectedThreadRetirement(err) {
		return ErrThreadRetiring
	}
	return err
}

// settleUnsubmittedQuery consumes only trusted evidence from the fresh Query
// branch. The Store checks the claim and binding again in the same transaction
// as the terminal outcome and notice. Failed persistence leaves the marker intact.
func (w Worker) settleUnsubmittedQuery(ctx context.Context, j *GatewayJob, cause error) (bool, error) {
	if j.QueryNotSent == nil || !errors.Is(cause, ErrQueryNotSent) {
		return false, nil
	}
	var err error
	switch {
	case errors.Is(cause, ErrDenied):
		err = w.Store.RejectUnsubmittedQuery(ctx, *j.QueryNotSent, "policy_denied")
	case errors.Is(cause, ErrBackendProtocol), errors.Is(cause, ErrBackendAuth) && w.Backend == nil:
		return false, nil // Preserve confirmed identity and protocol failures.
	case w.slackInterrupted():
		err = w.Store.RejectUnsubmittedQuery(ctx, *j.QueryNotSent, SlackUnavailableReason)
	default:
		if handled, authErr := w.handleUserAuthentication(ctx, j, cause); handled {
			err = authErr
		} else if w.UserAuthentication != nil {
			// A preflight timeout/cancellation can bypass auth classification.
			// This fresh persistence context still records definite non-submission.
			err = w.UserAuthentication.Unavailable(ctx, j)
		} else {
			reason := "backend_unavailable"
			if w.Backend != nil && w.Backend.State() == BackendBlocked {
				reason = "backend_blocked"
			}
			err = w.Store.RejectUnsubmittedQuery(ctx, *j.QueryNotSent, reason)
		}
	}
	if errors.Is(err, ErrConflict) {
		// A newer claim, closure or confirmed result owns the durable state.
		// Discard this late invocation's proof without changing that work or
		// turning an expected ownership race into a runtime persistence failure.
		if w.Log != nil {
			w.Log.Info("query_submission_proof_stale", "job_id", j.ID, "gateway_request_id", j.GatewayRequestID,
				"claim_count", j.ClaimCount, "conversation_binding_id", j.QueryNotSent.ConversationBindingID)
		}
		return true, nil
	}
	if err == nil && w.Log != nil {
		w.Log.Info("query_not_submitted", "job_id", j.ID, "gateway_request_id", j.GatewayRequestID,
			"claim_count", j.ClaimCount, "conversation_binding_id", j.QueryNotSent.ConversationBindingID)
	}
	return true, err
}

func (w Worker) closeThread(ctx context.Context, j *GatewayJob, reason string) error {
	return w.closeThreadStore(ctx, w.Store, j, reason)
}

func (w Worker) closeThreadStore(ctx context.Context, local Store, j *GatewayJob, reason string) error {
	closed, err := local.CloseThread(ctx, j.ID, reason)
	if err != nil {
		return err
	}
	if closed && w.OnThreadClosed != nil {
		w.OnThreadClosed(j.ID, j.GatewayRequestID, reason)
	}
	return nil
}

func (w Worker) authCloseThread(ctx context.Context, j *GatewayJob, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return errors.Join(cause, w.closeThread(ctx, j, "backend_auth_or_identity_rejected"))
}

func (w Worker) poll(ctx context.Context, j *GatewayJob) error {
	timing := w.Timing.defaults()
	if !w.finalSince.IsZero() && j.BackendObservationUncertainSince.Equal(w.finalSince) {
		return w.closeThread(ctx, j, "reconciliation_deadline")
	}
	delay := min(timing.PollInitial, timing.PollMax)
	for n := 0; n < j.PollAttempts && delay < timing.PollMax; n++ {
		delay = min(delay*2, timing.PollMax)
	}
	at := time.Now().Add(delay)
	if !j.BackendObservationUncertainSince.IsZero() {
		deadline := j.BackendObservationUncertainSince.Add(timing.MaxWait)
		if at.After(deadline) {
			at = deadline
		}
	}
	return w.Store.SchedulePoll(ctx, j.ID, at)
}
