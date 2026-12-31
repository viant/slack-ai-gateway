package gateway

import (
	"context"
	"errors"
	"time"
)

func (w Worker) waitForElicitation(ctx context.Context, j *GatewayJob, turn Turn) error {
	store, ok := w.Store.(ElicitationStore)
	if !ok || turn.Elicitation == nil || turn.Elicitation.ID == "" {
		if ok && j.HasElicitation {
			return w.poll(ctx, j)
		}
		return w.closeThread(ctx, j, "interaction_requires_review")
	}
	request := *turn.Elicitation
	switch request.Status {
	case "accepted", "declined", "canceled", "failed":
		return w.poll(ctx, j)
	}
	request.ConversationURL = turn.ConversationURL
	view := ElicitationViewData{Reference: elicitationReference(ElicitationKey{JobID: j.ID, NativeID: request.ID}),
		DisplayName: w.DisplayName,
		Request:     request, SchemaHash: ElicitationSchemaHash(request.Schema), URL: turn.ConversationURL, State: "waiting"}
	invite := ReplyPart{Text: "The agent needs your input. Open the full form to continue.", Format: ReplyPlain}
	if view.URL != "" {
		invite.Text = "The agent needs your input. [Open full form](" + view.URL + ") to continue."
		invite.Format = ReplyMarkdown
	}
	if w.ElicitationUI != nil {
		invite = w.ElicitationUI.ElicitationInvitation(view)
	}
	if err := store.ObserveElicitation(ctx, j.ID, request, invite); err != nil {
		return err
	}
	return w.Store.SchedulePoll(ctx, j.ID, time.Now().Add(w.Timing.defaults().UserInputPoll))
}

// Control claims remain independent of the thread's possibly long-lived Query.
// Account access takes priority, then the same scheduler lane claims responses.
func (w Worker) StepControl(ctx context.Context) (bool, error) {
	worked, err := w.StepAccount(ctx)
	if err != nil || worked {
		return worked, err
	}
	return w.StepElicitation(ctx)
}

func (w Worker) StepElicitation(ctx context.Context) (worked bool, resultErr error) {
	if w.Slack != nil && w.Slack.Blocked() {
		return false, nil
	}
	if _, ok := w.Store.(ElicitationStore); !ok {
		return false, nil
	}
	defer func() { resultErr = contextRetirementResult(ctx, resultErr) }()
	release := RetainThread(w.Store)
	defer release()
	var record *ElicitationRecord
	var releaseContext func()
	err := InThread(ctx, w.Store, func(store Store) error {
		if w.Slack != nil && w.Slack.Blocked() {
			return nil
		}
		forms, ok := store.(ElicitationStore)
		if !ok {
			return ErrBackendProtocol
		}
		var err error
		record, err = forms.ClaimElicitationResponse(ctx)
		if err != nil || record == nil {
			return err
		}
		ctx, releaseContext, err = AcquireContext(ctx, store)
		return err
	})
	if err != nil || record == nil {
		return false, err
	}
	w.contextLease = &queryContextLease{ctx: ctx, release: releaseContext}
	defer func() {
		if !w.contextLease.transferred {
			releaseContext()
		}
	}()
	return true, w.execute(func() error { return w.sendElicitation(ctx, record) })
}

func (w Worker) sendElicitation(ctx context.Context, record *ElicitationRecord) error {
	attempt, cancelAttempt := context.WithTimeout(ctx, w.Timing.defaults().Timeout)
	defer cancelAttempt()
	service := ElicitationService{Store: w.Store, Policy: w.Policy, Clients: w.Clients}
	client, err := service.client(attempt, record)
	authorizationDeferred := IsTransientSlack(err)
	if err == nil {
		pending, readErr := client.ListPendingElicitations(attempt, record.Binding.ConversationID)
		err = readErr
		if err == nil {
			err = ErrElicitationResolved
			found := false
			for _, request := range pending {
				if request.ID != record.NativeID {
					continue
				}
				found = true
				if (request.Mode != "" && request.Mode != "form") || ElicitationSchemaHash(request.Schema) != record.SchemaHash {
					err = ErrElicitationInvalid
				} else {
					err = client.ResolveElicitation(attempt, record.Binding.ConversationID, record.NativeID, record.Response)
				}
				break
			}
			// Core can commit an answer before its continuation is started.
			// The saved native receipt must receive the identical retry even
			// though the request is no longer listed as pending.
			if !found && record.Attempts > 1 {
				err = client.ResolveElicitation(attempt, record.Binding.ConversationID, record.NativeID, record.Response)
			}
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	state, reason := "accepted", ""
	next := time.Time{}
	if errors.Is(err, ErrElicitationResolved) {
		state = "resolved"
	} else if err != nil {
		var mismatch *BackendAccountMismatchError
		switch {
		case authorizationDeferred:
			state, reason = "pending", SlackAuthorizationDeferred
			next = time.Now().Add(SlackRetryDelay(err, StatusRetry))
		case errors.Is(err, ErrElicitationInvalid):
			state, reason = "failed", "invalid_response"
		case errors.Is(err, ErrUserAuthenticationRequired) || errors.As(err, &mismatch):
			if record.Attempts == 1 {
				state, reason = "failed", "authentication_required"
			} else {
				state, reason = "uncertain", "response_unconfirmed"
			}
		case errors.Is(err, ErrDenied), errors.Is(err, ErrBackendProtocol), errors.Is(err, ErrBackendAuth):
			state, reason = "uncertain", "response_unconfirmed"
		case record.Attempts < MaxElicitationAttempts:
			state, reason = "pending", "response_pending"
			next = time.Now().Add(elicitationRetryDelay(record.Attempts, err))
		default:
			state, reason = "uncertain", "response_unconfirmed"
		}
	}
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	err = InThread(save, w.Store, func(store Store) error {
		return store.(ElicitationStore).FinishElicitationResponse(save, record.ElicitationKey, record.ClaimCount, state, next, reason)
	})
	if errors.Is(err, ErrElicitationResolved) {
		// The already attached execution can finish before the receipt is
		// committed locally. Its result owns the job; this is not a failure.
		state, err = "resolved", nil
	}
	if err != nil {
		return err
	}
	if w.ElicitationUI != nil && record.ViewID != "" && state != "pending" {
		record.LastError = reason
		// Core acceptance is durable before any success view. A closed/stale
		// Slack modal cannot undo it; reopening the invitation reads the record.
		_ = w.ElicitationUI.UpdateElicitationView(save, *record, state)
	}
	return nil
}

func elicitationRetryDelay(attempt int, err error) time.Duration {
	delay := 15 * time.Second
	if attempt > 1 {
		delay = time.Minute
	}
	var retry interface{ RetryDelay() time.Duration }
	if errors.As(err, &retry) {
		delay = max(delay, retry.RetryDelay())
	}
	return delay
}
