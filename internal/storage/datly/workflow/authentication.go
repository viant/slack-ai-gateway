package workflow

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/viant/bindly/locator"
	"github.com/viant/datly/runtime/handler/provider"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	ar "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/read"
	aw "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/write"
	ur "github.com/viant/slack-ai-gateway/internal/datly/auth/sessions/read"
	uw "github.com/viant/slack-ai-gateway/internal/datly/auth/sessions/write"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/xdatly/handler"
	"github.com/viant/xdatly/state"
)

func userSessionValue(row *ur.BackendUserSession) *authstate.Session {
	if row == nil {
		return nil
	}
	return &authstate.Session{ID: int64(row.Id), IntegrationID: int64(row.IntegrationId), SlackUserID: row.SlackUserId, SlackUserDisplayName: row.SlackUserDisplayName, PrincipalID: row.BackendPrincipalId, SessionValue: row.SessionValue, State: row.SessionState, Revision: int64(row.SessionRevision), CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt}
}

func (x *execution) userSession(ctx context.Context, id int64, user string) (*authstate.Session, error) {
	q := &ur.Input{}
	q.SetIntegrationID(int(x.scope))
	if id > 0 {
		q.SetID(int(id))
	} else if user != "" {
		q.SetSlackUserID(user)
	} else {
		return nil, gateway.ErrConflict
	}
	out, err := readGraph[ur.Output](ctx, x.invoke, graphTarget[ur.ReaderComponent]("reader", "GET", "auth/sessions"), q, false)
	if err != nil {
		return nil, err
	}
	if len(out.Data) == 0 {
		return nil, nil
	}
	if len(out.Data) != 1 {
		return nil, gateway.ErrConflict
	}
	return userSessionValue(out.Data[0]), nil
}
func (x *execution) writeUserSession(ctx context.Context, row *uw.BackendUserSession) error {
	in := &uw.Input{}
	in.SetRows([]*uw.BackendUserSession{row})
	return writeGraph(ctx, x.invoke, graphTarget[uw.WriterComponent]("writer", "PATCH", "auth/sessions"), in)
}
func (x *execution) writeLoginAttempt(ctx context.Context, row *aw.BackendLoginAttempt) error {
	return x.writeLoginAttempts(ctx, []*aw.BackendLoginAttempt{row})
}
func (x *execution) loginAttempt(ctx context.Context, id int64, selector authstate.Selector) (*authstate.Attempt, error) {
	q := &ar.Input{}
	if id > 0 {
		q.SetID(int(id))
	} else if selector.TicketHash != "" && selector.StateHash == "" {
		q.SetTicketHash(selector.TicketHash)
	} else if selector.StateHash != "" && selector.TicketHash == "" {
		q.SetStateHash(selector.StateHash)
	} else {
		return nil, authstate.ErrInvalidAttempt
	}
	return x.readLoginAttempt(ctx, q)
}

func (x *execution) latestLoginAttempt(ctx context.Context, session *authstate.Session) (*authstate.Attempt, error) {
	if session == nil {
		return nil, nil
	}
	q := &ar.Input{}
	q.SetSessionID(int(session.ID))
	q.SetSessionRevision(int(session.Revision))
	rows, err := x.readLoginAttempts(ctx, q)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, authstate.ErrInvalidAttempt
	}
	return loginAttemptValue(rows[0], session), nil
}

func (x *execution) readLoginAttempts(ctx context.Context, q *ar.Input) ([]*ar.BackendLoginAttempt, error) {
	q.SetIntegrationID(int(x.scope))
	request := handler.ComponentRequest{Target: graphTarget[ar.ReaderComponent]("reader", "GET", "auth/attempts"), Input: q}
	// Reuse the same native invocation-scoped selector as operatorStatus.
	// Key/latest lookups fetch one row; retirement reads every live session attempt.
	if q.Mode != "live_session" {
		selectors := state.Selectors{&state.NamedSelector{Name: "reader", Selector: state.Selector{Limit: 1}}}
		request.Providers = []locator.Provider{provider.Static(handler.SelectorsKey, selectors)}
	}
	value, err := x.invoke.Invoke(ctx, request)
	if err != nil {
		return nil, err
	}
	out, ok := value.(*ar.Output)
	if !ok || out == nil {
		return nil, fmt.Errorf("unexpected login attempt output %T", value)
	}
	return out.Data, nil
}

func (x *execution) writeLoginAttempts(ctx context.Context, rows []*aw.BackendLoginAttempt) error {
	in := &aw.Input{}
	in.SetRows(rows)
	return writeGraph(ctx, x.invoke, graphTarget[aw.WriterComponent]("writer", "PATCH", "auth/attempts"), in)
}
func loginAttemptValue(r *ar.BackendLoginAttempt, s *authstate.Session) *authstate.Attempt {
	return &authstate.Attempt{ID: int64(r.Id), SessionID: int64(r.BackendUserSessionId), JobID: int64(r.JobId), SessionRevision: int64(r.SessionRevision), TicketHash: r.LoginTicketHash, StateHash: deref(r.OauthStateHash), BrowserHash: r.BrowserBindingHash, State: r.LoginState, ExpiresAt: r.ExpiresAt, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt, Session: s}
}
func (x *execution) readLoginAttempt(ctx context.Context, q *ar.Input) (*authstate.Attempt, error) {
	rows, err := x.readLoginAttempts(ctx, q)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, authstate.ErrInvalidAttempt
	}
	s, err := x.userSession(ctx, int64(rows[0].BackendUserSessionId), "")
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, authstate.ErrInvalidAttempt
	}
	// Browser callbacks are independent of the query's in-process lease. Reuse
	// the source job's native projection before accepting a callback for context
	// already handed to retention; unrelated account-control links remain valid.
	source, err := x.job(ctx, int64(rows[0].JobId), false)
	if err != nil {
		return nil, err
	}
	if source.ConversationBindingId != nil && (source.RetentionContextClosed != 0 || source.ConversationBinding != nil && source.ConversationBinding.RetentionDeleteStartedAt != nil) {
		return nil, authstate.ErrInvalidAttempt
	}
	return loginAttemptValue(rows[0], s), nil
}

func usableLoginAttempt(a *authstate.Attempt, now time.Time) bool {
	if a == nil || a.Session == nil || a.SessionRevision != a.Session.Revision || !a.ExpiresAt.After(now) {
		return false
	}
	switch a.State {
	case "pending", "starting", "redirected", "exchanging":
		return true
	}
	return false
}

func (x *execution) authentication(ctx context.Context, in *Input, out *Output) error {
	if x.identity == nil || in.Action != "auth_job" && normalizedIdentityMode(x.identity.IdentityMode) != "slack_user" {
		return gateway.ErrConflict
	}
	now := timestamp(time.Now())
	switch in.Action {
	case "auth_job":
		j, err := x.job(ctx, in.ID, false)
		if err != nil {
			return err
		}
		key := gateway.PhysicalThreadKey{AppID: x.identity.AppID, WorkspaceID: x.identity.WorkspaceID, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}
		out.AuthThread = &key
		return nil
	case "auth_account_snapshot":
		s, err := x.userSession(ctx, 0, in.Text)
		if err != nil {
			return err
		}
		out.AccountSnapshot = &authstate.AccountSnapshot{Session: s}
		// Successful callbacks advance the credential revision; a ready session
		// never receives a new invitation, so only nonready sessions need a lookup.
		if s == nil || s.State == "ready" && s.SessionValue != "" && s.PrincipalID != "" {
			return nil
		}
		a, err := x.latestLoginAttempt(ctx, s)
		if err != nil {
			return err
		}
		if a != nil {
			out.AccountSnapshot.Attempt = &authstate.LoginStatus{State: a.State, ExpiresAt: a.ExpiresAt}
		}
		return nil
	case "auth_session":
		var err error
		out.UserSession, err = x.userSession(ctx, 0, in.Text)
		return err
	case "auth_require":
		return x.requireUserAuthentication(ctx, in, out, now)
	case "auth_required_session":
		s, err := x.userSession(ctx, in.ID, "")
		if err != nil {
			return err
		}
		if s == nil || s.Revision != in.AuthRevision || s.State == "signed_out" {
			return nil
		}
		r := &uw.BackendUserSession{}
		r.SetId(int(s.ID))
		r.SetSessionState("required")
		r.SetSessionValue("")
		r.SetSessionRevision(int(s.Revision + 1))
		r.SetUpdatedAt(now)
		return x.writeUserSession(ctx, r)
	case "auth_attempt", "auth_claim", "auth_set_state", "auth_consume", "auth_finish", "auth_fail":
		a, err := x.loginAttempt(ctx, in.ID, in.AuthSelector)
		if err != nil {
			return err
		}
		if in.Action == "auth_attempt" {
			out.LoginAttempt = a
			return nil
		}
		if a == nil {
			return authstate.ErrInvalidAttempt
		}
		if in.Action == "auth_fail" {
			if a.State == "completed" || a.State == "failed" {
				return nil
			}
			r := &aw.BackendLoginAttempt{}
			r.SetId(int(a.ID))
			r.SetLoginState("failed")
			r.SetUpdatedAt(now)
			return x.writeLoginAttempt(ctx, r)
		}
		if !a.ExpiresAt.After(now) || a.SessionRevision != a.Session.Revision {
			return authstate.ErrInvalidAttempt
		}
		r := &aw.BackendLoginAttempt{}
		r.SetId(int(a.ID))
		r.SetUpdatedAt(now)
		switch in.Action {
		case "auth_claim":
			if a.State != "pending" || !authHash(in.AuthBrowserHash) {
				return authstate.ErrInvalidAttempt
			}
			r.SetLoginState("starting")
			r.SetBrowserBindingHash(in.AuthBrowserHash)
			a.State = "starting"
			a.BrowserHash = in.AuthBrowserHash
		case "auth_set_state":
			if a.State != "starting" || a.BrowserHash != in.AuthBrowserHash || !authHash(in.AuthStateHash) {
				return authstate.ErrInvalidAttempt
			}
			r.SetLoginState("redirected")
			r.SetOauthStateHash(&in.AuthStateHash)
		case "auth_consume":
			if a.State != "redirected" || a.BrowserHash != in.AuthBrowserHash || !authHash(in.AuthBrowserHash) {
				return authstate.ErrInvalidAttempt
			}
			r.SetLoginState("exchanging")
			a.State = "exchanging"
		case "auth_finish":
			if a.State != "exchanging" || a.SessionRevision != in.AuthRevision || a.Session.Revision != in.AuthRevision || strings.TrimSpace(in.Principal) == "" || in.Text == "" {
				return authstate.ErrInvalidAttempt
			}
			s := &uw.BackendUserSession{}
			s.SetId(int(a.SessionID))
			s.SetBackendPrincipalId(in.Principal)
			s.SetSlackUserDisplayName(in.SlackUserDisplayName)
			s.SetSessionValue(in.Text)
			s.SetSessionState("ready")
			s.SetSessionRevision(int(a.SessionRevision + 1))
			s.SetUpdatedAt(now)
			if err = x.writeUserSession(ctx, s); err != nil {
				return err
			}
			r.SetLoginState("completed")
			// Wake only this user's existing work. This read does not mutate
			// conversation rows owned by active physical-thread commands.
			q := &jr.Input{}
			q.SetAuthorID(a.Session.SlackUserID)
			q.SetState("querying")
			jobs, err := x.readJobs(ctx, q, false)
			if err != nil {
				return err
			}
			for _, j := range jobs {
				out.AffectedThreads = append(out.AffectedThreads, gateway.PhysicalThreadKey{AppID: x.identity.AppID, WorkspaceID: x.identity.WorkspaceID, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId})
			}
		}
		if err = x.writeLoginAttempt(ctx, r); err != nil {
			return err
		}
		a.UpdatedAt = now
		out.LoginAttempt = a
		return nil
	default:
		return gateway.ErrConflict
	}
}

func authHash(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

const pendingSignInNotice = "Sign-in is already pending. Complete that sign-in, or send a new question or use !account login to get a new link."
const signedOutObservationNotice = "Checking this request was paused because the gateway was signed out. If you are still signed out, use !account login."

func (x *execution) requireUserAuthentication(ctx context.Context, in *Input, out *Output, now time.Time) error {
	rq := in.AuthRequest
	if rq.Reason == "" {
		rq.Reason = "authentication_required"
	}
	if (rq.Reason != "authentication_required" && rq.Reason != "authentication_unavailable") || rq.NoticeText == "" || rq.SlackUserID == "" {
		return gateway.ErrConflict
	}
	j, err := x.job(ctx, rq.JobID, true)
	if err != nil {
		return err
	}
	control := gateway.JobKind(j.GatewayJobKind) == gateway.JobAccountLogin
	if accountJob(j) && !control {
		return gateway.ErrConflict
	}
	if j.SlackPromptAuthorId != rq.SlackUserID || j.SlackConversationType != string(gateway.SurfaceDirectMessage) {
		return gateway.ErrConflict
	}
	out.AccountWork = control
	if rq.QueryNotSent != nil {
		if control || rq.CreationNotSent {
			return gateway.ErrConflict
		}
		if err := x.resetUnsentQuery(ctx, j, rq.QueryNotSent); err != nil {
			return err
		}
	}
	if finishedJob(j) {
		return nil
	}
	if j.GatewayExecutionState != "processing" && j.GatewayExecutionState != "querying" {
		return gateway.ErrConflict
	}
	if rq.CreationNotSent {
		if control {
			return gateway.ErrConflict
		}
		if err := x.releaseUnsentCreation(ctx, j, now); err != nil {
			return err
		}
	}
	s, err := x.userSession(ctx, 0, rq.SlackUserID)
	if err != nil {
		return err
	}
	if control && s != nil && s.State == "ready" && s.SessionValue != "" && s.PrincipalID != "" {
		out.UserSession = s
		return x.writeAccountResult(ctx, j, fmt.Sprintf("You are already signed in as %s. To sign in again, use !account logout followed by !account login.", s.PrincipalID), gateway.ReplyPlain, now)
	}
	if !control && rq.Reason == "authentication_required" && s != nil && s.State == "ready" && s.SessionValue != "" && s.PrincipalID != "" {
		out.UserSession = s
		return x.authenticatedPrompt(ctx, j, now)
	}
	revision := int64(0)
	if s != nil {
		revision = s.Revision
	}
	if rq.ExpectedRevision != nil && *rq.ExpectedRevision != revision {
		return authstate.ErrInvalidAttempt
	}
	// Claiming rewrites both fresh and observed jobs to processing. Only the
	// persisted submission marker distinguishes a new invitation trigger.
	replace := control || j.BackendSubmissionStartedAt == nil
	passiveSignedOut := !control && j.BackendSubmissionStartedAt != nil && s != nil && s.State == "signed_out"
	var latest *authstate.Attempt
	if !replace && rq.Reason == "authentication_required" && !passiveSignedOut {
		latest, err = x.latestLoginAttempt(ctx, s)
		if err != nil {
			return err
		}
	}
	reusable := usableLoginAttempt(latest, now)
	text, format := rq.NoticeText, gateway.ReplyPlain
	issue := rq.Reason == "authentication_required" && !passiveSignedOut && !reusable
	if passiveSignedOut {
		text = signedOutObservationNotice
	} else if reusable && rq.Reason == "authentication_required" {
		text = pendingSignInNotice
	} else if issue {
		if !authHash(rq.TicketHash) || !rq.ExpiresAt.After(now) {
			return gateway.ErrConflict
		}
		if s == nil {
			r := &uw.BackendUserSession{IntegrationId: int(x.scope), SlackUserId: rq.SlackUserID, SessionState: "required", CreatedAt: now, UpdatedAt: now}
			if err = x.writeUserSession(ctx, r); err != nil {
				return err
			}
			s = &authstate.Session{ID: int64(r.Id), IntegrationID: x.scope, SlackUserID: rq.SlackUserID, State: "required", CreatedAt: now, UpdatedAt: now}
		} else if replace {
			if _, err := x.retireSessionAttempts(ctx, s.ID, now); err != nil {
				return err
			}
			r := &uw.BackendUserSession{}
			r.SetId(int(s.ID))
			r.SetSessionRevision(int(s.Revision + 1))
			r.SetUpdatedAt(now)
			if err = x.writeUserSession(ctx, r); err != nil {
				return err
			}
			s.Revision++
			s.UpdatedAt = now
		}
		out.UserSession = s
		a := &aw.BackendLoginAttempt{BackendUserSessionId: int(s.ID), JobId: j.Id, SessionRevision: int(s.Revision), LoginTicketHash: rq.TicketHash, LoginState: "pending", ExpiresAt: timestamp(rq.ExpiresAt), CreatedAt: now, UpdatedAt: now}
		if err = x.writeLoginAttempt(ctx, a); err != nil {
			return err
		}
		out.LoginAttempt = &authstate.Attempt{ID: int64(a.Id), SessionID: s.ID, JobID: rq.JobID, SessionRevision: s.Revision, TicketHash: rq.TicketHash, State: "pending", ExpiresAt: a.ExpiresAt, CreatedAt: now, UpdatedAt: now, Session: s}
		format = gateway.ReplyMarkdown
	}
	if control {
		return x.writeAccountResult(ctx, j, text, format, now)
	}
	row := jobUpdate(j)
	row.SetGatewayExecutionReason(rq.Reason)
	row.SetGatewayExecutionUpdatedAt(now)
	if j.BackendSubmissionStartedAt == nil {
		row.SetGatewayExecutionState("completed")
		row.SetGatewayExecutionOutcome("not_submitted")
		row.SetGatewayExecutionFinishedAt(&now)
	} else {
		row.SetGatewayExecutionState("querying")
		row.SetBackendPollReady(1)
		next := now.Add(15 * time.Second)
		row.SetBackendNextPollAt(&next)
		if j.BackendObservationUncertainSince == nil {
			row.SetBackendObservationUncertainSince(&now)
		}
	}
	deduplicate := j.GatewayExecutionReason == rq.Reason && (rq.Reason != "authentication_required" || reusable || passiveSignedOut)
	// Authorization can clear a stale display reason before ReadTurn confirms
	// the execution. Existing notice timestamps retain that same interruption
	// across those retries without another query or a durable episode flag.
	sameEpisodeNotice := false
	if j.BackendSubmissionStartedAt != nil && j.BackendObservationUncertainSince != nil {
		for _, d := range j.SlackOutgoingMessages {
			if d.SlackMessageKind == gateway.DeliveryAuthenticationNotice && !d.CreatedAt.Before(*j.BackendObservationUncertainSince) &&
				(!passiveSignedOut || !d.CreatedAt.Before(s.UpdatedAt)) {
				sameEpisodeNotice = true
				break
			}
		}
	}
	if !issue && sameEpisodeNotice {
		deduplicate = true
	}
	if passiveSignedOut {
		// Deliberate logout remains passive. A new unusable invitation can
		// still be renewed above when sign-in is actually required.
		deduplicate = sameEpisodeNotice || j.GatewayExecutionReason == "authentication_required" || j.GatewayExecutionReason == "authentication_unavailable"
	}
	if rq.QueryNotSent != nil {
		// The committed provisional marker is being withdrawn. A previous
		// interruption notice cannot describe this terminal non-submission.
		deduplicate = false
	}
	if !deduplicate {
		index := authenticationNoticeIndex(j)
		parts := make([]*jw.SlackOutgoingMessage, 0, 1)
		for _, d := range j.SlackOutgoingMessages {
			if issue && d.SlackMessageKind == gateway.DeliveryAuthenticationNotice && d.SlackDeliveryState == "pending" {
				r := &jw.SlackOutgoingMessage{}
				r.SetId(d.Id)
				r.SetSlackDeliveryState("failed")
				r.SetUpdatedAt(now)
				parts = append(parts, r)
			}
		}
		parts = append(parts, &jw.SlackOutgoingMessage{JobId: j.Id, SlackMessageIndex: index, SlackMessageKind: gateway.DeliveryAuthenticationNotice, SlackMessageText: &text, SlackMessageFormat: string(format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now})
		row.SetSlackOutgoingMessages(parts)
	}
	if err = x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}

// authenticatedPrompt reconciles a stale authentication-required result with
// the callback that already committed. It never submits or replays a query.
func (x *execution) authenticatedPrompt(ctx context.Context, j *jr.GatewayJob, now time.Time) error {
	row := jobUpdate(j)
	row.SetGatewayExecutionUpdatedAt(now)
	if j.BackendSubmissionStartedAt != nil {
		row.SetGatewayExecutionState("querying")
		row.SetBackendPollReady(1)
		row.SetBackendNextPollAt(&now)
		if j.GatewayExecutionReason == "authentication_required" || j.GatewayExecutionReason == "authentication_unavailable" {
			row.SetGatewayExecutionReason("")
		}
		// A newly connected account does not prove the request's current state.
		// Preserve the continuous uncertainty budget until ReadTurn confirms it.
	} else {
		text := "Sign-in has completed. Your question was not submitted. Send it again."
		row.SetGatewayExecutionState("completed")
		row.SetGatewayExecutionOutcome("not_submitted")
		row.SetGatewayExecutionReason("authentication_completed")
		row.SetGatewayExecutionFinishedAt(&now)

		row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: authenticationNoticeIndex(j), SlackMessageKind: gateway.DeliveryAuthenticationNotice, SlackMessageText: &text, SlackMessageFormat: string(gateway.ReplyPlain), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
	}
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}

func authenticationNoticeIndex(j *jr.GatewayJob) int {
	index := -1
	for _, message := range j.SlackOutgoingMessages {
		if message.SlackMessageIndex <= index {
			index = message.SlackMessageIndex - 1
		}
	}
	return index
}
