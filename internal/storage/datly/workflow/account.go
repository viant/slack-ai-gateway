package workflow

import (
	"context"
	"strings"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	ar "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/read"
	aw "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/write"
	uw "github.com/viant/slack-ai-gateway/internal/datly/auth/sessions/write"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func accountJob(j *jr.GatewayJob) bool { return gateway.JobKind(j.GatewayJobKind).IsAccount() }

func (x *execution) finishAccount(ctx context.Context, id int64, text string) error {
	j, err := x.job(ctx, id, true)
	if err != nil {
		return err
	}
	if !accountJob(j) || strings.TrimSpace(text) == "" {
		return gateway.ErrConflict
	}
	if finishedJob(j) {
		return nil
	}
	if j.GatewayExecutionState != "processing" || j.ConversationBindingId != nil || j.BackendSubmissionStartedAt != nil {
		return gateway.ErrConflict
	}
	return x.writeAccountResult(ctx, j, text, gateway.ReplyPlain, timestamp(time.Now()))
}

func (x *execution) writeAccountResult(ctx context.Context, j *jr.GatewayJob, text string, format gateway.ReplyFormat, now time.Time) error {
	row := jobUpdate(j)
	row.SetGatewayExecutionState("completed")
	row.SetGatewayExecutionFinishedAt(&now)
	row.SetGatewayExecutionResultText(&text)
	row.SetSlackProgressState("settled")
	row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: -1, SlackMessageKind: gateway.DeliveryAuthenticationNotice, SlackMessageText: &text, SlackMessageFormat: string(format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
	return x.writeJobs(ctx, []*jw.GatewayJob{row})
}

func (x *execution) signOut(ctx context.Context, in *Input, out *Output) error {
	if x.identity == nil || normalizedIdentityMode(x.identity.IdentityMode) != "slack_user" {
		return gateway.ErrConflict
	}
	j, err := x.job(ctx, in.ID, true)
	if err != nil {
		return err
	}
	if gateway.JobKind(j.GatewayJobKind) != gateway.JobAccountLogout || j.SlackConversationType != string(gateway.SurfaceDirectMessage) {
		return gateway.ErrConflict
	}
	s, err := x.userSession(ctx, 0, j.SlackPromptAuthorId)
	if err != nil {
		return err
	}
	out.AccountWork = true
	if finishedJob(j) {
		out.UserSession = s
		return nil
	}
	if j.GatewayExecutionState != "processing" || j.ConversationBindingId != nil || j.BackendSubmissionStartedAt != nil {
		return gateway.ErrConflict
	}
	now := timestamp(time.Now())
	if s == nil {
		row := &uw.BackendUserSession{IntegrationId: int(x.scope), SlackUserId: j.SlackPromptAuthorId, SessionState: "signed_out", CreatedAt: now, UpdatedAt: now}
		if err = x.writeUserSession(ctx, row); err != nil {
			return err
		}
		s = &authstate.Session{ID: int64(row.Id), IntegrationID: x.scope, SlackUserID: j.SlackPromptAuthorId, State: "signed_out", CreatedAt: now, UpdatedAt: now}
	} else {
		hadLive, err := x.retireSessionAttempts(ctx, s.ID, now)
		if err != nil {
			return err
		}
		if s.State != "signed_out" || s.SessionValue != "" || hadLive {
			row := &uw.BackendUserSession{}
			row.SetId(int(s.ID))
			row.SetSessionState("signed_out")
			row.SetSessionValue("")
			row.SetSessionRevision(int(s.Revision + 1))
			row.SetUpdatedAt(now)
			if err = x.writeUserSession(ctx, row); err != nil {
				return err
			}
			s.State = "signed_out"
			s.SessionValue = ""
			s.Revision++
			s.UpdatedAt = now
		}
	}
	if err = x.writeAccountResult(ctx, j, "Signed out of the gateway. Signing out does not cancel accepted questions. Requests already submitted may still finish.", gateway.ReplyPlain, now); err != nil {
		return err
	}
	out.UserSession = s
	return nil
}

// retireSessionAttempts is shared by invitation replacement and logout. The
// caller owns the native root transaction and its session-revision decision.
func (x *execution) retireSessionAttempts(ctx context.Context, sessionID int64, now time.Time) (bool, error) {
	q := &ar.Input{}
	q.SetSessionID(int(sessionID))
	q.SetMode("live_session")
	attempts, err := x.readLoginAttempts(ctx, q)
	if err != nil {
		return false, err
	}
	if len(attempts) == 0 {
		return false, nil
	}
	changes := make([]*aw.BackendLoginAttempt, 0, len(attempts))
	for _, a := range attempts {
		r := &aw.BackendLoginAttempt{}
		r.SetId(a.Id)
		r.SetLoginState("failed")
		r.SetUpdatedAt(now)
		changes = append(changes, r)
	}
	return true, x.writeLoginAttempts(ctx, changes)
}
