package datly

import (
	"context"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage/datly/workflow"
)

var _ authstate.Store = (*Store)(nil)

// Authentication records are independent of physical conversation ownership.
// A short process-owned lane serializes only their native database commands;
// no HTTP, waits or actor admission happens while it is held.
func (s *Store) authCall(ctx context.Context, in *workflow.Input) (*workflow.Output, error) {
	if s.thread != nil && !s.local {
		var out *workflow.Output
		err := s.InThread(ctx, func(local gateway.Store) error {
			var err error
			out, err = local.(*Store).authCall(ctx, in)
			return err
		})
		return out, err
	}
	root := s.workOwner()
	ctx, cancel := s.commandContext(ctx)
	defer cancel()
	select {
	case root.authLane <- struct{}{}:
		defer func() { <-root.authLane }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.call(ctx, in)
}

// Account commands share the original message's physical owner and the existing
// short authentication lane. Neither admission nor HTTP runs while it is held.
func (s *Store) accountCall(ctx context.Context, in *workflow.Input) (*workflow.Output, error) {
	if s.thread != nil {
		return s.authCall(ctx, in)
	}
	location, err := s.authCall(ctx, &workflow.Input{Action: "auth_job", ID: in.ID})
	if err != nil {
		return nil, err
	}
	if location.AuthThread == nil {
		return nil, gateway.ErrConflict
	}
	return s.ForThread(*location.AuthThread).(*Store).authCall(ctx, in)
}

func (s *Store) FinishAccount(ctx context.Context, jobID int64, text string) error {
	_, err := s.accountCall(ctx, &workflow.Input{Action: "auth_control_result", ID: jobID, Text: text})
	return err
}

func (s *Store) SignOut(ctx context.Context, jobID int64) (*authstate.Session, error) {
	out, err := s.accountCall(ctx, &workflow.Input{Action: "auth_logout", ID: jobID})
	if err != nil {
		return nil, err
	}
	return out.UserSession, nil
}

func (s *Store) UserSession(ctx context.Context, user string) (*authstate.Session, error) {
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_session", Text: user})
	if err != nil {
		return nil, err
	}
	return o.UserSession, nil
}

func (s *Store) AccountSnapshot(ctx context.Context, user string) (*authstate.AccountSnapshot, error) {
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_account_snapshot", Text: user})
	if err != nil {
		return nil, err
	}
	return o.AccountSnapshot, nil
}

func (s *Store) RequireUserAuth(ctx context.Context, request authstate.RequireRequest) (*authstate.RequireResult, error) {
	if s.thread == nil {
		o, err := s.authCall(ctx, &workflow.Input{Action: "auth_job", ID: request.JobID})
		if err != nil {
			return nil, err
		}
		if o.AuthThread == nil {
			return nil, gateway.ErrConflict
		}
		var result *authstate.RequireResult
		err = s.ForThread(*o.AuthThread).(*Store).InThread(ctx, func(local gateway.Store) error {
			var err error
			result, err = local.(*Store).RequireUserAuth(ctx, request)
			return err
		})
		return result, err
	}
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_require", AuthRequest: request})
	if err != nil {
		return nil, err
	}
	if o.UserSession == nil && o.LoginAttempt == nil {
		return nil, nil
	}
	return &authstate.RequireResult{Session: o.UserSession, Attempt: o.LoginAttempt}, nil
}

func (s *Store) LoginAttempt(ctx context.Context, selector authstate.Selector) (*authstate.Attempt, error) {
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_attempt", AuthSelector: selector})
	if err != nil {
		return nil, err
	}
	return o.LoginAttempt, nil
}
func (s *Store) ClaimLogin(ctx context.Context, id int64, browser string) (*authstate.Attempt, error) {
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_claim", ID: id, AuthBrowserHash: browser})
	if err != nil {
		return nil, err
	}
	return o.LoginAttempt, nil
}
func (s *Store) SetLoginState(ctx context.Context, id int64, browser, state string) error {
	_, err := s.authCall(ctx, &workflow.Input{Action: "auth_set_state", ID: id, AuthBrowserHash: browser, AuthStateHash: state})
	return err
}
func (s *Store) ConsumeLogin(ctx context.Context, state, browser string) (*authstate.Attempt, error) {
	o, err := s.authCall(ctx, &workflow.Input{Action: "auth_consume", AuthSelector: authstate.Selector{StateHash: state}, AuthBrowserHash: browser})
	if err != nil {
		return nil, err
	}
	return o.LoginAttempt, nil
}
func (s *Store) FinishLogin(ctx context.Context, id, revision int64, principal, sessionValue, slackUserDisplayName string) error {
	_, err := s.authCall(ctx, &workflow.Input{Action: "auth_finish", ID: id, AuthRevision: revision, Principal: principal, Text: sessionValue, SlackUserDisplayName: slackUserDisplayName})
	return err
}
func (s *Store) FailLogin(ctx context.Context, id int64) error {
	_, err := s.authCall(ctx, &workflow.Input{Action: "auth_fail", ID: id})
	return err
}
func (s *Store) MarkSessionRequired(ctx context.Context, id, revision int64) error {
	_, err := s.authCall(ctx, &workflow.Input{Action: "auth_required_session", ID: id, AuthRevision: revision})
	return err
}
