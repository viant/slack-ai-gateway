package userauth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const accountCheckTimeout = 3 * time.Second

// Account is reached only after the original Slack author has passed the
// existing DM admission policy. Backend session or conversation ownership is
// deliberately not a prerequisite for managing that author's account link.
func (s *Service) Account(ctx context.Context, job *gateway.GatewayJob) error {
	if job == nil || job.ID <= 0 || job.AuthorID == "" {
		return gateway.ErrDenied
	}
	if job.JobKind == gateway.JobAccountLogout {
		return s.signOut(ctx, job)
	}
	if job.JobKind != gateway.JobAccountLogin && job.JobKind != gateway.JobAccountStatus {
		return s.finishAccount(ctx, job.ID, "Use !account login, !account logout, or !account status in a direct message.")
	}
	check, cancel := context.WithTimeout(ctx, accountCheckTimeout)
	snapshot, err := s.checkAccount(check, job.AuthorID)
	cancel()
	var row *authstate.Session
	if snapshot != nil {
		row = snapshot.Session
	}
	if err == nil {
		text := fmt.Sprintf("You are signed in as %s.", row.PrincipalID)
		if job.JobKind == gateway.JobAccountLogin {
			text = fmt.Sprintf("You are already signed in as %s. To sign in again, use !account logout followed by !account login.", row.PrincipalID)
		}
		return s.finishAccount(ctx, job.ID, text)
	}
	if errors.Is(err, gateway.ErrUserAuthenticationRequired) {
		if job.JobKind == gateway.JobAccountLogin {
			return s.requireLogin(ctx, job, row)
		}
		return s.finishAccount(ctx, job.ID, s.accountStatus(snapshot))
	}
	if errors.Is(err, gateway.ErrUserAuthenticationUnavailable) || errors.Is(err, gateway.ErrDenied) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		text := "Your session could not be verified. Try !account status again. To restart sign-in, use !account logout followed by !account login."
		if row != nil && row.PrincipalID != "" {
			text += " Last linked account: " + row.PrincipalID + "."
		}
		return s.finishAccount(ctx, job.ID, text)
	}
	return err // Native persistence failures retain the Store's error contract.
}

func (s *Service) accountStatus(snapshot *authstate.AccountSnapshot) string {
	const absent = "You are not signed in. Use !account login to connect your account."
	if snapshot == nil || snapshot.Attempt == nil {
		return absent
	}
	remaining := snapshot.Attempt.ExpiresAt.Sub(s.now())
	if remaining <= 0 {
		return absent
	}
	seconds := int64((remaining-1)/time.Second) + 1
	timeLeft := fmt.Sprintf("%02d:%02d", seconds/60, seconds%60)
	switch snapshot.Attempt.State {
	case "pending":
		return "You are not signed in. Sign-in link pending (" + timeLeft + " remaining). Open the latest link, or use !account login to get a new one."
	case "starting", "redirected", "exchanging":
		return "You are not signed in. Sign-in is in progress (" + timeLeft + " remaining). Complete it in the browser that started it, or use !account login to start again."
	default:
		return absent
	}
}

func (s *Service) finishAccount(ctx context.Context, id int64, text string) error {
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCheckTimeout)
	defer cancel()
	return s.options.Store.FinishAccount(save, id, text)
}

func usableAccount(row *authstate.Session) bool {
	return row != nil && row.State == "ready" && row.SessionValue != "" && row.PrincipalID != ""
}

// Identity-only checks never publish an unverified execution client. Ordinary
// Query/ReadTurn restoration continues to require the configured agent.
func (s *Service) checkAccount(ctx context.Context, user string) (*authstate.AccountSnapshot, error) {
	snapshot, err := s.options.Store.AccountSnapshot(ctx, user)
	if err != nil {
		return nil, err
	}
	var row *authstate.Session
	if snapshot != nil {
		row = snapshot.Session
	}
	if !usableAccount(row) {
		return snapshot, gateway.ErrUserAuthenticationRequired
	}
	flight, previous, err := s.beginAccountCheck(ctx, user)
	if err != nil {
		return snapshot, err
	}
	after := previous
	defer func() { s.finishAccountCheck(user, flight, previous, after) }()
	snapshot, err = s.options.Store.AccountSnapshot(flight.ctx, user)
	if err != nil {
		return snapshot, err
	}
	row = nil
	if snapshot != nil {
		row = snapshot.Session
	}
	if row == nil || row.IntegrationID != s.options.IntegrationID || row.SlackUserID != user {
		return nil, gateway.ErrDenied
	}
	if !usableAccount(row) {
		after = &cachedSession{row: row, err: gateway.ErrUserAuthenticationRequired, retryAfter: s.now().Add(15 * time.Second)}
		return snapshot, gateway.ErrUserAuthenticationRequired
	}
	identity, err := s.options.Broker.Check(flight.ctx, row.SessionValue, row.PrincipalID)
	s.mu.Lock()
	current := s.flights[user] == flight && flight.ctx.Err() == nil
	s.mu.Unlock()
	if !current {
		return snapshot, gateway.ErrUserAuthenticationUnavailable
	}
	if err == nil && identity != nil && identity.Factory != nil && identity.Principal == row.PrincipalID {
		if previous != nil && (previous.native == nil || previous.err != nil || previous.row == nil || previous.row.Revision != row.Revision || previous.row.SessionValue != row.SessionValue) {
			after = nil
		}
		return snapshot, nil
	}
	if err == nil {
		err = gateway.ErrDenied
	}
	var remote *agently.BrowserError
	if errors.As(err, &remote) && remote.Reauthenticate {
		if err := s.options.Store.MarkSessionRequired(flight.ctx, row.ID, row.Revision); err != nil {
			return snapshot, err
		}
		snapshot, err = s.options.Store.AccountSnapshot(flight.ctx, user)
		if err != nil {
			return snapshot, err
		}
		row = nil
		if snapshot != nil {
			row = snapshot.Session
		}
		s.mu.Lock()
		current := s.flights[user] == flight && flight.ctx.Err() == nil
		s.mu.Unlock()
		if !current {
			return snapshot, gateway.ErrUserAuthenticationUnavailable
		}
		if usableAccount(row) {
			// The revision comparison may have preserved a callback which won
			// concurrently. Its credential still needs a fresh native check;
			// never label that ready generation as requiring authentication.
			after = &cachedSession{row: row, err: gateway.ErrUserAuthenticationUnavailable}
			return snapshot, gateway.ErrUserAuthenticationUnavailable
		}
		after = &cachedSession{row: row, err: gateway.ErrUserAuthenticationRequired, retryAfter: s.now().Add(15 * time.Second)}
		return snapshot, gateway.ErrUserAuthenticationRequired
	}
	if errors.Is(err, gateway.ErrDenied) {
		after = &cachedSession{row: row, err: gateway.ErrDenied, retryAfter: s.now().Add(15 * time.Second)}
		return snapshot, gateway.ErrDenied
	}
	return snapshot, gateway.ErrUserAuthenticationUnavailable
}

func (s *Service) beginAccountCheck(ctx context.Context, user string) (*loadFlight, *cachedSession, error) {
	for {
		s.mu.Lock()
		if pending := s.flights[user]; pending != nil {
			s.mu.Unlock()
			if err := s.waitFlight(ctx, user, pending); err != nil {
				return nil, nil, err
			}
			continue
		}
		flight := newLoadFlight(ctx)
		previous := s.cache[user]
		s.flights[user] = flight
		s.mu.Unlock()
		return flight, previous, nil
	}
}

func (s *Service) finishAccountCheck(user string, flight *loadFlight, previous, after *cachedSession) {
	s.mu.Lock()
	if s.flights[user] == flight {
		if s.cache[user] == previous && previous != after {
			if after == nil {
				delete(s.cache, user)
			} else {
				s.cache[user] = after
			}
		}
		delete(s.flights, user)
	}
	s.mu.Unlock()
	flight.finish()
}

func (s *Service) signOut(ctx context.Context, job *gateway.GatewayJob) error {
	flight := newLoadFlight(ctx)
	s.mu.Lock()
	old := s.flights[job.AuthorID]
	s.flights[job.AuthorID] = flight
	s.cache[job.AuthorID] = &cachedSession{err: gateway.ErrUserAuthenticationUnavailable}
	s.mu.Unlock()
	if old != nil {
		old.cancel()
	}
	var published *cachedSession
	defer func() { s.finishPublication(job.AuthorID, flight, published) }()
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCheckTimeout)
	defer cancel()
	row, err := s.options.Store.SignOut(save, job.ID)
	if err != nil {
		// A failed or uncertain commit cannot restore a captured credential.
		// Only the durable winner may be restored by a later normal load.
		read, stop := context.WithTimeout(context.WithoutCancel(ctx), accountCheckTimeout)
		winner, readErr := s.options.Store.UserSession(read, job.AuthorID)
		stop()
		if readErr == nil {
			published = &cachedSession{row: winner, err: gateway.ErrUserAuthenticationUnavailable, retryAfter: s.now().Add(15 * time.Second)}
			if winner != nil && winner.State == "signed_out" {
				published.err = gateway.ErrUserAuthenticationRequired
			}
		}
		return err
	}
	published = &cachedSession{row: row, err: gateway.ErrUserAuthenticationRequired, retryAfter: s.now().Add(15 * time.Second)}
	if usableAccount(row) { // An idempotent replay may observe a newer login.
		published.err = gateway.ErrUserAuthenticationUnavailable
		published.retryAfter = time.Time{}
	}
	return nil
}
