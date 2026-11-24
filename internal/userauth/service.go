package userauth

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const LoginLifetime = 10 * time.Minute

type Broker interface {
	Begin(context.Context, string) (agently.BrowserStart, error)
	Complete(context.Context, string, string) (*agently.BrowserSession, error)
	Attach(context.Context, string, string) (*agently.BrowserSession, error)
}

type Options struct {
	IntegrationName string
	IntegrationID   int64
	PublicURL       string
	WorkspaceID     string
	Directory       gateway.SlackDirectory
	Store           authstate.Store
	Broker          Broker
}

type cachedSession struct {
	row        *authstate.Session
	native     *agently.BrowserSession
	err        error
	retryAfter time.Time
}

type loadFlight struct{ done chan struct{} }

// Service has no background probe or token refresher. Native Core validates
// requests and refreshes its tokens. Restore is deduplicated only while needed.
type Service struct {
	options Options
	base    string
	path    string
	now     func() time.Time
	mu      sync.Mutex
	cache   map[string]*cachedSession
	flights map[string]*loadFlight
}

func New(options Options) (*Service, error) {
	u, err := url.Parse(options.PublicURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && (u.Scheme != "http" || !isLoopback(u.Hostname())) {
		return nil, errors.New("user authentication requires an HTTPS public origin or HTTP loopback")
	}
	if options.IntegrationName == "" || options.IntegrationName == "." || options.IntegrationName == ".." || options.IntegrationID <= 0 || options.Store == nil || options.Broker == nil {
		return nil, errors.New("user authentication components are incomplete")
	}
	return &Service{options: options, base: strings.TrimRight(u.String(), "/"), path: "/auth/agently/" + url.PathEscape(options.IntegrationName), now: time.Now,
		cache: make(map[string]*cachedSession), flights: make(map[string]*loadFlight)}, nil
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || ip != nil && ip.IsLoopback()
}

func (s *Service) BasePath() string { return s.path }

func (s *Service) Resolve(ctx context.Context, slackUser, expectedPrincipal string) (string, error) {
	if slackUser == "" {
		return "", gateway.ErrDenied
	}
	entry, err := s.load(ctx, slackUser)
	if err != nil {
		return "", err
	}
	if expectedPrincipal != "" && entry.row.PrincipalID != expectedPrincipal {
		return "", &gateway.BackendAccountMismatchError{ExpectedPrincipalID: expectedPrincipal, ActualPrincipalID: entry.row.PrincipalID}
	}
	return entry.row.PrincipalID, nil
}

func (s *Service) ForIdentity(ctx context.Context, identity gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	if identity.PrincipalID == "" || identity.SlackUserID == "" {
		return nil, gateway.ErrDenied
	}
	entry, err := s.load(ctx, identity.SlackUserID)
	if err != nil {
		return nil, err
	}
	if entry.row.PrincipalID != identity.PrincipalID {
		return nil, &gateway.BackendAccountMismatchError{ExpectedPrincipalID: identity.PrincipalID, ActualPrincipalID: entry.row.PrincipalID}
	}
	client, err := entry.native.Factory.ForPrincipal(ctx, identity.PrincipalID)
	if err != nil {
		return nil, s.clientFailure(ctx, identity.SlackUserID, entry, err)
	}
	return &userClient{service: s, user: identity.SlackUserID, entry: entry, inner: client}, nil
}

func (s *Service) RequireLogin(ctx context.Context, job *gateway.GatewayJob) error {
	if job == nil || job.ID <= 0 || job.AuthorID == "" {
		return gateway.ErrDenied
	}
	ticket, err := randomToken()
	if err != nil {
		return err
	}
	link := s.base + s.path + "/start?ticket=" + url.QueryEscape(ticket)
	signIn := "[Sign in to Viant Steward](" + link + ")"
	text := "Your question was not submitted. " + signIn + ", then send it again."
	if !job.BackendSubmissionStartedAt.IsZero() {
		text = signIn + " to check your existing request. Your question will not be submitted again."
	}
	_, err = s.options.Store.RequireUserAuth(ctx, authstate.RequireRequest{Reason: "authentication_required", JobID: job.ID, SlackUserID: job.AuthorID,
		TicketHash: tokenHash(ticket), NoticeText: text, ExpiresAt: s.now().UTC().Add(LoginLifetime)})
	return err
}

func (s *Service) Unavailable(ctx context.Context, job *gateway.GatewayJob) error {
	if job == nil || job.ID <= 0 || job.AuthorID == "" {
		return gateway.ErrDenied
	}
	text := "Authentication to Viant Steward is temporarily unavailable. Your question was not submitted. Please try again later."
	if !job.BackendSubmissionStartedAt.IsZero() {
		text = "Authentication to Viant Steward is temporarily unavailable. We will check your existing request; your question will not be submitted again."
	}
	_, err := s.options.Store.RequireUserAuth(ctx, authstate.RequireRequest{Reason: "authentication_unavailable", JobID: job.ID, SlackUserID: job.AuthorID, NoticeText: text})
	return err
}

func (s *Service) load(ctx context.Context, user string) (*cachedSession, error) {
	for {
		s.mu.Lock()
		previous := s.cache[user]
		if previous != nil && (previous.native != nil || previous.retryAfter.After(s.now())) {
			s.mu.Unlock()
			return previous, previous.err
		}
		if flight := s.flights[user]; flight != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-flight.done:
				continue
			}
		}
		flight := &loadFlight{done: make(chan struct{})}
		s.flights[user] = flight
		s.mu.Unlock()
		entry := s.restore(ctx, user)
		s.mu.Lock()
		// Only this flight can publish its result. Publication is serialized
		// with a durable callback commit for the same original Slack account.
		if ctx.Err() == nil && s.flights[user] == flight && s.cache[user] == previous {
			s.guard(user, entry)
			s.cache[user] = entry
		} else {
			entry = nil
		}
		if s.flights[user] == flight {
			delete(s.flights, user)
		}
		close(flight.done)
		s.mu.Unlock()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if entry == nil {
			continue
		}
		return entry, entry.err
	}
}

// A callback fences the old credential before its durable commit can wake a
// worker. Restore and callback publication share one per-user flight; no
// network or database operation runs under mu.
func (s *Service) beginPublication(ctx context.Context, user string, expectedRevision int64) (*loadFlight, error) {
	for {
		s.mu.Lock()
		if flight := s.flights[user]; flight != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-flight.done:
				continue
			}
		}
		if current := s.cache[user]; current != nil && current.native != nil && current.row.Revision > expectedRevision {
			s.mu.Unlock()
			return nil, authstate.ErrInvalidAttempt
		}
		flight := &loadFlight{done: make(chan struct{})}
		s.flights[user] = flight
		s.cache[user] = &cachedSession{err: gateway.ErrUserAuthenticationUnavailable}
		s.mu.Unlock()
		return flight, nil
	}
}

func (s *Service) finishPublication(user string, flight *loadFlight, entry *cachedSession) {
	if entry == nil {
		entry = &cachedSession{err: gateway.ErrUserAuthenticationUnavailable, retryAfter: s.now().Add(15 * time.Second)}
	}
	s.mu.Lock()
	if s.flights[user] == flight {
		s.guard(user, entry)
		s.cache[user] = entry
		delete(s.flights, user)
	}
	close(flight.done)
	s.mu.Unlock()
}

// Called with mu held, before publication. The underlying HTTP and AG-UI
// transport already invoke this guard; no second request transport is added.
func (s *Service) guard(user string, entry *cachedSession) {
	if entry == nil || entry.native == nil {
		return
	}
	entry.native.SetGuard(func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if current := s.cache[user]; current != entry {
			if current != nil && errors.Is(current.err, gateway.ErrUserAuthenticationRequired) {
				return gateway.ErrUserAuthenticationRequired
			}
			return gateway.ErrUserAuthenticationUnavailable
		}
		return nil
	})
}

func (s *Service) restore(ctx context.Context, user string) *cachedSession {
	entry := &cachedSession{retryAfter: s.now().Add(15 * time.Second)}
	row, err := s.options.Store.UserSession(ctx, user)
	if err != nil {
		entry.err = err
		return entry
	}
	entry.row = row
	if row == nil || row.State != "ready" || row.SessionValue == "" || row.PrincipalID == "" {
		entry.err = gateway.ErrUserAuthenticationRequired
		return entry
	}
	if row.IntegrationID != s.options.IntegrationID || row.SlackUserID != user {
		entry.err = gateway.ErrDenied
		return entry
	}
	native, err := s.options.Broker.Attach(ctx, row.SessionValue, row.PrincipalID)
	if err != nil {
		entry.retryAfter = s.now().Add(userRetryDelay(err))
		entry.err = s.classify(ctx, row, err)
		return entry
	}
	if native == nil || native.Factory == nil || native.Principal != row.PrincipalID {
		entry.err = gateway.ErrDenied
		return entry
	}
	entry.native = native
	return entry
}

func userRetryDelay(err error) time.Duration {
	delay := 15 * time.Second
	var remote *agently.BrowserError
	if errors.As(err, &remote) {
		delay = max(delay, remote.RetryAfter, remote.LocalRetryFloor)
	}
	var api *agently.APIError
	if errors.As(err, &api) {
		delay = max(delay, api.RetryAfter)
	}
	return delay
}

func (s *Service) classify(ctx context.Context, row *authstate.Session, err error) error {
	if errors.Is(err, gateway.ErrDenied) || errors.Is(err, gateway.ErrConflict) {
		return gateway.ErrDenied
	}
	var remote *agently.BrowserError
	if errors.As(err, &remote) && remote.Status == http.StatusForbidden {
		return gateway.ErrDenied
	}
	if errors.As(err, &remote) && remote.Reauthenticate {
		if row != nil {
			if storeErr := s.options.Store.MarkSessionRequired(ctx, row.ID, row.Revision); storeErr != nil {
				return storeErr
			}
		}
		return gateway.ErrUserAuthenticationRequired
	}
	return gateway.ErrUserAuthenticationUnavailable
}

func (s *Service) clientFailure(ctx context.Context, user string, entry *cachedSession, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	var api *agently.APIError
	var reauthenticate bool
	retryCause := err
	if errors.As(err, &api) {
		if api.Status == http.StatusForbidden {
			return gateway.ErrDenied
		}
		if api.Status != http.StatusUnauthorized && api.Status < 500 && api.Status != 408 && api.Status != 429 && api.Status != 0 {
			return err
		}
		reauthenticate = api.Status == http.StatusUnauthorized
	} else if agently.UserSessionMissing(err) {
		reauthenticate = true
	} else if classified, ok := agently.UserSessionFailure(err); ok {
		retryCause = classified
		if errors.Is(classified, gateway.ErrDenied) {
			return s.denyClient(user, entry)
		}
		var remote *agently.BrowserError
		if errors.As(classified, &remote) {
			reauthenticate = remote.Reauthenticate
		}
	} else if errors.Is(err, gateway.ErrBackendAuth) {
		// A confirmed owner/agent/subject mismatch is local to this user and
		// operation. Never leak the shared-manager fatal auth sentinel.
		return s.denyClient(user, entry)
	} else {
		return err
	}
	s.mu.Lock()
	if s.cache[user] != entry {
		s.mu.Unlock()
		return gateway.ErrUserAuthenticationUnavailable
	}
	replacement := &cachedSession{row: entry.row, retryAfter: s.now().Add(userRetryDelay(retryCause)), err: gateway.ErrUserAuthenticationUnavailable}
	if reauthenticate {
		replacement.err = gateway.ErrUserAuthenticationRequired
	}
	s.cache[user] = replacement
	s.mu.Unlock()
	if reauthenticate {
		if storeErr := s.options.Store.MarkSessionRequired(ctx, entry.row.ID, entry.row.Revision); storeErr != nil {
			return storeErr
		}
	}
	return replacement.err
}

func (s *Service) denyClient(user string, entry *cachedSession) error {
	s.mu.Lock()
	if s.cache[user] == entry {
		s.cache[user] = &cachedSession{row: entry.row, err: gateway.ErrDenied, retryAfter: s.now().Add(15 * time.Second)}
	}
	s.mu.Unlock()
	return gateway.ErrDenied
}

func (c *userClient) current() error {
	c.service.mu.Lock()
	defer c.service.mu.Unlock()
	if c.service.cache[c.user] != c.entry {
		return gateway.ErrUserAuthenticationUnavailable
	}
	return nil
}

type userClient struct {
	service *Service
	user    string
	entry   *cachedSession
	inner   gateway.AgentlyClient
}

func (c *userClient) CreateConversation(ctx context.Context, agent string) (string, error) {
	if err := c.current(); err != nil {
		return "", err
	}
	id, err := c.inner.CreateConversation(ctx, agent)
	return id, c.service.clientFailure(ctx, c.user, c.entry, err)
}
func (c *userClient) Query(ctx context.Context, q gateway.Query, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if err := c.current(); err != nil {
		return gateway.Turn{}, err
	}
	turn, err := c.inner.Query(ctx, q, observe)
	return turn, c.service.clientFailure(ctx, c.user, c.entry, err)
}
func (c *userClient) ReadTurn(ctx context.Context, conversation, request string, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if err := c.current(); err != nil {
		return gateway.Turn{}, err
	}
	turn, err := c.inner.ReadTurn(ctx, conversation, request, observe)
	return turn, c.service.clientFailure(ctx, c.user, c.entry, err)
}
