package userauth

import (
	"context"
	"encoding/json"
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
	Check(context.Context, string, string) (*agently.BrowserSession, error)
}

type Options struct {
	IntegrationName string
	IntegrationID   int64
	DisplayName     string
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

type loadFlight struct {
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

func newLoadFlight(ctx context.Context) *loadFlight {
	ctx, cancel := context.WithCancel(ctx)
	return &loadFlight{done: make(chan struct{}), ctx: ctx, cancel: cancel}
}

// Only the operation which created a flight may finish it. A superseding
// logout cancels it; cancellation wakes waiters without closing its done twice.
func (f *loadFlight) finish() {
	f.cancel()
	close(f.done)
}

func (s *Service) waitFlight(ctx context.Context, user string, flight *loadFlight) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-flight.done:
		return nil
	case <-flight.ctx.Done():
		// A canceled operation may still be unwinding its native call. Only
		// wait for that completion if it still owns this user's publication.
		s.mu.Lock()
		current := s.flights[user] == flight
		s.mu.Unlock()
		if !current {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-flight.done:
			return nil
		}
	}
}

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
	options.DisplayName = strings.TrimSpace(options.DisplayName)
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
	return s.requireLogin(ctx, job, nil)
}

func (s *Service) requireLogin(ctx context.Context, job *gateway.GatewayJob, expected *authstate.Session) error {
	if job == nil || job.ID <= 0 || job.AuthorID == "" {
		return gateway.ErrDenied
	}
	ticket, err := randomToken()
	if err != nil {
		return err
	}
	link := s.base + s.path + "/start?ticket=" + url.QueryEscape(ticket)
	label := "Sign in"
	if s.options.DisplayName != "" {
		label += " to " + s.options.DisplayName
	}
	// Markdown blocks preserve authored text. Escape ASCII punctuation so a
	// configured name remains a literal link label, including brackets/HTML.
	var escapedLabel strings.Builder
	for _, r := range label {
		if r == '\r' || r == '\n' {
			r = ' '
		}
		if r >= '!' && r <= '/' || r >= ':' && r <= '@' || r >= '[' && r <= '`' || r >= '{' && r <= '~' {
			escapedLabel.WriteByte('\\')
		}
		escapedLabel.WriteRune(r)
	}
	signIn := "[" + escapedLabel.String() + "](" + link + ")"
	text := "Your question was not submitted. " + signIn + ", then send it again."
	if job.HasAttachments || len(job.Attachments) != 0 {
		text = "Your question was not submitted. " + signIn + ", then send your question and files again."
	}
	if !job.BackendSubmissionStartedAt.IsZero() && job.QueryNotSent == nil {
		text = signIn + " to check your existing request. Your question will not be submitted again."
	}
	request := authstate.RequireRequest{Reason: "authentication_required", JobID: job.ID, SlackUserID: job.AuthorID,
		TicketHash: tokenHash(ticket), NoticeText: text, ExpiresAt: s.now().UTC().Add(LoginLifetime), CreationNotSent: job.CreationNotSent, QueryNotSent: job.QueryNotSent}
	if job.JobKind == gateway.JobAccountLogin {
		text = signIn + ", then return to Slack and send your question."
		request.NoticeText = text
		revision := int64(0)
		if expected != nil {
			revision = expected.Revision
		}
		request.ExpectedRevision = &revision
	}
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), accountCheckTimeout)
	defer cancel()
	result, err := s.options.Store.RequireUserAuth(save, request)
	if job.JobKind == gateway.JobAccountLogin && (errors.Is(err, authstate.ErrInvalidAttempt) || errors.Is(err, gateway.ErrConflict)) {
		return s.finishAccount(ctx, job.ID, "Your account changed while sign-in was being prepared. Use !account login again.")
	}
	if err == nil && result != nil {
		s.clearObsoleteAccountFailure(job.AuthorID, result.Session)
	}
	return err
}

// Issuance may race a callback which has already connected the account. Only
// the durable result can invalidate an older failure; never retire a positive
// client, an in-flight publisher, or a newer cached generation here.
func (s *Service) clearObsoleteAccountFailure(user string, row *authstate.Session) {
	if row == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.cache[user]
	if s.flights[user] != nil || entry == nil || entry.err == nil || entry.native != nil || entry.row == nil || entry.row.ID != row.ID {
		return
	}
	if entry.row.Revision < row.Revision || entry.row.Revision == row.Revision && usableAccount(row) && entry.row.SessionValue == row.SessionValue && entry.row.PrincipalID == row.PrincipalID {
		delete(s.cache, user)
	}
}

func (s *Service) Unavailable(ctx context.Context, job *gateway.GatewayJob) error {
	if job == nil || job.ID <= 0 || job.AuthorID == "" {
		return gateway.ErrDenied
	}
	authentication := "Authentication"
	if s.options.DisplayName != "" {
		authentication += " to " + s.options.DisplayName
	}
	text := authentication + " was temporarily unavailable when this question was processed. Your question was not submitted. Please try again."
	if !job.BackendSubmissionStartedAt.IsZero() && job.QueryNotSent == nil {
		text = authentication + " was temporarily unavailable during the last attempt to check this request. Its outcome was not confirmed; the question was not submitted again."
	}
	var plain strings.Builder
	for _, part := range gateway.RenderText(text) {
		plain.WriteString(part.Text)
	}
	_, err := s.options.Store.RequireUserAuth(ctx, authstate.RequireRequest{Reason: "authentication_unavailable", JobID: job.ID, SlackUserID: job.AuthorID, NoticeText: plain.String(), CreationNotSent: job.CreationNotSent, QueryNotSent: job.QueryNotSent})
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
			if err := s.waitFlight(ctx, user, flight); err != nil {
				return nil, err
			}
			continue
		}
		flight := newLoadFlight(ctx)
		s.flights[user] = flight
		s.mu.Unlock()
		entry := s.restoreFlight(user, previous, flight)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if entry == nil {
			continue
		}
		return entry, entry.err
	}
}

func (s *Service) restoreFlight(user string, previous *cachedSession, flight *loadFlight) (entry *cachedSession) {
	defer func() {
		s.mu.Lock()
		// Only this flight may publish its verified result. Logout can replace
		// its ownership immediately while the canceled native call unwinds.
		if entry != nil && flight.ctx.Err() == nil && s.flights[user] == flight && s.cache[user] == previous {
			s.guard(user, entry)
			s.cache[user] = entry
		} else {
			entry = nil
		}
		if s.flights[user] == flight {
			delete(s.flights, user)
		}
		s.mu.Unlock()
		flight.finish()
	}()
	return s.restore(flight.ctx, user)
}

// A callback fences the old credential before its durable commit can wake a
// worker. Restore and callback publication share one per-user flight; no
// network or database operation runs under mu.
func (s *Service) beginPublication(ctx context.Context, user string, expectedRevision int64) (*loadFlight, error) {
	for {
		s.mu.Lock()
		if flight := s.flights[user]; flight != nil {
			s.mu.Unlock()
			if err := s.waitFlight(ctx, user, flight); err != nil {
				return nil, err
			}
			continue
		}
		if current := s.cache[user]; current != nil && current.row != nil && current.row.Revision > expectedRevision {
			s.mu.Unlock()
			return nil, authstate.ErrInvalidAttempt
		}
		flight := newLoadFlight(ctx)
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
	s.mu.Unlock()
	flight.finish()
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

func (c *userClient) CreateConversation(ctx context.Context, input gateway.CreateConversationInput) (string, error) {
	if err := c.current(); err != nil {
		return "", errors.Join(gateway.ErrConversationNotSent, err)
	}
	id, err := c.inner.CreateConversation(ctx, input)
	result := c.service.clientFailure(ctx, c.user, c.entry, err)
	if errors.Is(err, gateway.ErrConversationNotSent) && !errors.Is(result, gateway.ErrConversationNotSent) {
		result = errors.Join(gateway.ErrConversationNotSent, result)
	}
	return id, result
}
func (c *userClient) Query(ctx context.Context, q gateway.Query, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if err := c.current(); err != nil {
		return gateway.Turn{}, errors.Join(gateway.ErrQueryNotSent, err)
	}
	turn, err := c.inner.Query(ctx, q, observe)
	result := c.service.clientFailure(ctx, c.user, c.entry, err)
	if errors.Is(err, gateway.ErrQueryNotSent) && !errors.Is(result, gateway.ErrQueryNotSent) {
		result = errors.Join(gateway.ErrQueryNotSent, result)
	}
	return turn, result
}
func (c *userClient) ReadTurn(ctx context.Context, conversation, request string, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if err := c.current(); err != nil {
		return gateway.Turn{}, err
	}
	turn, err := c.inner.ReadTurn(ctx, conversation, request, observe)
	return turn, c.service.clientFailure(ctx, c.user, c.entry, err)
}

func (c *userClient) UploadFile(ctx context.Context, conversation string, file gateway.FileContent) (gateway.FileReference, error) {
	if err := c.current(); err != nil {
		return gateway.FileReference{}, err
	}
	uploader, ok := c.inner.(gateway.FileUploader)
	if !ok {
		return gateway.FileReference{}, &gateway.AttachmentError{Reason: "attachment_backend_unsupported"}
	}
	reference, err := uploader.UploadFile(ctx, conversation, file)
	if err = c.service.clientFailure(ctx, c.user, c.entry, err); err != nil {
		return gateway.FileReference{}, err
	}
	// Do not publish a receipt to a caller whose credentials changed while the
	// server was accepting the file. The upload may exist, but no Query follows.
	if err := c.current(); err != nil {
		return gateway.FileReference{}, err
	}
	return reference, nil
}

func (c *userClient) ListPendingElicitations(ctx context.Context, conversation string) ([]gateway.Elicitation, error) {
	if err := c.current(); err != nil {
		return nil, err
	}
	client, ok := c.inner.(gateway.ElicitationClient)
	if !ok {
		return nil, gateway.ErrBackendProtocol
	}
	requests, err := client.ListPendingElicitations(ctx, conversation)
	if err = c.service.clientFailure(ctx, c.user, c.entry, err); err != nil {
		return nil, err
	}
	if err = c.current(); err != nil {
		return nil, err
	}
	return requests, nil
}

func (c *userClient) ResolveElicitation(ctx context.Context, conversation, id string, response json.RawMessage) error {
	if err := c.current(); err != nil {
		return err
	}
	client, ok := c.inner.(gateway.ElicitationClient)
	if !ok {
		return gateway.ErrBackendProtocol
	}
	err := client.ResolveElicitation(ctx, conversation, id, response)
	if err = c.service.clientFailure(ctx, c.user, c.entry, err); err != nil {
		return err
	}
	return c.current()
}
