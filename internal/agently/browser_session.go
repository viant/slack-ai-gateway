package agently

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// BrowserBroker uses Core's OAuth and BFF session endpoints. It never exchanges
// a code at an IdP or owns an IdP access/refresh token.
type BrowserBroker struct {
	base, agent string
	http        *http.Client
}

type BrowserStart struct {
	AuthorizationURL string
	State            string
}

type BrowserSession struct {
	ID, Principal, Binding string
	Factory                *Factory
}

// SetGuard installs the owning user's credential-generation fence before the
// session factory is published. Existing HTTP/SDK requests share this fence.
func (s *BrowserSession) SetGuard(guard func() error) { s.Factory.guard = guard }

// UserSessionMissing classifies the existing private session error without
// exposing a cookie or native error text to the user-authentication layer.
func UserSessionMissing(err error) bool {
	var missing *missingSession
	return errors.As(err, &missing)
}

// UserSessionFailure translates the existing redacted readiness wrapper at its
// owning boundary. The wrapper intentionally does not retain arbitrary causes;
// callers must not infer session state from its text.
func UserSessionFailure(err error) (error, bool) {
	var failure *authFailure
	if !errors.As(err, &failure) {
		return nil, false
	}
	if failure.identity || failure.category == "agent_unavailable" || failure.status == http.StatusForbidden {
		return gateway.ErrDenied, true
	}
	return &BrowserError{Status: failure.status, Reauthenticate: failure.category == "session_missing", RetryAfter: failure.retryAfter, LocalRetryFloor: failure.localRetryFloor}, true
}

// BrowserError contains only a classified native HTTP result. It deliberately
// excludes URLs, codes, state, cookies and upstream response bodies.
type BrowserError struct {
	Status          int
	Reauthenticate  bool
	RetryAfter      time.Duration
	LocalRetryFloor time.Duration
}

func (e *BrowserError) Error() string { return "Agently user session is unavailable" }

func NewBrowserBroker(base, agent string, client *http.Client) (*BrowserBroker, error) {
	if strings.TrimSpace(agent) == "" {
		return nil, errors.New("Agently agent is required")
	}
	f, err := NewFactory(base, client, unusedCredentials{})
	if err != nil {
		return nil, err
	}
	return &BrowserBroker{base: f.base, agent: agent, http: f.http}, nil
}

func (b *BrowserBroker) factory() *Factory {
	c := *b.http
	c.Jar, _ = cookiejar.New(nil)
	return &Factory{base: b.base, http: &c, session: &sessionIdentity{agent: b.agent}}
}

func browserFailure(err error) error {
	if err == nil {
		return nil
	}
	var api *APIError
	if errors.As(err, &api) {
		return &BrowserError{Status: api.Status, Reauthenticate: api.Status == 401 || api.Status == 404, RetryAfter: api.RetryAfter, LocalRetryFloor: api.localRetryFloor}
	}
	var missing *missingSession
	if errors.As(err, &missing) {
		return &BrowserError{Status: missing.status, Reauthenticate: true, RetryAfter: missing.retryAfter}
	}
	if classified, ok := UserSessionFailure(err); ok {
		return classified
	}
	return &BrowserError{}
}

func (b *BrowserBroker) Begin(ctx context.Context, redirectURI string) (BrowserStart, error) {
	f := b.factory()
	var out struct {
		AuthURL     string `json:"authURL"`
		State       string `json:"state"`
		RedirectURI string `json:"redirectURI"`
		PKCE        bool   `json:"pkce"`
	}
	c := &Client{factory: f}
	if err := c.do(ctx, http.MethodPost, "/v1/api/auth/oauth/initiate", map[string]string{"redirectURI": redirectURI}, &out); err != nil {
		return BrowserStart{}, browserFailure(err)
	}
	u, err := url.Parse(out.AuthURL)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && (u.Scheme != "http" || !loopbackHost(u.Hostname()))) || out.State == "" || out.RedirectURI != redirectURI || !out.PKCE {
		return BrowserStart{}, gateway.ErrBackendProtocol
	}
	return BrowserStart{AuthorizationURL: out.AuthURL, State: out.State}, nil
}

func loopbackHost(host string) bool {
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || ip != nil && ip.IsLoopback()
}

// Complete makes exactly one native callback request. A lost response is not
// retried because the authorization code may already have been consumed.
func (b *BrowserBroker) Complete(ctx context.Context, code, state string) (*BrowserSession, error) {
	if code == "" || state == "" {
		return nil, &BrowserError{Reauthenticate: true}
	}
	f := b.factory()
	c := &Client{factory: f}
	var out struct {
		SessionID string `json:"sessionId"`
	}
	if err := c.do(ctx, http.MethodPost, "/v1/api/auth/oauth/callback", map[string]string{"code": code, "state": state}, &out); err != nil {
		return nil, browserFailure(err)
	}
	return b.verified(ctx, f, out.SessionID, "")
}

// Attach lets Core restore the session and issue its own cookie and expiry.
// Gateway persistence contains only the opaque session ID.
func (b *BrowserBroker) Attach(ctx context.Context, id, expectedPrincipal string) (*BrowserSession, error) {
	f, err := b.attach(ctx, id, expectedPrincipal)
	if err != nil {
		return nil, err
	}
	return b.verified(ctx, f, id, expectedPrincipal)
}

// Check verifies the native account without requiring access to the configured
// agent. Its result is never an execution-readiness assertion.
func (b *BrowserBroker) Check(ctx context.Context, id, expectedPrincipal string) (*BrowserSession, error) {
	f, err := b.attach(ctx, id, expectedPrincipal)
	if err != nil {
		return nil, err
	}
	return b.identity(ctx, f, id, expectedPrincipal)
}

func (b *BrowserBroker) attach(ctx context.Context, id, expectedPrincipal string) (*Factory, error) {
	if id == "" || expectedPrincipal == "" {
		return nil, &BrowserError{Reauthenticate: true}
	}
	f := b.factory()
	c := &Client{factory: f}
	if err := c.do(ctx, http.MethodPost, "/v1/api/auth/session/attach", map[string]string{"sessionId": id}, nil); err != nil {
		return nil, browserFailure(err)
	}
	return f, nil
}

func (b *BrowserBroker) verified(ctx context.Context, f *Factory, id, expected string) (*BrowserSession, error) {
	session, err := b.identity(ctx, f, id, expected)
	if err != nil {
		return nil, err
	}
	if err := f.Verify(ctx); err != nil {
		return nil, browserFailure(err)
	}
	return session, nil
}

func (b *BrowserBroker) identity(ctx context.Context, f *Factory, id, expected string) (*BrowserSession, error) {
	if id == "" {
		return nil, gateway.ErrBackendProtocol
	}
	var me struct {
		Subject        string `json:"subject"`
		Provider       string `json:"provider"`
		SessionBinding string `json:"sessionBinding"`
	}
	c := &Client{factory: f}
	if err := c.do(ctx, http.MethodGet, "/v1/api/auth/me", nil, &me); err != nil {
		return nil, browserFailure(err)
	}
	if me.Subject == "" || me.Provider != "session" || expected != "" && me.Subject != expected {
		return nil, gateway.ErrDenied
	}
	f.session.principal = me.Subject
	return &BrowserSession{ID: id, Principal: me.Subject, Binding: me.SessionBinding, Factory: f}, nil
}
