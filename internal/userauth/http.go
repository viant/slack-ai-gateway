package userauth

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var loginPage = template.Must(template.New("login").Parse(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{{.Heading}}</title></head><body><main><h1>{{.Heading}}</h1><p>Connect Slack account <code>{{.SlackUserID}}</code>{{if .DisplayName}} to <strong>{{.DisplayName}}</strong>{{end}} using your organization's sign-in page.</p><p>This link is private; do not share it. Continue only if you requested this connection from that Slack account.</p><form method="post" action="{{.Action}}"><input type="hidden" name="ticket" value="{{.Ticket}}"><input type="hidden" name="confirmation" value="{{.Confirmation}}"><button type="submit">Continue to sign in</button></form></main></body></html>`))

const loginBeginTimeout = 10 * time.Second
const loginCallbackTimeout = 30 * time.Second
const signInLinkRecovery = "Return to Slack and use the latest generated sign-in link. If you need another link, send your question again or use !account login."
const invalidSignInLink = "This sign-in link is invalid, expired, or already used. " + signInLinkRecovery
const invalidSignInAttempt = "This sign-in attempt is no longer valid. " + signInLinkRecovery

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
	if len(r.URL.RawQuery) > 16384 {
		s.page(w, http.StatusBadRequest, "Invalid sign-in request.")
		return
	}
	switch r.URL.EscapedPath() {
	case s.path + "/start":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			s.page(w, http.StatusMethodNotAllowed, "Use the sign-in link from Slack.")
			return
		}
		s.start(w, r)
	case s.path + "/begin":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			s.page(w, http.StatusMethodNotAllowed, "Confirm sign-in using the form.")
			return
		}
		s.begin(w, r)
	case s.path + "/callback":
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			s.page(w, http.StatusMethodNotAllowed, "Invalid sign-in callback.")
			return
		}
		s.callback(w, r)
	default:
		http.NotFound(w, r)
	}
}

func single(values url.Values, key string) string {
	if v := values[key]; len(v) == 1 {
		return v[0]
	}
	return ""
}

func (s *Service) attempt(ctx context.Context, selector authstate.Selector, state string) (*authstate.Attempt, error) {
	attempt, err := s.options.Store.LoginAttempt(ctx, selector)
	if err != nil {
		return nil, err
	}
	if attempt == nil || attempt.Session == nil || attempt.Session.IntegrationID != s.options.IntegrationID || attempt.SessionRevision != attempt.Session.Revision || attempt.State != state || !attempt.ExpiresAt.After(s.now()) {
		return nil, authstate.ErrInvalidAttempt
	}
	return attempt, nil
}

func (s *Service) cookieName(attemptID int64) string {
	return "gateway_login_" + strconv.FormatInt(attemptID, 10)
}

func (s *Service) start(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), accountCheckTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	ticket := single(r.URL.Query(), "ticket")
	if ticket == "" || len(ticket) > 128 {
		s.page(w, http.StatusBadRequest, invalidSignInLink)
		return
	}
	a, err := s.attempt(r.Context(), authstate.Selector{TicketHash: tokenHash(ticket)}, "pending")
	if err != nil {
		s.attemptError(w, err, invalidSignInLink)
		return
	}
	browser, err := randomToken()
	if err != nil {
		s.page(w, http.StatusServiceUnavailable, "Sign-in is temporarily unavailable. Return to Slack and use !account login to request a new link.")
		return
	}
	http.SetCookie(w, &http.Cookie{Name: s.cookieName(a.ID), Value: browser, Path: s.path + "/", HttpOnly: true, Secure: s.secure(), SameSite: http.SameSiteLaxMode, MaxAge: int(LoginLifetime.Seconds())})
	// A browser form needs its same-origin Origin header and must be able to
	// follow Agently's cross-origin sign-in redirect. The POST still verifies
	// the configured origin, browser cookie and confirmation; redirects and
	// callback pages retain no-referrer.
	w.Header().Set("Referrer-Policy", "same-origin")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; base-uri 'none'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	heading := "Connect your account"
	if s.options.DisplayName != "" {
		heading = "Connect " + s.options.DisplayName
	}
	_ = loginPage.Execute(w, struct{ Action, Ticket, Confirmation, SlackUserID, DisplayName, Heading string }{
		s.path + "/begin", ticket, tokenHash(browser + ":" + ticket), a.Session.SlackUserID, s.options.DisplayName, heading})
}

func (s *Service) secure() bool { return len(s.base) >= 8 && s.base[:8] == "https://" }

func (s *Service) begin(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), loginBeginTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	// Compare origin tuples without rewriting the literal registered callback.
	origin := func(raw string) (string, string, int, bool) {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.Path != "" || strings.ContainsAny(raw, "?#\\ \t\r\n") || strings.HasSuffix(u.Host, ":") || u.Scheme != "http" && u.Scheme != "https" {
			return "", "", 0, false
		}
		port := 80
		if u.Scheme == "https" {
			port = 443
		}
		if value := u.Port(); value != "" {
			port, err = strconv.Atoi(value)
			if err != nil || port < 0 || port > 65535 {
				return "", "", 0, false
			}
		}
		return u.Scheme, u.Hostname(), port, true
	}
	origins := r.Header.Values("Origin")
	wantScheme, wantHost, wantPort, wantValid := origin(s.base)
	gotScheme, gotHost, gotPort, gotValid := "", "", 0, false
	if len(origins) == 1 {
		gotScheme, gotHost, gotPort, gotValid = origin(origins[0])
	}
	if !wantValid || !gotValid || gotScheme != wantScheme || !strings.EqualFold(gotHost, wantHost) || gotPort != wantPort {
		s.page(w, http.StatusForbidden, "Sign-in confirmation must come from this page.")
		return
	}
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" {
		s.page(w, http.StatusForbidden, "Sign-in confirmation must come from this page.")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := r.ParseForm(); err != nil {
		s.page(w, http.StatusBadRequest, "Invalid sign-in confirmation.")
		return
	}
	ticket, confirmation := single(r.PostForm, "ticket"), single(r.PostForm, "confirmation")
	if ticket == "" || len(ticket) > 128 || confirmation == "" {
		s.page(w, http.StatusBadRequest, "Invalid sign-in confirmation.")
		return
	}
	a, err := s.attempt(r.Context(), authstate.Selector{TicketHash: tokenHash(ticket)}, "pending")
	if err != nil {
		s.attemptError(w, err, invalidSignInLink)
		return
	}
	cookie, err := r.Cookie(s.cookieName(a.ID))
	if err != nil || cookie.Value == "" || subtle.ConstantTimeCompare([]byte(confirmation), []byte(tokenHash(cookie.Value+":"+ticket))) != 1 {
		s.page(w, http.StatusForbidden, "Open the sign-in link in this browser and confirm again.")
		return
	}
	if _, err = s.options.Store.ClaimLogin(r.Context(), a.ID, tokenHash(cookie.Value)); err != nil {
		s.attemptError(w, err, invalidSignInLink)
		return
	}
	start, err := s.options.Broker.Begin(r.Context(), s.base+s.path+"/callback")
	if err != nil {
		s.fail(r.Context(), a.ID)
		s.page(w, http.StatusServiceUnavailable, "Sign-in could not be started. Return to Slack and use !account login to request a new link.")
		return
	}
	if err = s.options.Store.SetLoginState(r.Context(), a.ID, tokenHash(cookie.Value), tokenHash(start.State)); err != nil {
		s.fail(r.Context(), a.ID)
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	http.Redirect(w, r, start.AuthorizationURL, http.StatusSeeOther)
}

func (s *Service) callback(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), loginCallbackTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	state, code := single(r.URL.Query(), "state"), single(r.URL.Query(), "code")
	if state == "" {
		s.page(w, http.StatusBadRequest, "Sign-in was not completed. Return to Slack and use !account login to request a new link.")
		return
	}
	a, err := s.attempt(r.Context(), authstate.Selector{StateHash: tokenHash(state)}, "redirected")
	if err != nil {
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	cookie, err := r.Cookie(s.cookieName(a.ID))
	if err != nil || cookie.Value == "" {
		s.page(w, http.StatusForbidden, "Complete sign-in in the browser that started it.")
		return
	}
	a, err = s.options.Store.ConsumeLogin(r.Context(), tokenHash(state), tokenHash(cookie.Value))
	if err != nil {
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	if r.URL.Query().Has("error") || code == "" {
		// Only a valid state and the originating browser may terminate this
		// attempt. Cancellation never reaches Core or retires a ready session.
		s.fail(r.Context(), a.ID)
		s.page(w, http.StatusBadRequest, "Sign-in was not completed. Return to Slack and use !account login to request a new link.")
		return
	}
	native, err := s.options.Broker.Complete(r.Context(), code, state)
	if err != nil || r.Context().Err() != nil || native == nil || native.Factory == nil || native.Principal == "" {
		s.fail(r.Context(), a.ID)
		var remote *agently.BrowserError
		if errors.Is(err, gateway.ErrDenied) || errors.As(err, &remote) && remote.Status == http.StatusForbidden {
			agent := "the configured agent"
			if s.options.DisplayName != "" {
				agent = s.options.DisplayName
			}
			s.page(w, http.StatusForbidden, "This account cannot access "+agent+". Contact an administrator.")
			return
		}
		s.page(w, http.StatusServiceUnavailable, "Sign-in could not be completed. Return to Slack and use !account login to request a new link.")
		return
	}
	user := a.Session.SlackUserID
	current, err := s.options.Store.UserSession(r.Context(), user)
	if err != nil {
		s.fail(r.Context(), a.ID)
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	if current == nil || current.Revision != a.SessionRevision {
		s.fail(r.Context(), a.ID)
		s.page(w, http.StatusBadRequest, invalidSignInAttempt)
		return
	}
	displayName := ""
	if s.options.Directory != nil {
		profileCtx, stop := context.WithTimeout(r.Context(), accountCheckTimeout)
		if profile, profileErr := s.options.Directory.User(profileCtx, s.options.WorkspaceID, user); profileErr == nil {
			displayName = profile.DisplayName
		}
		stop()
	}
	persist, stop := context.WithTimeout(context.WithoutCancel(r.Context()), accountCheckTimeout)
	defer stop()
	publication, err := s.beginPublication(persist, user, a.SessionRevision)
	if err != nil {
		s.fail(r.Context(), a.ID)
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	var published *cachedSession
	defer func() { s.finishPublication(user, publication, published) }()
	if err = s.options.Store.FinishLogin(publication.ctx, a.ID, a.SessionRevision, native.Principal, native.ID, displayName); err != nil {
		s.fail(r.Context(), a.ID)
		// A failed CAS may have a newer durable winner. Restore that winner
		// through Core rather than re-enabling a stale cached credential.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		published = s.restore(cleanup, user)
		cancel()
		if published.err != nil {
			published.err = gateway.ErrUserAuthenticationUnavailable
		}
		s.attemptError(w, err, invalidSignInAttempt)
		return
	}
	row, loadErr := s.options.Store.UserSession(publication.ctx, user)
	if loadErr == nil && row != nil && row.PrincipalID == native.Principal && row.SessionValue == native.ID {
		published = &cachedSession{row: row, native: native}
	}
	http.SetCookie(w, &http.Cookie{Name: s.cookieName(a.ID), Value: "", Path: s.path + "/", HttpOnly: true, Secure: s.secure(), SameSite: http.SameSiteLaxMode, MaxAge: -1})
	connected := "Connected"
	if s.options.DisplayName != "" {
		connected += " to " + s.options.DisplayName
	}
	s.page(w, http.StatusOK, connected+" as "+native.Principal+". Return to Slack and resend any question marked as not submitted. Existing requests will be checked again.")
}

func (s *Service) fail(ctx context.Context, id int64) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = s.options.Store.FailLogin(cleanup, id)
}

func (s *Service) page(w http.ResponseWriter, code int, text string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	heading := "Sign in"
	if s.options.DisplayName != "" {
		heading += " to " + s.options.DisplayName
	}
	escapedHeading := template.HTMLEscapeString(heading)
	_, _ = fmt.Fprintf(w, "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>%s</title></head><body><main><h1>%s</h1><p>%s</p></main></body></html>", escapedHeading, escapedHeading, template.HTMLEscapeString(text))
}

func (s *Service) attemptError(w http.ResponseWriter, err error, invalid string) {
	if errors.Is(err, authstate.ErrInvalidAttempt) || errors.Is(err, gateway.ErrConflict) {
		s.page(w, http.StatusBadRequest, invalid)
		return
	}
	s.page(w, http.StatusServiceUnavailable, "Sign-in is temporarily unavailable. Try again in Slack, or use !account login to request a new link.")
}
