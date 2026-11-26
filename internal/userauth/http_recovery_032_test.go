package userauth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func assertLoginRecovery(t *testing.T, w *httptest.ResponseRecorder, wantStatus int) {
	t.Helper()
	body := w.Body.String()
	if w.Code != wantStatus || !strings.Contains(body, "!account login") || strings.Contains(body, "!account logout") {
		t.Fatalf("status=%d body=%s", w.Code, body)
	}
	if wantStatus == http.StatusBadRequest && (!strings.Contains(body, "latest generated sign-in link") || !strings.Contains(body, "send your question again")) {
		t.Fatal("invalid attempt did not identify the latest generated link and a new question as recovery paths")
	}
}

func TestOldSignInLinksOfferLoginWithoutLogout(t *testing.T) {
	for _, state := range []string{"expired", "starting", "redirected", "exchanging", "completed", "failed", "older_revision"} {
		t.Run(state, func(t *testing.T) {
			store := newMemoryStore()
			s := testService(t, store, newCoreFixture(t))
			if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
				t.Fatal(err)
			}
			store.mu.Lock()
			link := signInURL(t, store.requests[0].NoticeText)
			for _, a := range store.attempts {
				switch state {
				case "expired":
					a.ExpiresAt = time.Now().Add(-time.Second)
				case "older_revision":
					store.sessions["alice"].Revision++
				default:
					a.State = state
				}
			}
			store.mu.Unlock()
			w := httptest.NewRecorder()
			s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, link, nil))
			assertLoginRecovery(t, w, http.StatusBadRequest)
		})
	}
}

func TestStaleCallbackOffersLatestRequestedLink(t *testing.T) {
	for _, cause := range []string{"expired", "failed", "older_revision", "completed"} {
		t.Run(cause, func(t *testing.T) {
			store := newMemoryStore()
			s := testService(t, store, newCoreFixture(t))
			flow := beginFlow(t, s, store, "alice", 1)
			store.mu.Lock()
			for _, a := range store.attempts {
				switch cause {
				case "expired":
					a.ExpiresAt = time.Now().Add(-time.Second)
				case "older_revision":
					store.sessions["alice"].Revision++
				default:
					a.State = cause
				}
			}
			store.mu.Unlock()
			assertLoginRecovery(t, flow.callback(t, flow.state, "code-"+flow.state), http.StatusBadRequest)
		})
	}
}

func TestStaleSignInConfirmationOffersLatestRequestedLink(t *testing.T) {
	store := newMemoryStore()
	s := testService(t, store, newCoreFixture(t))
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
		t.Fatal(err)
	}
	link := signInURL(t, store.requests[0].NoticeText)
	u, err := url.Parse(link)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, link, nil))
	match := formConfirmation.FindStringSubmatch(w.Body.String())
	if w.Code != http.StatusOK || len(match) != 2 {
		t.Fatal("initial invitation did not open its confirmation page")
	}
	store.mu.Lock()
	store.sessions["alice"].Revision++
	store.mu.Unlock()
	form := url.Values{"ticket": {u.Query().Get("ticket")}, "confirmation": {match[1]}}
	r := httptest.NewRequest(http.MethodPost, s.base+s.path+"/begin", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", s.base)
	for _, cookie := range w.Result().Cookies() {
		r.AddCookie(cookie)
	}
	w = httptest.NewRecorder()
	s.ServeHTTP(w, r)
	assertLoginRecovery(t, w, http.StatusBadRequest)
}

type recoveryFailureStore struct {
	*memoryStore
	lookupErr, finishErr error
}

func (s *recoveryFailureStore) LoginAttempt(ctx context.Context, selector authstate.Selector) (*authstate.Attempt, error) {
	if s.lookupErr != nil {
		return nil, s.lookupErr
	}
	return s.memoryStore.LoginAttempt(ctx, selector)
}

func (s *recoveryFailureStore) FinishLogin(ctx context.Context, id, revision int64, principal, sessionValue, slackName string) error {
	if s.finishErr != nil {
		return s.finishErr
	}
	return s.memoryStore.FinishLogin(ctx, id, revision, principal, sessionValue, slackName)
}

func TestBrowserStorageFailureDoesNotClaimReplacedAttempt(t *testing.T) {
	store := newMemoryStore()
	s := testService(t, store, newCoreFixture(t))
	s.options.Store = &recoveryFailureStore{memoryStore: store, lookupErr: errors.New("private persistence details")}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, s.base+s.path+"/start?ticket=opaque-private-ticket", nil))
	assertLoginRecovery(t, w, http.StatusServiceUnavailable)
	for _, private := range []string{"private persistence", "opaque-private-ticket", "replaced", "expired", "no longer valid"} {
		if strings.Contains(w.Body.String(), private) {
			t.Fatalf("storage failure disclosed details or claimed an invalid link: %s", private)
		}
	}
}

func TestCallbackFinishConflictAndStorageFailureHaveDistinctRecovery(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		code int
	}{
		{name: "stale_revision", err: authstate.ErrInvalidAttempt, code: http.StatusBadRequest},
		{name: "storage_unavailable", err: errors.New("private commit failure"), code: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newMemoryStore()
			s := testService(t, store, newCoreFixture(t))
			flow := beginFlow(t, s, store, "alice", 1)
			s.options.Store = &recoveryFailureStore{memoryStore: store, finishErr: test.err}
			w := flow.callback(t, flow.state, "code-"+flow.state)
			assertLoginRecovery(t, w, test.code)
			if strings.Contains(w.Body.String(), "private commit") || strings.Contains(w.Body.String(), flow.state) {
				t.Fatal("callback recovery disclosed private details")
			}
			if test.code == http.StatusServiceUnavailable && strings.Contains(w.Body.String(), "no longer valid") {
				t.Fatal("storage failure was presented as a replaced attempt")
			}
		})
	}
}

func TestSignInPermissionAndOriginErrorsRetainSpecificGuidance(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodPost, s.base+s.path+"/begin", nil))
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "confirmation must come from this page") || strings.Contains(w.Body.String(), "!account logout") {
		t.Fatal("origin failure lost its specific recovery instruction")
	}
	flow := beginFlow(t, s, store, "alice", 1)
	core.mu.Lock()
	core.metadataStatus = http.StatusForbidden
	core.mu.Unlock()
	w = flow.callback(t, flow.state, "code-"+flow.state)
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "Contact an administrator") || strings.Contains(w.Body.String(), "!account logout") {
		t.Fatal("agent permission failure lost its specific recovery instruction")
	}
}
