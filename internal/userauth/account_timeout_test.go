package userauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type deadlineBroker struct{ begin, complete, check int }

func (b *deadlineBroker) Begin(ctx context.Context, _ string) (agently.BrowserStart, error) {
	b.begin++
	<-ctx.Done()
	return agently.BrowserStart{}, ctx.Err()
}
func (b *deadlineBroker) Complete(ctx context.Context, _, _ string) (*agently.BrowserSession, error) {
	b.complete++
	<-ctx.Done()
	return nil, ctx.Err()
}
func (b *deadlineBroker) Attach(context.Context, string, string) (*agently.BrowserSession, error) {
	panic("account deadline fixture must not restore execution authority")
}
func (b *deadlineBroker) Check(ctx context.Context, _, _ string) (*agently.BrowserSession, error) {
	b.check++
	<-ctx.Done()
	return nil, ctx.Err()
}

func deadlineService(t *testing.T, store *memoryStore, broker *deadlineBroker) *Service {
	t.Helper()
	s, err := New(Options{IntegrationName: "steward", IntegrationID: 7, PublicURL: "http://127.0.0.1:9188", Store: store, Broker: broker})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAccountCheckBudgetIncludesExistingFlightAndNativeHTTP(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(map[bool]string{false: "native_check", true: "existing_restore"}[blocked], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, broker := newMemoryStore(), &deadlineBroker{}
				store.sessions["alice"] = &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", PrincipalID: "subject", State: "ready", SessionValue: "native-session", Revision: 1}
				s := deadlineService(t, store, broker)
				if blocked {
					old := newLoadFlight(context.Background())
					s.flights["alice"] = old
					defer old.finish() // This fixture, rather than logout, owns completion.
				}
				started := time.Now()
				if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountStatus)); err != nil {
					t.Fatal(err)
				}
				if elapsed := time.Since(started); elapsed != 3*time.Second {
					t.Fatalf("account check elapsed=%s", elapsed)
				}
				if store.sessions["alice"].State != "ready" || len(store.attempts) != 0 {
					t.Fatal("timeout mutated the account or started OAuth")
				}
				if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
					t.Fatal(err)
				}
				if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountLogin)); err != nil {
					t.Fatal(err)
				}
				if len(store.attempts) != 1 {
					t.Fatal("timed-out check prevented a new local sign-in")
				}
			})
		})
	}
}

type deadlineSnapshotStore struct{ *memoryStore }

func (m deadlineSnapshotStore) AccountSnapshot(ctx context.Context, _ string) (*authstate.AccountSnapshot, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAccountSnapshotSharesTheAccountCheckBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, broker := newMemoryStore(), &deadlineBroker{}
		s := deadlineService(t, store, broker)
		s.options.Store = deadlineSnapshotStore{store}
		started := time.Now()
		if err := s.Account(context.Background(), accountJob(store, 1, "alice", gateway.JobAccountStatus)); err != nil {
			t.Fatal(err)
		}
		if time.Since(started) != accountCheckTimeout || !strings.Contains(accountResult(store, 1), "could not be verified") || broker.check != 0 || len(store.requests) != 0 {
			t.Fatal("snapshot timeout exceeded the account budget or started sign-in")
		}
	})
}

func TestBrowserSignInNativeCallsHaveAggregateDeadlines(t *testing.T) {
	for _, callback := range []bool{false, true} {
		t.Run(map[bool]string{false: "begin", true: "callback"}[callback], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, broker := newMemoryStore(), &deadlineBroker{}
				row := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "required", Revision: 1}
				store.sessions["alice"] = row
				a := &authstate.Attempt{ID: 2, SessionID: 1, JobID: 1, SessionRevision: 1, TicketHash: tokenHash("ticket"), StateHash: tokenHash("state"), BrowserHash: tokenHash("browser"), State: "pending", ExpiresAt: time.Now().Add(LoginLifetime), Session: cloneSession(row)}
				store.attempts[a.ID] = a
				s := deadlineService(t, store, broker)
				form := url.Values{"ticket": {"ticket"}, "confirmation": {tokenHash("browser:ticket")}}
				r := httptest.NewRequest(http.MethodPost, s.base+s.path+"/begin", strings.NewReader(form.Encode()))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				r.Header.Set("Origin", s.base)
				want := 10 * time.Second
				if callback {
					a.State = "redirected"
					r = httptest.NewRequest(http.MethodGet, s.base+s.path+"/callback?state=state&code=synthetic-code", nil)
					want = 30 * time.Second
				}
				r.AddCookie(&http.Cookie{Name: s.cookieName(a.ID), Value: "browser"})
				started := time.Now()
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if w.Code != http.StatusServiceUnavailable || time.Since(started) != want || a.State != "failed" {
					t.Fatalf("unbounded sign-in: status=%d elapsed=%s state=%s", w.Code, time.Since(started), a.State)
				}
				if broker.begin+broker.complete != 1 || len(s.flights) != 0 {
					t.Fatal("ambiguous OAuth call retried or left publication owned")
				}
				if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
					t.Fatal(err)
				}
				if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountLogin)); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
