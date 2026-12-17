package userauth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func accountJob(store *memoryStore, id int64, user string, kind gateway.JobKind) *gateway.GatewayJob {
	store.mu.Lock()
	store.accountUsers[id] = user
	store.mu.Unlock()
	return &gateway.GatewayJob{ID: id, Message: gateway.Message{AuthorID: user, JobKind: kind, Surface: gateway.SurfaceDirectMessage}}
}

func accountResult(store *memoryStore, id int64) string {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.accountResults[id]
}

func TestAccountLocalResetAndNewLoginDoNotRequireCore(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	for id, kind := range []gateway.JobKind{gateway.JobAccountStatus, gateway.JobAccountLogin, gateway.JobAccountLogin} {
		if err := s.Account(context.Background(), accountJob(store, int64(id+1), "alice", kind)); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(accountResult(store, 1), "not signed in") || !strings.Contains(accountResult(store, 2), "[Sign in") || !strings.Contains(accountResult(store, 3), ", then return to Slack and send your question.") {
		t.Fatal("account commands lost their sign-in or next-step guidance")
	}
	store.mu.Lock()
	if len(store.attempts) != 2 {
		t.Fatal("repeated explicit login did not replace the invitation")
	}
	oldNotice := store.requests[0].NoticeText
	store.mu.Unlock()
	if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	preview := httptest.NewRecorder()
	s.ServeHTTP(preview, httptest.NewRequest(http.MethodGet, signInURL(t, oldNotice), nil))
	if preview.Code != http.StatusBadRequest {
		t.Fatal("logout left the old invitation usable")
	}
	if err := s.Account(context.Background(), accountJob(store, 5, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	count := len(store.attempts)
	store.mu.Unlock()
	if count != 3 || !strings.Contains(accountResult(store, 5), "[Sign in") {
		t.Fatal("logout did not make a fresh local invitation possible")
	}
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.start != 0 || core.attach != 0 || core.complete != 0 || core.creates != 0 {
		t.Fatal("local account commands contacted Core")
	}
}

func TestAccountFreshIdentityCheckDoesNotRequireAgentAccess(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
		t.Fatal("login failed")
	}
	core.mu.Lock()
	core.metadataStatus = http.StatusForbidden
	core.mu.Unlock()
	// No execution cache exists in this new service. Account checks must not
	// turn their identity-only result into agent execution readiness.
	s = testService(t, store, core)
	for id, kind := range []gateway.JobKind{gateway.JobAccountStatus, gateway.JobAccountLogin} {
		if err := s.Account(context.Background(), accountJob(store, int64(id+2), "alice", kind)); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(accountResult(store, int64(id+2)), "signed in as sid-1") {
			t.Fatal("agent denial was mistaken for an absent native account")
		}
	}
	core.mu.Lock()
	attaches := core.attach
	core.mu.Unlock()
	if attaches != 2 {
		t.Fatal("account commands reused a stale account-check result")
	}
	if _, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"}); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("identity-only account check bypassed normal agent verification: %v", err)
	}
}

func TestAccountLoginPreservesVerifiedOrUnverifiableSession(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(map[bool]string{false: "verified", true: "unavailable"}[unavailable], func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			flow := beginFlow(t, s, store, "alice", 1)
			if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
				t.Fatal("login failed")
			}
			before, _ := store.UserSession(context.Background(), "alice")
			s.mu.Lock()
			client := s.cache["alice"]
			s.mu.Unlock()
			if unavailable {
				core.mu.Lock()
				core.attachStatus = http.StatusServiceUnavailable
				core.mu.Unlock()
			}
			if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
				t.Fatal(err)
			}
			after, _ := store.UserSession(context.Background(), "alice")
			s.mu.Lock()
			preserved := s.cache["alice"] == client
			s.mu.Unlock()
			if after.Revision != before.Revision || after.SessionValue != before.SessionValue || after.State != "ready" || !preserved || len(store.attempts) != 1 || len(store.requests) != 1 {
				t.Fatal("login replaced an existing credential, client or login generation")
			}
			want := "already signed in as sid-1"
			if unavailable {
				want = "could not be verified"
			}
			if !strings.Contains(accountResult(store, 2), want) {
				t.Fatal("account reply did not distinguish verified from unavailable")
			}
		})
	}
}

func TestUnavailableAccountCanStillSignOutAndRequestNewLogin(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
		t.Fatal("login failed")
	}
	core.mu.Lock()
	core.attachStatus = http.StatusServiceUnavailable
	core.mu.Unlock()
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountStatus)); err != nil {
		t.Fatal(err)
	}
	row, _ := store.UserSession(context.Background(), "alice")
	if row.State != "ready" || row.SessionValue == "" || !strings.Contains(accountResult(store, 2), "Last linked account: sid-1") {
		t.Fatal("temporary check failure erased the native account")
	}
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(accountResult(store, 4), "[Sign in") {
		t.Fatal("Core outage prevented a new local invitation")
	}
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.attach != 1 || core.start != 1 {
		t.Fatal("logout or offline login contacted Core")
	}
}

type blockedRestoreBroker struct {
	Broker
	started, release chan struct{}
	once             sync.Once
}

func (b *blockedRestoreBroker) Attach(ctx context.Context, id, subject string) (*agently.BrowserSession, error) {
	b.once.Do(func() { close(b.started) })
	<-b.release // Deliberately model a late result after cancellation.
	return b.Broker.Attach(context.WithoutCancel(ctx), id, subject)
}

func TestLogoutPreemptsLateRestoreWithoutResurrectingItsCredential(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
		t.Fatal("login failed")
	}
	old, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	if _, err := old.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) && !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
		t.Fatalf("logged-out client dispatched work: %v", err)
	}
	// Restore a durable ready row to model a service restart with no jar.
	store.mu.Lock()
	store.sessions["alice"].State, store.sessions["alice"].SessionValue = "ready", "sid-1"
	store.mu.Unlock()
	s = testService(t, store, core)
	block := &blockedRestoreBroker{Broker: s.options.Broker, started: make(chan struct{}), release: make(chan struct{})}
	s.options.Broker = block
	resolved := make(chan error, 1)
	go func() { _, err := s.Resolve(context.Background(), "alice", "sid-1"); resolved <- err }()
	<-block.started
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	close(block.release)
	select {
	case err := <-resolved:
		if !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
			t.Fatalf("late restore became usable after logout: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("old restore never completed")
	}
	s.mu.Lock()
	remaining := len(s.flights)
	s.mu.Unlock()
	if remaining != 0 {
		t.Fatal("superseded flight blocked later account operations")
	}
}

type failedLookupStore struct{ *memoryStore }

func (s failedLookupStore) LoginAttempt(context.Context, authstate.Selector) (*authstate.Attempt, error) {
	return nil, errors.New("synthetic private persistence failure")
}

func TestLoginLookupFailureIsUnavailableAndOffersAnExplicitReset(t *testing.T) {
	s := testService(t, newMemoryStore(), newCoreFixture(t))
	s.options.Store = failedLookupStore{s.options.Store.(*memoryStore)}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, s.base+s.path+"/start?ticket=synthetic", nil))
	if w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "private persistence") || !strings.Contains(w.Body.String(), "!account login") || strings.Contains(w.Body.String(), "!account logout") {
		t.Fatal("storage outage was mistaken for a bad ticket or lacked recovery guidance")
	}
}

type delayedPublicationStore struct {
	*memoryStore
	started, release chan struct{}
}

func (s delayedPublicationStore) FinishLogin(ctx context.Context, id, revision int64, principal, session, name string) error {
	close(s.started)
	<-s.release // Return after a newer logout/login has won durable ownership.
	return s.memoryStore.FinishLogin(ctx, id, revision, principal, session, name)
}

func TestAccountLogoutPreemptsCallbackPublicationWithoutLosingNewLogin(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	gate := delayedPublicationStore{memoryStore: store, started: make(chan struct{}), release: make(chan struct{})}
	s.options.Store = gate
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- flow.callback(t, flow.state, "code-"+flow.state) }()
	<-gate.started
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	close(gate.release)
	select {
	case w := <-result:
		if w.Code == http.StatusOK {
			t.Fatal("old callback reported successful publication after logout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old callback retained publication ownership")
	}
	preview := httptest.NewRecorder()
	s.ServeHTTP(preview, httptest.NewRequest(http.MethodGet, signInURL(t, accountResult(store, 3)), nil))
	if preview.Code != http.StatusOK {
		t.Fatal("old callback erased or failed the newer sign-in attempt")
	}
	s.mu.Lock()
	remaining := len(s.flights)
	s.mu.Unlock()
	if remaining != 0 {
		t.Fatal("old callback left an unfinished publication flight")
	}
}

func TestAccountLogoutDatabaseFailureDoesNotReuseCapturedClient(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
		t.Fatal("login failed")
	}
	old, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
	if err != nil {
		t.Fatal(err)
	}
	store.signOutErr = errors.New("synthetic storage failure")
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogout)); err == nil {
		t.Fatal("failed durable logout was reported as success")
	}
	if _, err := old.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("failed logout republished its captured execution client: %v", err)
	}
	store.signOutErr = nil
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(accountResult(store, 3), "already signed in as sid-1") {
		t.Fatal("a fresh check did not recover the durable winner")
	}
	if _, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"}); err != nil {
		t.Fatalf("account remained stuck after persistence recovered: %v", err)
	}
}

func TestAccountLoginReplacesEveryUnfinishedPhaseWithoutLogout(t *testing.T) {
	for _, state := range []string{"pending", "starting", "redirected", "exchanging"} {
		t.Run(state, func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			row := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "required", Revision: 4}
			store.sessions["alice"] = row
			store.next = 2
			old := &authstate.Attempt{ID: 2, SessionID: 1, JobID: 90, SessionRevision: 4, State: state, ExpiresAt: time.Now().Add(time.Minute), Session: cloneSession(row)}
			store.attempts[old.ID] = old
			job := accountJob(store, 3, "alice", gateway.JobAccountLogin)
			if err := s.Account(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			if old.State != "failed" || row.Revision != 5 || len(store.attempts) != 2 || !strings.HasPrefix(accountResult(store, 3), "[Sign in](") {
				t.Fatal("explicit login did not replace the unfinished attempt")
			}
			result := accountResult(store, 3)
			if err := s.Account(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			if len(store.attempts) != 2 || row.Revision != 5 || accountResult(store, 3) != result {
				t.Fatal("replayed control issued another invitation")
			}
			core.mu.Lock()
			defer core.mu.Unlock()
			if core.start != 0 || core.attach != 0 || core.complete != 0 {
				t.Fatal("replacement contacted Core")
			}
		})
	}
}

func TestAccountStatusReportsCurrentPhaseAndRoundedTimeLeft(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, state, want string
		remaining         time.Duration
	}{
		{"pending", "pending", "Sign-in link pending (01:01 remaining)", time.Minute + time.Nanosecond},
		{"starting", "starting", "in progress (01:00 remaining)", time.Minute},
		{"redirected", "redirected", "in progress (00:01 remaining)", time.Nanosecond},
		{"exchanging", "exchanging", "in progress (10:00 remaining)", LoginLifetime},
		{"expired", "pending", "Use !account login to connect", 0},
		{"failed", "failed", "Use !account login to connect", time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			s.now, store.now = func() time.Time { return now }, func() time.Time { return now }
			row := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "signed_out", Revision: 4}
			store.sessions["alice"] = row
			store.attempts[2] = &authstate.Attempt{ID: 2, SessionID: 1, SessionRevision: 4, State: tc.state, ExpiresAt: now.Add(tc.remaining), Session: cloneSession(row)}
			// A more recent row from a retired generation is not current status.
			store.attempts[3] = &authstate.Attempt{ID: 3, SessionID: 1, SessionRevision: 3, State: "exchanging", ExpiresAt: now.Add(24 * time.Hour), Session: cloneSession(row)}
			if err := s.Account(context.Background(), accountJob(store, 4, "alice", gateway.JobAccountStatus)); err != nil {
				t.Fatal(err)
			}
			text := accountResult(store, 4)
			if !strings.Contains(text, tc.want) || strings.Contains(text, "!account logout") {
				t.Fatalf("unexpected sign-in status: %s", text)
			}
			if row.Revision != 4 || len(store.attempts) != 2 || len(store.requests) != 0 {
				t.Fatal("status renewed or replaced a login attempt")
			}
			core.mu.Lock()
			defer core.mu.Unlock()
			if core.attach != 0 || core.start != 0 {
				t.Fatal("nonready status contacted Core")
			}
		})
	}
}

type readyBeforeIssuanceStore struct {
	*memoryStore
	winner       *authstate.Session
	beforeReturn func()
}

func (m readyBeforeIssuanceStore) RequireUserAuth(ctx context.Context, req authstate.RequireRequest) (*authstate.RequireResult, error) {
	m.mu.Lock()
	m.sessions[req.SlackUserID] = cloneSession(m.winner)
	m.mu.Unlock()
	result, err := m.memoryStore.RequireUserAuth(ctx, req)
	if m.beforeReturn != nil {
		m.beforeReturn()
	}
	return result, err
}

func TestAccountLoginAdoptsReadyWinnerWithoutRetiringPublishedClient(t *testing.T) {
	for _, publish := range []bool{false, true} {
		t.Run(map[bool]string{false: "obsolete_failure", true: "newer_positive_client"}[publish], func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			before := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "required", Revision: 4}
			winner := cloneSession(before)
			winner.State, winner.PrincipalID, winner.SessionValue, winner.Revision = "ready", "new-subject", "new-native", 5
			store.sessions["alice"] = before
			s.cache["alice"] = &cachedSession{row: cloneSession(before), err: gateway.ErrUserAuthenticationRequired, retryAfter: time.Now().Add(time.Hour)}
			positive := &cachedSession{row: cloneSession(winner), native: &agently.BrowserSession{}}
			gate := readyBeforeIssuanceStore{memoryStore: store, winner: winner}
			if publish {
				gate.beforeReturn = func() {
					s.mu.Lock()
					s.cache["alice"] = positive
					s.mu.Unlock()
				}
			}
			s.options.Store = gate
			if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
				t.Fatal(err)
			}
			row, _ := store.UserSession(context.Background(), "alice")
			if row.Revision != winner.Revision || row.SessionValue != winner.SessionValue || len(store.attempts) != 0 || !strings.Contains(accountResult(store, 2), "already signed in as new-subject") {
				t.Fatal("late login issuance replaced the ready callback winner")
			}
			s.mu.Lock()
			cached := s.cache["alice"]
			s.mu.Unlock()
			if publish && cached != positive || !publish && cached != nil {
				t.Fatal("issuance retained an obsolete failure or retired the ready client")
			}
		})
	}
}

type readyBeforeInvalidationStore struct{ *memoryStore }

func (m readyBeforeInvalidationStore) MarkSessionRequired(ctx context.Context, id, revision int64) error {
	m.mu.Lock()
	row := m.sessions["alice"]
	row.State, row.SessionValue, row.PrincipalID, row.Revision = "ready", "new-native", "new-subject", revision+1
	m.mu.Unlock()
	return m.memoryStore.MarkSessionRequired(ctx, id, revision)
}

func TestAccountInvalidationDoesNotMarkNewerReadyWinnerRequired(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
		t.Fatal("login failed")
	}
	core.mu.Lock()
	core.attachStatus = http.StatusUnauthorized
	core.mu.Unlock()
	s.options.Store = readyBeforeInvalidationStore{store}
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	row, _ := store.UserSession(context.Background(), "alice")
	if row.State != "ready" || row.SessionValue != "new-native" || len(store.attempts) != 1 || !strings.Contains(accountResult(store, 2), "could not be verified") {
		t.Fatal("failed old-session check erased a newer ready winner")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cached := s.cache["alice"]
	if cached == nil || !errors.Is(cached.err, gateway.ErrUserAuthenticationUnavailable) || cached.row.SessionValue != "new-native" || !cached.retryAfter.IsZero() {
		t.Fatal("ready winner was cached as requiring login or blocked by a cooldown")
	}
}
