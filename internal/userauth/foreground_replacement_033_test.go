package userauth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func foregroundNotice033(t *testing.T, s *Service, store *memoryStore, id int64) string {
	t.Helper()
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: id, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.promptResults[id]
}

func TestForegroundQuestionReplacesEveryUnfinishedPhaseBeforeExpiry(t *testing.T) {
	for _, phase := range []string{"pending", "starting", "redirected", "exchanging"} {
		t.Run(phase, func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			now := time.Now().UTC()
			s.now, store.now = func() time.Time { return now }, func() time.Time { return now }
			row := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "required", Revision: 4}
			store.sessions["alice"], store.next = row, 2
			old := &authstate.Attempt{ID: 2, SessionID: 1, JobID: 90, SessionRevision: 4, TicketHash: tokenHash("old-ticket"), State: phase, ExpiresAt: now.Add(LoginLifetime), Session: cloneSession(row)}
			store.attempts[old.ID] = old
			s.cache["alice"] = &cachedSession{row: cloneSession(row), err: gateway.ErrUserAuthenticationRequired, retryAfter: now.Add(time.Hour)}
			first := foregroundNotice033(t, s, store, 3)
			second := foregroundNotice033(t, s, store, 4)
			if old.State != "failed" || row.Revision != 6 || len(store.attempts) != 3 || first == second {
				t.Fatal("distinct questions did not supersede the previous login generation")
			}
			if !strings.HasPrefix(second, "Your question was not submitted. [Sign in](") || !strings.HasSuffix(second, ", then send it again.") {
				t.Fatal("fresh link lost its concise sign-in or resubmission guidance")
			}
			for _, notice := range []string{first, second} {
				w := httptest.NewRecorder()
				s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, signInURL(t, notice), nil))
				want := http.StatusBadRequest
				if notice == second {
					want = http.StatusOK
				}
				if w.Code != want {
					t.Fatalf("link status=%d want=%d", w.Code, want)
				}
			}
			// Reprocessing the same durable question does not issue again.
			if replay := foregroundNotice033(t, s, store, 4); replay != second || row.Revision != 6 || len(store.attempts) != 3 {
				t.Fatal("terminal question replay invalidated the latest link")
			}
			s.mu.Lock()
			cached := s.cache["alice"]
			s.mu.Unlock()
			if cached != nil {
				t.Fatal("new generation retained an obsolete negative cache entry")
			}
			core.mu.Lock()
			defer core.mu.Unlock()
			if core.start != 0 || core.attach != 0 || core.complete != 0 {
				t.Fatal("foreground invitation contacted Core")
			}
		})
	}
}

func TestForegroundQuestionAfterLogoutCanCompleteLogin(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	first := beginFlow(t, s, store, "alice", 1)
	if first.callback(t, first.state, "code-"+first.state).Code != http.StatusOK {
		t.Fatal("initial login failed")
	}
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	signedOut, _ := store.UserSession(context.Background(), "alice")
	notice := foregroundNotice033(t, s, store, 3)
	current, _ := store.UserSession(context.Background(), "alice")
	if current.Revision <= signedOut.Revision || !strings.Contains(notice, "[Sign in") {
		t.Fatal("ordinary question after logout did not issue a fresh invitation")
	}
	fresh := openFlow(t, s, signInURL(t, notice))
	if fresh.callback(t, fresh.state, "code-"+fresh.state).Code != http.StatusOK {
		t.Fatal("ordinary question's invitation could not connect the account")
	}
	if principal, err := s.Resolve(context.Background(), "alice", "sid-2"); err != nil || principal != "sid-2" {
		t.Fatalf("reconnected account unavailable: %s %v", principal, err)
	}
}

func TestForegroundReadyWinnerDoesNotIssueAnotherLink(t *testing.T) {
	for _, positive := range []bool{false, true} {
		t.Run(map[bool]string{false: "old_failure", true: "published_client"}[positive], func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			before := &authstate.Session{ID: 1, IntegrationID: 7, SlackUserID: "alice", State: "required", Revision: 4}
			winner := cloneSession(before)
			winner.State, winner.PrincipalID, winner.SessionValue, winner.Revision = "ready", "winner", "native-winner", 5
			store.sessions["alice"] = before
			s.cache["alice"] = &cachedSession{row: cloneSession(before), err: gateway.ErrUserAuthenticationRequired, retryAfter: time.Now().Add(time.Hour)}
			published := &cachedSession{row: cloneSession(winner), native: &agently.BrowserSession{}}
			gate := readyBeforeIssuanceStore{memoryStore: store, winner: winner}
			if positive {
				gate.beforeReturn = func() {
					s.mu.Lock()
					s.cache["alice"] = published
					s.mu.Unlock()
				}
			}
			s.options.Store = gate
			text := foregroundNotice033(t, s, store, 2)
			if text != "Sign-in has completed. Your question was not submitted. Send it again." || len(store.attempts) != 0 || store.promptReasons[2] != "authentication_completed" {
				t.Fatal("ready callback winner issued a redundant login invitation")
			}
			s.mu.Lock()
			cached := s.cache["alice"]
			s.mu.Unlock()
			if positive && cached != published || !positive && cached != nil {
				t.Fatal("ready winner replaced its client or retained an obsolete failure")
			}
		})
	}
}

func TestSubmittedAuthenticationChecksRemainPassive(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	notice := foregroundNotice033(t, s, store, 1)
	before, _ := store.UserSession(context.Background(), "alice")
	store.submittedJobs[2] = true
	job := &gateway.GatewayJob{ID: 2, Message: gateway.Message{AuthorID: "alice"}, BackendSubmissionStartedAt: time.Now()}
	if err := s.RequireLogin(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	row, _ := store.UserSession(context.Background(), "alice")
	if row.Revision != before.Revision || len(store.attempts) != 1 {
		t.Fatal("background observation superseded the user's foreground link")
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, signInURL(t, notice), nil))
	if w.Code != http.StatusOK {
		t.Fatal("background check invalidated the foreground link")
	}
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	before, _ = store.UserSession(context.Background(), "alice")
	if err := s.RequireLogin(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	row, _ = store.UserSession(context.Background(), "alice")
	if row.Revision != before.Revision || row.State != "signed_out" || len(store.attempts) != 1 || strings.Contains(store.promptResults[2], "[Sign in") {
		t.Fatal("background observation bypassed deliberate logout")
	}
}

func TestForegroundUnavailablePreservesTheLinkedSession(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	first := beginFlow(t, s, store, "alice", 1)
	if first.callback(t, first.state, "code-"+first.state).Code != http.StatusOK {
		t.Fatal("initial login failed")
	}
	before, _ := store.UserSession(context.Background(), "alice")
	core.mu.Lock()
	core.attachStatus = http.StatusServiceUnavailable
	core.mu.Unlock()
	s = testService(t, store, core)
	if _, err := s.Resolve(context.Background(), "alice", ""); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("unavailable backend was not distinguished from missing login: %v", err)
	}
	if err := s.Unavailable(context.Background(), &gateway.GatewayJob{ID: 2, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
		t.Fatal(err)
	}
	after, _ := store.UserSession(context.Background(), "alice")
	if after.Revision != before.Revision || after.SessionValue != before.SessionValue || after.State != "ready" || len(store.attempts) != 1 || len(store.requests) != 2 || store.requests[1].TicketHash != "" || strings.Contains(store.promptResults[2], "[Sign in") {
		t.Fatal("temporary availability failure replaced the linked session or requested login")
	}
}

func TestForegroundQuestionInvalidatesOldExchangeAndPublication(t *testing.T) {
	for _, publication := range []bool{false, true} {
		t.Run(map[bool]string{false: "exchange", true: "publication"}[publication], func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			s := testService(t, store, core)
			old := beginFlow(t, s, store, "alice", 1)
			started, release := make(chan struct{}), make(chan struct{})
			if publication {
				s.options.Store = delayedPublicationStore{memoryStore: store, started: started, release: release}
			} else {
				s.options.Broker = &delayedComplete032{Broker: s.options.Broker, started: started, release: release}
			}
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			result := make(chan *httptest.ResponseRecorder, 1)
			go func() { result <- old.callback(t, old.state, "code-"+old.state) }()
			awaitOld := func() {
				t.Helper()
				select {
				case response := <-result:
					if response.Code != http.StatusBadRequest {
						t.Fatalf("old callback status=%d", response.Code)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("old callback retained its flight")
				}
			}
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("old sign-in did not reach the selected phase")
			}
			notice := foregroundNotice033(t, s, store, 2)
			if publication {
				close(release)
				awaitOld()
				s.options.Store = store
			}
			fresh := openFlow(t, s, signInURL(t, notice))
			if response := fresh.callback(t, fresh.state, "code-"+fresh.state); response.Code != http.StatusOK {
				t.Fatalf("new foreground generation could not finish: %d", response.Code)
			}
			client, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-2"})
			if err != nil {
				t.Fatal(err)
			}
			if !publication {
				close(release)
				awaitOld()
			}
			if _, err := client.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); err != nil {
				t.Fatalf("old result retired the newest execution client: %v", err)
			}
			s.mu.Lock()
			flights := len(s.flights)
			s.mu.Unlock()
			if flights != 0 {
				t.Fatal("superseded callback retained publication ownership")
			}
		})
	}
}
