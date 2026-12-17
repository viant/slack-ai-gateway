package userauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type delayedComplete032 struct {
	Broker
	first            atomic.Bool
	started, release chan struct{}
}

func (b *delayedComplete032) Complete(ctx context.Context, code, state string) (*agently.BrowserSession, error) {
	result, err := b.Broker.Complete(ctx, code, state)
	if b.first.CompareAndSwap(false, true) {
		close(b.started)
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return result, err
}

func TestAccountReplacementWhileOldExchangeReturnsPreservesNewClient(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	old := beginFlow(t, s, store, "alice", 1)
	gate := &delayedComplete032{Broker: s.options.Broker, started: make(chan struct{}), release: make(chan struct{})}
	s.options.Broker = gate
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- old.callback(t, old.state, "code-"+old.state) }()
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("old exchange did not start")
	}
	defer func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
	}()
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	fresh := openFlow(t, s, signInURL(t, accountResult(store, 2)))
	if response := fresh.callback(t, fresh.state, "code-"+fresh.state); response.Code != http.StatusOK {
		t.Fatalf("replacement login failed while old exchange was delayed: %d", response.Code)
	}
	winner, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-2"})
	if err != nil {
		t.Fatal(err)
	}
	close(gate.release)
	select {
	case response := <-result:
		if response.Code != http.StatusBadRequest {
			t.Fatalf("old exchange was not rejected: %d", response.Code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old exchange retained ownership")
	}
	if _, err := winner.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); err != nil {
		t.Fatalf("late old exchange retired the newer execution client: %v", err)
	}
	row, err := store.UserSession(context.Background(), "alice")
	if err != nil || row.PrincipalID != "sid-2" || row.State != "ready" {
		t.Fatal("late old exchange replaced the connected account")
	}
}

func TestAccountReplacementWhileOldPublicationIsPendingDoesNotGetStuck(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	s := testService(t, store, core)
	old := beginFlow(t, s, store, "alice", 1)
	gate := delayedPublicationStore{memoryStore: store, started: make(chan struct{}), release: make(chan struct{})}
	s.options.Store = gate
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- old.callback(t, old.state, "code-"+old.state) }()
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("old publication did not start")
	}
	defer func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
	}()
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	close(gate.release)
	select {
	case response := <-result:
		if response.Code != http.StatusBadRequest {
			t.Fatalf("old publication was not rejected: %d", response.Code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old publication retained its flight")
	}
	// The old callback has returned and no longer reads the wrapped store.
	s.options.Store = store
	fresh := openFlow(t, s, signInURL(t, accountResult(store, 2)))
	if response := fresh.callback(t, fresh.state, "code-"+fresh.state); response.Code != http.StatusOK {
		t.Fatalf("old publication left the new invitation unusable: %d", response.Code)
	}
	if principal, err := s.Resolve(context.Background(), "alice", "sid-2"); err != nil || principal != "sid-2" {
		t.Fatalf("replacement account remained unavailable: %s %v", principal, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.flights) != 0 {
		t.Fatal("replacement left an unfinished publication")
	}
}
