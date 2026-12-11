package userauth

import (
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type conversation040Transport func(*http.Request) (*http.Response, error)

func (f conversation040Transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestConversationURL040ProductionUserServiceNeedsNoLoginOrSession(t *testing.T) {
	var calls atomic.Int32
	broker, err := agently.NewBrowserBroker("https://backend.example.test/prefix///", "steward", &http.Client{Transport: conversation040Transport(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		t.Error("pure conversation link reached the IdP or backend")
		return nil, gateway.ErrBackendUnavailable
	})})
	if err != nil {
		t.Fatal(err)
	}
	store := newMemoryStore()
	service, err := New(Options{IntegrationName: "steward", IntegrationID: 7, PublicURL: "https://gateway.example.test", Store: store, Broker: broker})
	if err != nil {
		t.Fatal(err)
	}
	provider := gateway.ConversationURLProvider(service)
	for _, id := range []string{"conversation", "example /?#🙂"} {
		want := "https://backend.example.test/prefix/conversation/" + url.PathEscape(id)
		if got := provider.ConversationURL(id); got != want {
			t.Fatalf("production per-user provider lost the canonical backend link: %q", got)
		}
	}
	if provider.ConversationURL("") != "" || calls.Load() != 0 || store.reads != 0 || len(store.attempts) != 0 || len(service.cache) != 0 {
		t.Fatal("browser link construction depended on authentication state")
	}
}
