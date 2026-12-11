package agently

import (
	"context"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type conversation040Transport func(*http.Request) (*http.Response, error)

func (f conversation040Transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestConversationURL040FactoryManagerAndBrokerDoNotAuthenticate(t *testing.T) {
	var tokens, httpCalls, logins atomic.Int32
	client := &http.Client{Transport: conversation040Transport(func(*http.Request) (*http.Response, error) {
		httpCalls.Add(1)
		t.Error("browser link construction performed HTTP")
		return nil, gateway.ErrBackendUnavailable
	})}
	factory, err := NewFactory("https://example.test/prefix///", client, tokenFunc(func(context.Context, string) (string, error) {
		tokens.Add(1)
		return "", gateway.ErrBackendAuth
	}))
	if err != nil {
		t.Fatal(err)
	}
	manager := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
		logins.Add(1)
		return nil, gateway.ErrBackendAuth
	}, nil, nil)
	if manager.ConversationURL("conversation") != "" {
		t.Fatal("unavailable factory invented a browser link")
	}
	if !manager.ready(factory) {
		t.Fatal("could not install the native factory")
	}
	manager.mu.Lock()
	manager.state = gateway.BackendBlocked
	manager.mu.Unlock()
	broker, err := NewBrowserBroker("https://example.test/prefix///", "agent", client)
	if err != nil {
		t.Fatal(err)
	}
	for _, provider := range []gateway.ConversationURLProvider{factory, manager, broker} {
		for _, id := range []string{"conversation", "example /?#🙂"} {
			want := "https://example.test/prefix/conversation/" + url.PathEscape(id)
			if got := provider.ConversationURL(id); got != want {
				t.Fatalf("%T changed canonical URL: got=%q want=%q", provider, got, want)
			}
		}
		if provider.ConversationURL("") != "" {
			t.Fatalf("%T invented a missing conversation link", provider)
		}
	}
	if tokens.Load() != 0 || httpCalls.Load() != 0 || logins.Load() != 0 {
		t.Fatal("pure browser links consulted authentication or HTTP")
	}
}
