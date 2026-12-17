package gateway_test

import (
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestConversationTitleIsSeededOnceAcrossRestart(t *testing.T) {
	s, reopen := database(t)
	backend := &fakeAgently{}
	w := gateway.Worker{Store: s, Policy: policy(), Clients: backend, AgentID: "example-agent"}
	first := storetest.Message("title-first", "1.000001", "alice")
	first.Text = "Sprawdź\n" + strings.Repeat("ą🙂", 110)
	accept(t, s, first)
	work(t, w)
	want := gateway.CreateConversationInput{AgentID: "example-agent", Title: "Sprawdź " + string([]rune(strings.Repeat("ą🙂", 110))[:191]) + "…"}
	if len(backend.creationInputs) != 1 || backend.creationInputs[0] != want {
		t.Fatalf("creation inputs: %+v, want %+v", backend.creationInputs, want)
	}
	_, calls := backend.snapshot()
	if len(calls) != 1 || calls[0].Query.Text != first.Text {
		t.Fatal("title normalization changed the full query")
	}

	// A fresh worker and reopened durable store reuse the existing conversation.
	s = reopen()
	w = gateway.Worker{Store: s, Policy: policy(), Clients: backend, AgentID: "example-agent"}
	followup := storetest.Message("title-followup", first.RootTS, "alice")
	followup.Text = "A different question must not rename this conversation"
	accept(t, s, followup)
	work(t, w)
	_, calls = backend.snapshot()
	if len(backend.creationInputs) != 1 || len(calls) != 2 || calls[0].Query.ConversationID != calls[1].Query.ConversationID {
		t.Fatal("restart or followup recreated the conversation")
	}

	other := storetest.Message("title-new-thread", "2.000001", "alice")
	other.Text = "Another conversation"
	accept(t, s, other)
	work(t, w)
	if len(backend.creationInputs) != 2 || backend.creationInputs[1].Title != other.Text {
		t.Fatalf("new thread did not receive its own title: %+v", backend.creationInputs)
	}
}
