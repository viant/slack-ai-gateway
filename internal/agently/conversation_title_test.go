package agently

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestCreateConversationIncludesOptionalTitleInSinglePOST(t *testing.T) {
	for _, title := range []string{"", "Sprawdź zamówienie 🙂"} {
		t.Run(title, func(t *testing.T) {
			calls := 0
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.Method != http.MethodPost || r.URL.Path != "/v1/conversations" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				var body map[string]string
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				_, hasTitle := body["title"]
				wantFields := 1
				if title != "" {
					wantFields++
				}
				if body["agentId"] != "example-agent" || body["title"] != title || hasTitle != (title != "") || len(body) != wantFields {
					t.Errorf("unexpected creation body: %+v", body)
				}
				fmt.Fprint(w, `{"id":"example-conversation"}`)
			})
			id, err := client.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "example-agent", Title: title})
			if err != nil || id != "example-conversation" || calls != 1 {
				t.Fatalf("creation: id=%q calls=%d err=%v", id, calls, err)
			}
		})
	}
}

func TestManagedSessionForwardsConversationTitle(t *testing.T) {
	f := newLoginFixture(t)
	f.expectedCreationTitle = "First managed question"
	m := testManager(t, f, nil)
	waitBackend(t, m, gateway.BackendReady)
	id, err := managerClient(t, m).CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward", Title: f.expectedCreationTitle})
	if err != nil || id != "c" || f.count("/v1/conversations") != 1 {
		t.Fatalf("managed creation: id=%q err=%v", id, err)
	}
}
