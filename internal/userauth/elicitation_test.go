package userauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestUserElicitationFencesLogoutAndReplacement(t *testing.T) {
	for _, operation := range []string{"read", "resolve"} {
		for _, phase := range []string{"ready", "logout_before", "logout_preflight", "logout_during", "replacement_before", "replacement_during"} {
			t.Run(operation+"/"+phase, func(t *testing.T) {
				store, core := newMemoryStore(), newCoreFixture(t)
				service := testService(t, store, core)
				reset := func(reconnect bool) {
					if err := service.Account(t.Context(), accountJob(store, 99, "alice", gateway.JobAccountLogout)); err != nil {
						t.Error(err)
					}
					if reconnect {
						flow := beginFlow(t, service, store, "alice", 2)
						if response := flow.callback(t, flow.state, "code-"+flow.state); response.Code != http.StatusOK {
							t.Errorf("replacement login failed: %d", response.Code)
						}
					}
				}
				var calls atomic.Int32
				base := core.server.Config.Handler
				core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/v1/conversations/c":
						if phase == "logout_preflight" {
							reset(false)
						}
						cookie, _ := r.Cookie("native_session")
						if cookie == nil {
							t.Error("conversation preflight lost native session")
							w.WriteHeader(http.StatusUnauthorized)
							return
						}
						fmt.Fprintf(w, `{"id":"c","createdByUserId":%q,"agentId":"steward"}`, cookie.Value)
						return
					case "/v1/elicitations", "/v1/elicitations/c/ask/resolve":
						calls.Add(1)
						cookie, err := r.Cookie("native_session")
						if err != nil || cookie.Value != "sid-1" || r.Header.Get("Authorization") != "" {
							t.Error("elicitation operation used another account or credential transport")
						}
						if operation == "read" && (r.Method != http.MethodGet || r.URL.Query().Get("conversationId") != "c") || operation == "resolve" && (r.Method != http.MethodPost || r.Header.Get("Origin") != core.server.URL) {
							t.Error("elicitation operation bypassed native request scope/origin")
						}
						if phase == "logout_during" || phase == "replacement_during" {
							reset(phase == "replacement_during")
						}
						if operation == "read" {
							fmt.Fprint(w, `{"rows":[{"conversationId":"c","elicitationId":"ask","status":"pending","elicitation":{"message":"Choose","requestedSchema":{"type":"object","properties":{"enabled":{"type":"boolean"}}}}}]}`)
						} else {
							var body struct {
								Action  string         `json:"action"`
								Payload map[string]any `json:"payload"`
							}
							if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Action != "accept" || body.Payload["enabled"] != false {
								t.Error("elicitation response changed its native payload")
							}
							fmt.Fprint(w, `{"status":"ok"}`)
						}
						return
					case "/v1/ag-ui/run":
						t.Error("elicitation response dispatched a new prompt")
					}
					base.ServeHTTP(w, r)
				})
				flow := beginFlow(t, service, store, "alice", 1)
				if response := flow.callback(t, flow.state, "code-"+flow.state); response.Code != http.StatusOK {
					t.Fatalf("fixture login failed: %d", response.Code)
				}
				client, err := service.ForIdentity(t.Context(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
				if err != nil {
					t.Fatal(err)
				}
				if phase == "logout_before" || phase == "replacement_before" {
					reset(phase == "replacement_before")
				}
				elicitor, ok := client.(gateway.ElicitationClient)
				if !ok {
					t.Fatal("user client lost native elicitation capability")
				}
				var requests []gateway.Elicitation
				if operation == "read" {
					requests, err = elicitor.ListPendingElicitations(t.Context(), "c")
				} else {
					err = elicitor.ResolveElicitation(t.Context(), "c", "ask", json.RawMessage(`{"enabled":false}`))
				}
				if phase == "ready" {
					if err != nil || calls.Load() != 1 || operation == "read" && (len(requests) != 1 || requests[0].ID != "ask") {
						t.Fatalf("current session could not use native elicitation: calls=%d requests=%+v err=%v", calls.Load(), requests, err)
					}
					return
				}
				if !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) && !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
					t.Fatalf("stale session published a form or resolution success: %v", err)
				}
				if len(requests) != 0 {
					t.Fatal("form from a retired session generation was returned")
				}
				wantCalls := int32(0)
				if strings.HasSuffix(phase, "_during") {
					wantCalls = 1
				}
				if calls.Load() != wantCalls {
					t.Fatalf("stale request was dispatched or repeated: calls=%d want=%d", calls.Load(), wantCalls)
				}
				if strings.HasPrefix(phase, "replacement") {
					if principal, err := service.Resolve(t.Context(), "alice", "sid-2"); err != nil || principal != "sid-2" {
						t.Fatal("old elicitation completion invalidated the replacement session")
					}
				}
			})
		}
	}
}

func TestUserElicitationNativeErrorsKeepCorrectSessionDisposition(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   error
	}{
		{400, gateway.ErrElicitationInvalid}, {422, gateway.ErrElicitationInvalid},
		{404, gateway.ErrElicitationResolved}, {409, gateway.ErrElicitationResolved},
		{401, gateway.ErrUserAuthenticationRequired}, {403, gateway.ErrDenied}, {503, gateway.ErrUserAuthenticationUnavailable},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			service := testService(t, store, core)
			var posts atomic.Int32
			base := core.server.Config.Handler
			core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/conversations/c":
					fmt.Fprint(w, `{"id":"c","createdByUserId":"sid-1","agentId":"steward"}`)
					return
				case "/v1/elicitations/c/ask/resolve":
					posts.Add(1)
					w.WriteHeader(tc.status)
					fmt.Fprint(w, "private-native-answer-canary")
					return
				case "/v1/ag-ui/run":
					t.Error("failed resolution dispatched a prompt")
				}
				base.ServeHTTP(w, r)
			})
			flow := beginFlow(t, service, store, "alice", 1)
			if response := flow.callback(t, flow.state, "code-"+flow.state); response.Code != http.StatusOK {
				t.Fatal("fixture login failed")
			}
			client, err := service.ForIdentity(t.Context(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
			if err != nil {
				t.Fatal(err)
			}
			guarded := client.(*userClient)
			entry := guarded.entry
			err = guarded.ResolveElicitation(t.Context(), "c", "ask", json.RawMessage(`{"color":"blue"}`))
			if !errors.Is(err, tc.want) || posts.Load() != 1 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "canary") {
				t.Fatalf("wrong resolution error/session classification: posts=%d err=%v", posts.Load(), err)
			}
			service.mu.Lock()
			current := service.cache["alice"]
			service.mu.Unlock()
			store.mu.Lock()
			marks, state := store.marks, store.sessions["alice"].State
			store.mu.Unlock()
			if tc.status == 401 {
				if marks != 1 || state != "required" || current == entry || !errors.Is(current.err, gateway.ErrUserAuthenticationRequired) {
					t.Fatal("native 401 did not require a new user sign-in")
				}
				if err := guarded.ResolveElicitation(t.Context(), "c", "ask", json.RawMessage(`{"color":"blue"}`)); err == nil || posts.Load() != 1 {
					t.Fatal("retired 401 client repeated the POST")
				}
			} else {
				if marks != 0 || state != "ready" {
					t.Fatal("local elicitation failure marked the account as requiring login")
				}
				if tc.status < 500 && (current != entry || current.err != nil) {
					t.Fatal("resolved, invalid or forbidden form poisoned a working session")
				}
			}
		})
	}
}

func TestUserElicitationKeepsSlackCredentialNamespacesForSamePrincipal(t *testing.T) {
	store, core := newMemoryStore(), newCoreFixture(t)
	core.sharedSubject = true
	service := testService(t, store, core)
	var mu sync.Mutex
	var sessions []string
	base := core.server.Config.Handler
	core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/conversations/c":
			fmt.Fprint(w, `{"id":"c","createdByUserId":"same-backend-user","agentId":"steward"}`)
			return
		case "/v1/elicitations", "/v1/elicitations/c/ask/resolve":
			cookie, err := r.Cookie("native_session")
			if err != nil {
				t.Error("native user cookie missing")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			sessions = append(sessions, cookie.Value)
			mu.Unlock()
			if cookie.Value == "sid-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.Method == http.MethodGet {
				fmt.Fprint(w, `{"rows":[{"conversationId":"c","elicitationId":"ask","status":"pending"}]}`)
			} else {
				fmt.Fprint(w, `{"status":"ok"}`)
			}
			return
		}
		base.ServeHTTP(w, r)
	})
	clients := make(map[string]gateway.ElicitationClient)
	for i, user := range []string{"alice", "bob"} {
		flow := beginFlow(t, service, store, user, int64(i+1))
		if response := flow.callback(t, flow.state, "code-"+flow.state); response.Code != http.StatusOK {
			t.Fatal("fixture login failed")
		}
		client, err := service.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: user, PrincipalID: "same-backend-user"})
		if err != nil {
			t.Fatal(err)
		}
		clients[user] = client.(gateway.ElicitationClient)
	}
	if err := clients["alice"].ResolveElicitation(t.Context(), "c", "ask", json.RawMessage(`{"color":"blue"}`)); !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
		t.Fatal("first user's expired session was not isolated")
	}
	if requests, err := clients["bob"].ListPendingElicitations(t.Context(), "c"); err != nil || len(requests) != 1 {
		t.Fatalf("first user's failure affected another Slack user's pending form: %+v %v", requests, err)
	}
	if err := clients["bob"].ResolveElicitation(t.Context(), "c", "ask", json.RawMessage(`{"color":"green"}`)); err != nil {
		t.Fatalf("first user's failure affected another Slack user's response: %v", err)
	}
	mu.Lock()
	gotSessions := fmt.Sprint(sessions)
	mu.Unlock()
	if gotSessions != "[sid-1 sid-2 sid-2]" {
		t.Fatalf("elicitation credentials crossed Slack namespaces: %s", gotSessions)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.marks != 1 || store.sessions["alice"].State != "required" || store.sessions["bob"].State != "ready" {
		t.Fatal("native 401 changed more than its original user's session")
	}
}
