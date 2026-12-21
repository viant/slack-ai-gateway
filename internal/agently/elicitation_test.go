package agently

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/agently-core/sdk"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestNativeElicitationProjectionAndResolution(t *testing.T) {
	const id = "ask / follow-up"
	const deadline = "2026-12-08T12:30:45.123Z"
	var lists, resolutions atomic.Int32
	client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
		if cookie, err := r.Cookie("native_session"); err != nil || cookie.Value != "synthetic-session" || r.Header.Get("Authorization") != "" {
			t.Error("elicitation lost its native session")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /prefix/v1/api/auth/me":
			fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
		case "GET /prefix/v1/conversations/conversation":
			fmt.Fprint(w, `{"id":"conversation","createdByUserId":"backend-user","agentId":"agent"}`)
		case "GET /prefix/v1/conversations/conversation/transcript":
			fmt.Fprintf(w, `{"conversation":{"conversationId":"conversation","turns":[{"turnId":"native-turn","status":"completed","elicitation":{"elicitationId":%q,"status":"pending","mode":"form","message":"Choose","deadline":%q,"requestedSchema":{"type":"object","properties":{"color":{"type":"string"}}}}}]}}`, id, deadline)
		case "GET /prefix/v1/elicitations":
			lists.Add(1)
			if r.URL.Query().Get("conversationId") != "conversation" {
				t.Error("pending read lost conversation scope")
			}
			fmt.Fprintf(w, `{"rows":[{"conversationId":"conversation","elicitationId":%q,"status":"pending","content":"legacy content","elicitation":{"message":"Choose","mode":"form","deadline":%q,"requestedSchema":{"type":"object","properties":{"color":{"type":"string"}}}}}]}`, id, deadline)
		case "POST /prefix/v1/elicitations/conversation/" + id + "/resolve":
			resolutions.Add(1)
			if r.URL.EscapedPath() != "/prefix/v1/elicitations/conversation/"+url.PathEscape(id)+"/resolve" || r.Header.Get("Origin") != "https://"+r.Host {
				t.Error("native resolution changed opaque identity or mutation origin")
			}
			var body struct {
				Action  string         `json:"action"`
				Payload map[string]any `json:"payload"`
			}
			storetest.Must(t, json.NewDecoder(r.Body).Decode(&body))
			if body.Action != "accept" || !reflect.DeepEqual(body.Payload, map[string]any{"color": "blue", "enabled": false, "count": float64(0)}) {
				t.Error("resolution changed field names, false or zero")
			}
			fmt.Fprint(w, `{"status":"ok"}`)
		default:
			t.Errorf("unexpected native elicitation endpoint: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	turn, err := client.readNativeTurn(t.Context(), "conversation", "logical-request", "native-turn")
	storetest.Must(t, err)
	if turn.ID != "logical-request" || turn.State != "waiting_for_user" || turn.Elicitation == nil || turn.Elicitation.ID != id || turn.Elicitation.Message != "Choose" || turn.Elicitation.Mode != "form" {
		t.Fatalf("native pending form lost owning turn identity: %+v", turn)
	}
	if turn.Elicitation.Deadline == nil || turn.Elicitation.Deadline.Format(time.RFC3339Nano) != deadline || !strings.HasSuffix(turn.Elicitation.ConversationURL, "/prefix/conversation/conversation") {
		t.Fatal("native pending form lost browser URL or display deadline")
	}
	pending, err := client.ListPendingElicitations(t.Context(), "conversation")
	storetest.Must(t, err)
	if len(pending) != 1 || lists.Load() != 1 {
		t.Fatalf("pending API and canonical turn disagree: %+v %+v", pending, turn.Elicitation)
	}
	var pendingSchema, turnSchema any
	storetest.Must(t, json.Unmarshal(pending[0].Schema, &pendingSchema))
	storetest.Must(t, json.Unmarshal(turn.Elicitation.Schema, &turnSchema))
	fromList, fromTurn := pending[0], *turn.Elicitation
	fromList.Schema, fromTurn.Schema = nil, nil
	if !reflect.DeepEqual(pendingSchema, turnSchema) || !reflect.DeepEqual(fromList, fromTurn) {
		t.Fatalf("pending API changed schema or request metadata: %+v %+v", pending, turn.Elicitation)
	}
	storetest.Must(t, client.ResolveElicitation(t.Context(), "conversation", id, json.RawMessage(`{"color":"blue","enabled":false,"count":0}`)))
	if resolutions.Load() != 1 {
		t.Fatal("adapter repeated native resolution")
	}
}

func TestNativeElicitationAcceptedAnswerPreservesLaggingWaitingTurn(t *testing.T) {
	for _, status := range []string{"accepted", "declined", "canceled", "failed"} {
		t.Run(status, func(t *testing.T) {
			client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/prefix/v1/conversations/conversation/transcript" {
					t.Error("observing continuation submitted a mutation")
				}
				fmt.Fprintf(w, `{"conversation":{"conversationId":"conversation","turns":[{"turnId":"original-turn","status":"waiting_for_user","elicitation":{"elicitationId":"original-form","status":%q,"message":"Choose"}}]}}`, status)
			})
			turn, err := client.readNativeTurn(t.Context(), "conversation", "original-request", "original-turn")
			if err != nil || turn.State != "waiting_for_user" || turn.ID != "original-request" || turn.Elicitation == nil || turn.Elicitation.ID != "original-form" || turn.Elicitation.Status != status {
				t.Fatalf("resolved request was lost before its owning turn resumed: %+v %v", turn, err)
			}
		})
	}
}

func TestNativeElicitationResolutionFailuresAreTypedRedactedAndSingleAttempt(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   error
	}{
		{400, gateway.ErrElicitationInvalid}, {422, gateway.ErrElicitationInvalid},
		{404, gateway.ErrElicitationResolved}, {409, gateway.ErrElicitationResolved},
		{401, nil}, {403, nil}, {503, nil}, {302, nil},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			var posts atomic.Int32
			client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.Method + " " + r.URL.Path {
				case "GET /prefix/v1/api/auth/me":
					fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
				case "GET /prefix/v1/conversations/conversation":
					fmt.Fprint(w, `{"id":"conversation","createdByUserId":"backend-user","agentId":"agent"}`)
				case "POST /prefix/v1/elicitations/conversation/ask/resolve":
					posts.Add(1)
					w.Header().Set("Location", "/secret-canary")
					w.WriteHeader(tc.status)
					fmt.Fprint(w, `{"error":"private-payload-canary"}`)
				default:
					t.Errorf("resolution followed redirect or changed target: %s %s", r.Method, r.URL.Path)
				}
			})
			err := client.ResolveElicitation(t.Context(), "conversation", "ask", json.RawMessage(`{"color":"blue"}`))
			if err == nil || posts.Load() != 1 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "canary") {
				t.Fatalf("unsafe failure or repeated resolution: posts=%d err=%v", posts.Load(), err)
			}
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("wrong native resolution classification: %v", err)
				}
			} else {
				var api *APIError
				if !errors.As(err, &api) || api.Status != tc.status {
					t.Fatal("native authentication/availability failure lost its status")
				}
			}
		})
	}
}

func TestNativeElicitationOwnershipRejectsBeforeReadOrResolution(t *testing.T) {
	for _, operation := range []string{"read", "resolve"} {
		t.Run(operation, func(t *testing.T) {
			var elicitationCalls atomic.Int32
			client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/prefix/v1/api/auth/me":
					fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
				case "/prefix/v1/conversations/conversation":
					fmt.Fprint(w, `{"id":"conversation","createdByUserId":"different-user","agentId":"agent"}`)
				default:
					elicitationCalls.Add(1)
					t.Error("foreign conversation reached elicitation endpoint")
				}
			})
			var err error
			if operation == "read" {
				_, err = client.ListPendingElicitations(t.Context(), "conversation")
			} else {
				err = client.ResolveElicitation(t.Context(), "conversation", "ask", json.RawMessage(`{}`))
			}
			if !errors.Is(err, gateway.ErrBackendAuth) || elicitationCalls.Load() != 0 {
				t.Fatal("foreign principal was allowed to inspect or submit the form")
			}
		})
	}
}

func TestNativeElicitationUncertainTransportDoesNotRetryOrExposePayload(t *testing.T) {
	client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prefix/v1/api/auth/me":
			fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
		case "/prefix/v1/conversations/conversation":
			fmt.Fprint(w, `{"id":"conversation","createdByUserId":"backend-user","agentId":"agent"}`)
		default:
			t.Error("uncertain resolution was retried")
		}
	})
	base := client.factory.http.Transport
	posts := 0
	client.factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			posts++
			return nil, errors.New("private-response-canary")
		}
		return base.RoundTrip(r)
	})
	err := client.ResolveElicitation(t.Context(), "conversation", "ask", json.RawMessage(`{"secret":"private-payload-canary"}`))
	var api *APIError
	if !errors.As(err, &api) || api.Status != 0 || api.Permanent || posts != 1 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "canary") {
		t.Fatalf("uncertain submission lost its safe classification: posts=%d err=%v", posts, err)
	}
}

func TestNativeElicitationPendingReadRejectsAmbiguousOrForeignRequests(t *testing.T) {
	for _, tc := range []struct{ name, rows string }{
		{"foreign", `[{"conversationId":"other","elicitationId":"ask","status":"pending"}]`},
		{"missing_id", `[{"conversationId":"conversation","elicitationId":"","status":"pending"}]`},
		{"duplicate", `[{"conversationId":"conversation","elicitationId":"ask","status":"pending"},{"conversationId":"conversation","elicitationId":"ask","status":"pending"}]`},
		{"different_payload_id", `[{"conversationId":"conversation","elicitationId":"ask","status":"pending","elicitation":{"elicitationId":"other"}}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/prefix/v1/api/auth/me":
					fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
				case "/prefix/v1/conversations/conversation":
					fmt.Fprint(w, `{"id":"conversation","createdByUserId":"backend-user","agentId":"agent"}`)
				case "/prefix/v1/elicitations":
					fmt.Fprintf(w, `{"rows":%s}`, tc.rows)
				default:
					t.Error("pending read dispatched a mutation")
				}
			})
			if requests, err := client.ListPendingElicitations(t.Context(), "conversation"); !errors.Is(err, gateway.ErrBackendProtocol) || len(requests) != 0 {
				t.Fatal("pending read published an ambiguous or foreign request")
			}
		})
	}
}

func TestNativeElicitationDeadlineIsOnlyPresentationMetadata(t *testing.T) {
	for _, value := range []string{"", "unknown format"} {
		request := projectElicitation(&sdk.ElicitationState{ElicitationID: "ask", Deadline: value}, "https://example.test/conversation/c")
		if request.ID != "ask" || request.Deadline != nil || request.ConversationURL == "" {
			t.Fatal("display deadline changed native form availability")
		}
	}
}

type managedElicitationFixture struct {
	*Client
	list    func(context.Context, string) ([]gateway.Elicitation, error)
	resolve func(context.Context, string, string, json.RawMessage) error
}

func (c *managedElicitationFixture) ListPendingElicitations(ctx context.Context, conversation string) ([]gateway.Elicitation, error) {
	return c.list(ctx, conversation)
}

func (c *managedElicitationFixture) ResolveElicitation(ctx context.Context, conversation, id string, response json.RawMessage) error {
	return c.resolve(ctx, conversation, id, response)
}

func TestManagedElicitationChecksGenerationAndPreservesLocalOutcomes(t *testing.T) {
	for _, operation := range []string{"read", "resolve"} {
		for _, when := range []string{"before", "during", "conflict", "invalid"} {
			t.Run(operation+"/"+when, func(t *testing.T) {
				manager := NewManager(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
				manager.mu.Lock()
				manager.state, manager.generation = gateway.BackendReady, 1
				manager.mu.Unlock()
				calls := 0
				call := func() error {
					calls++
					switch when {
					case "during":
						manager.mu.Lock()
						manager.generation++
						manager.mu.Unlock()
					case "conflict":
						return gateway.ErrElicitationResolved
					case "invalid":
						return gateway.ErrElicitationInvalid
					}
					return nil
				}
				inner := &managedElicitationFixture{
					list: func(context.Context, string) ([]gateway.Elicitation, error) {
						return []gateway.Elicitation{{ID: "ask"}}, call()
					},
					resolve: func(context.Context, string, string, json.RawMessage) error { return call() },
				}
				client := &managedFileClient{managedClient: &managedClient{manager: manager, generation: 1, inner: inner}, uploader: inner}
				if when == "before" {
					manager.mu.Lock()
					manager.generation++
					manager.mu.Unlock()
				}
				var err error
				if operation == "read" {
					_, err = client.ListPendingElicitations(t.Context(), "conversation")
				} else {
					err = client.ResolveElicitation(t.Context(), "conversation", "ask", json.RawMessage(`{}`))
				}
				if when == "before" && calls != 0 || when != "before" && calls != 1 {
					t.Fatal("stale generation dispatched an elicitation operation")
				}
				switch when {
				case "before", "during":
					if !errors.Is(err, gateway.ErrBackendUnavailable) {
						t.Fatal("stale generation published a form or success")
					}
				case "conflict":
					if !errors.Is(err, gateway.ErrElicitationResolved) || manager.State() != gateway.BackendReady {
						t.Fatal("a resolved form changed backend readiness")
					}
				case "invalid":
					if !errors.Is(err, gateway.ErrElicitationInvalid) || manager.State() != gateway.BackendReady {
						t.Fatal("a rejected form changed backend readiness")
					}
				}
			})
		}
	}
}
