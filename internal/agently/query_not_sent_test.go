package agently

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/agently-core/sdk"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestQueryProofBeforeChatDispatch(t *testing.T) {
	for _, failure := range []string{"missing_session", "conversation_unavailable", "conversation_forbidden", "preflight_timeout", "chat_guard", "cancelled"} {
		t.Run(failure, func(t *testing.T) {
			f := newLoginFixture(t)
			factory, err := f.login()
			storetest.Must(t, err)
			client, err := factory.ForPrincipal(context.Background(), "agently_scheduler")
			storetest.Must(t, err)
			transport := http.DefaultTransport.(*http.Transport).Clone()
			t.Cleanup(transport.CloseIdleConnections)
			var chatDispatches atomic.Int32
			factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/ag-ui/run" {
					chatDispatches.Add(1)
				}
				if r.URL.Path == "/v1/conversations/c" {
					if failure == "conversation_forbidden" {
						return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
					}
					if failure == "conversation_unavailable" {
						return nil, errors.New("secret-marker unavailable")
					}
					if failure == "preflight_timeout" {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
				}
				return transport.RoundTrip(r)
			})
			if failure == "missing_session" {
				f.mode.Store("revoked")
			}
			if failure == "chat_guard" {
				var guards atomic.Int32
				factory.guard = func() error {
					if guards.Add(1) == 3 { // identity GET, conversation GET, chat POST
						return gateway.ErrBackendUnavailable
					}
					return nil
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if failure == "cancelled" {
				cancel()
			}
			_, err = client.Query(ctx, gateway.Query{ConversationID: "c", MessageID: "r", AgentID: "steward", Text: "question"}, nil)
			if !errors.Is(err, gateway.ErrQueryNotSent) || chatDispatches.Load() != 0 || f.count("agui.chat") != 0 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
				t.Fatalf("missing or unsafe non-submission proof: dispatches=%d err=%v", chatDispatches.Load(), err)
			}
			if failure == "conversation_forbidden" && !errors.Is(err, gateway.ErrDenied) {
				t.Fatalf("a read-only 403 did not retain current-question denial: %v", err)
			}
		})
	}
}

func TestQueryProofBeforeSDKTransportEntry(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelled), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var providerCalls atomic.Int32
			var dispatches atomic.Int32
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/conversations/c" {
					fmt.Fprint(w, `{"id":"c"}`)
					return
				}
				dispatches.Add(1)
			})
			c.(*Client).factory.tokens = tokenFunc(func(context.Context, string) (string, error) {
				if providerCalls.Add(1) > 1 {
					if cancelled {
						cancel() // SDK newRequest has not called client.Do yet.
						return "credential", nil
					}
					return "", errors.New("secret-marker credential failure")
				}
				return "credential", nil
			})
			_, err := c.Query(ctx, gateway.Query{ConversationID: "c", MessageID: "r", AgentID: "a", Text: "question"}, nil)
			if !errors.Is(err, gateway.ErrQueryNotSent) || providerCalls.Load() != 2 || dispatches.Load() != 0 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
				t.Fatalf("SDK construction/auth failure lost non-submission proof: provider=%d dispatch=%d err=%v", providerCalls.Load(), dispatches.Load(), err)
			}
		})
	}
}

func TestDispatchedQueryFailureHasNoUnsentProof(t *testing.T) {
	for _, failure := range []string{"401", "403", "429", "503", "network", "timeout", "lost_response", "broken_stream"} {
		t.Run(failure, func(t *testing.T) {
			f := newLoginFixture(t)
			factory, err := f.login()
			storetest.Must(t, err)
			client, err := factory.ForPrincipal(context.Background(), "agently_scheduler")
			storetest.Must(t, err)
			var dispatches atomic.Int32
			transport := http.DefaultTransport.(*http.Transport).Clone()
			t.Cleanup(transport.CloseIdleConnections)
			factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/v1/ag-ui/run" {
					dispatches.Add(1)
					if failure == "network" {
						// Entering the delegate is already beyond the proof
						// boundary, even without a response or known write.
						return nil, errors.New("secret-marker transport failure")
					}
					if failure == "timeout" {
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
				}
				return transport.RoundTrip(r)
			})
			base := f.server.Config.Handler
			f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/ag-ui/run" {
					base.ServeHTTP(w, r)
					return
				}
				switch failure {
				case "401":
					w.WriteHeader(http.StatusUnauthorized)
				case "403":
					w.WriteHeader(http.StatusForbidden)
				case "429":
					w.WriteHeader(http.StatusTooManyRequests)
				case "503":
					w.WriteHeader(http.StatusServiceUnavailable)
				case "lost_response":
					connection, _, hijackErr := w.(http.Hijacker).Hijack()
					if hijackErr != nil {
						t.Error(hijackErr)
						return
					}
					_ = connection.Close()
				case "broken_stream":
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: {secret-marker")
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			_, err = client.Query(ctx, gateway.Query{ConversationID: "c", MessageID: "r", AgentID: "steward", Text: "question"}, nil)
			if err == nil || errors.Is(err, gateway.ErrQueryNotSent) || dispatches.Load() != 1 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
				t.Fatalf("dispatched query acquired proof or replayed: dispatches=%d err=%v", dispatches.Load(), err)
			}
		})
	}
}

func TestReadTurnNeverMintsQueryNotSentProof(t *testing.T) {
	for _, failure := range []string{"missing_session", "guard", "missing_run"} {
		t.Run(failure, func(t *testing.T) {
			f := newLoginFixture(t)
			factory, err := f.login()
			storetest.Must(t, err)
			client, err := factory.ForPrincipal(context.Background(), "agently_scheduler")
			storetest.Must(t, err)
			switch failure {
			case "missing_session":
				f.mode.Store("revoked")
			case "guard":
				factory.guard = func() error { return gateway.ErrUserAuthenticationUnavailable }
			case "missing_run":
				base := f.server.Config.Handler
				f.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v1/ag-ui/run" {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					base.ServeHTTP(w, r)
				})
			}
			_, err = client.ReadTurn(context.Background(), "c", "r", nil)
			if err == nil || errors.Is(err, gateway.ErrQueryNotSent) {
				t.Fatalf("an attachment acquired submission proof: %v", err)
			}
		})
	}
}

func TestConcurrentQueryDispatchProofIsInvocationLocal(t *testing.T) {
	f := newLoginFixture(t)
	factory, err := f.login()
	storetest.Must(t, err)
	client, err := factory.ForPrincipal(context.Background(), "agently_scheduler")
	storetest.Must(t, err)
	type requestKey struct{}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Context().Value(requestKey{}) == "second" && r.URL.Path == "/v1/conversations/c" {
			return nil, errors.New("synthetic preflight failure")
		}
		if r.URL.Path == "/v1/ag-ui/run" {
			close(entered)
			<-release
			return nil, errors.New("synthetic dispatched failure")
		}
		return transport.RoundTrip(r)
	})
	first := make(chan error, 1)
	go func() {
		_, err := client.Query(context.WithValue(context.Background(), requestKey{}, "first"), gateway.Query{ConversationID: "c", MessageID: "first", AgentID: "steward"}, nil)
		first <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first query did not enter the chat transport")
	}
	_, second := client.Query(context.WithValue(context.Background(), requestKey{}, "second"), gateway.Query{ConversationID: "c", MessageID: "second", AgentID: "steward"}, nil)
	once.Do(func() { close(release) })
	if !errors.Is(second, gateway.ErrQueryNotSent) {
		t.Fatalf("another query's dispatch destroyed local proof: %v", second)
	}
	if err := <-first; err == nil || errors.Is(err, gateway.ErrQueryNotSent) {
		t.Fatalf("another query's non-submission contaminated dispatched proof: %v", err)
	}
}

func TestQueryProofSurvivesSafeObservationNormalization(t *testing.T) {
	err := &sdk.AGUIObservationError{ThreadID: "thread", RunID: "request", Cause: &url.Error{Op: "Post", URL: "https://secret-marker.invalid/", Err: errors.Join(gateway.ErrQueryNotSent, gateway.ErrBackendUnavailable)}}
	safe := observationError(err)
	if !errors.Is(safe, gateway.ErrQueryNotSent) || !errors.Is(safe, gateway.ErrBackendUnavailable) || strings.Contains(fmt.Sprintf("%+v %#v", safe, safe), "secret-marker") {
		t.Fatalf("proof or redaction was lost through native SDK wrapping: %v", safe)
	}
}

func TestQueryConfirmedIdentityMismatchKeepsFatalDisposition(t *testing.T) {
	for _, mode := range []string{"wrong_subject", "wrong_owner", "wrong_agent"} {
		t.Run(mode, func(t *testing.T) {
			f := newLoginFixture(t)
			factory, err := f.login()
			storetest.Must(t, err)
			manager := NewManager(nil, nil, nil)
			manager.ready(factory)
			f.mode.Store(mode)
			client, err := manager.ForPrincipal(context.Background(), "agently_scheduler")
			storetest.Must(t, err)
			_, err = client.Query(context.Background(), gateway.Query{ConversationID: "c", MessageID: "r", AgentID: "steward"}, nil)
			if !errors.Is(err, gateway.ErrBackendAuth) || errors.Is(err, gateway.ErrQueryNotSent) || manager.State() != gateway.BackendBlocked || f.count("agui.chat") != 0 {
				t.Fatalf("confirmed identity mismatch became recoverable: state=%s err=%v", manager.State(), err)
			}
		})
	}
}

func TestManagedStaleQueryHasProofButReadTurnDoesNot(t *testing.T) {
	f := newLoginFixture(t)
	factory, err := f.login()
	storetest.Must(t, err)
	manager := NewManager(nil, nil, nil)
	manager.ready(factory)
	old := managerClient(t, manager)
	_, generation, _ := manager.snapshot()
	manager.failed(generation, &APIError{Status: http.StatusServiceUnavailable})
	_, err = old.Query(context.Background(), gateway.Query{ConversationID: "c", MessageID: "r", AgentID: "steward"}, nil)
	if !errors.Is(err, gateway.ErrQueryNotSent) || !errors.Is(err, gateway.ErrBackendUnavailable) || f.count("agui.chat") != 0 {
		t.Fatalf("an obsolete managed Query lost its definite non-submission: %v", err)
	}
	_, err = old.ReadTurn(context.Background(), "c", "r", nil)
	if !errors.Is(err, gateway.ErrBackendUnavailable) || errors.Is(err, gateway.ErrQueryNotSent) {
		t.Fatalf("an obsolete observer acquired query proof: %v", err)
	}
}

func TestUnsentQueryRecoversSameBindingAcrossRestart(t *testing.T) {
	for _, existing := range []bool{false, true} {
		for _, forbidden := range []bool{false, true} {
			t.Run(fmt.Sprintf("existing=%t/forbidden=%t", existing, forbidden), func(t *testing.T) {
				ctx := context.Background()
				f := newLoginFixture(t)
				factory, err := f.login()
				storetest.Must(t, err)
				transport := http.DefaultTransport.(*http.Transport).Clone()
				t.Cleanup(transport.CloseIdleConnections)
				var unavailable atomic.Bool
				factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					if unavailable.Load() && r.URL.Path == "/v1/conversations/c" {
						if forbidden {
							return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
						}
						return nil, errors.New("synthetic backend unavailable")
					}
					return transport.RoundTrip(r)
				})
				manager := NewManager(nil, nil, nil)
				manager.ready(factory)
				path := filepath.Join(t.TempDir(), "query.sqlite")
				root, err := sqlite.Open(ctx, path, true)
				storetest.Must(t, err)
				t.Cleanup(func() { storetest.Must(t, root.Close()) })
				storetest.Must(t, root.Migrate(ctx))
				scoped := sessionWorkerScope(t, root, f.server.URL)
				worker := gateway.Worker{Store: scoped, Clients: manager, Backend: manager, AgentID: "steward", Policy: storetest.Policy("A", "T", "agently_scheduler", "C")}
				chats := 0
				jobs := 1
				if existing {
					_, err = scoped.Enqueue(ctx, storetest.Message("warmup", "query-root", "alice"))
					storetest.Must(t, err)
					_, err = worker.Step(ctx)
					storetest.Must(t, err)
					chats, jobs = 1, 2
				}
				unavailable.Store(true)
				_, err = scoped.Enqueue(ctx, storetest.Message("unsent-query", "query-root", "alice"))
				storetest.Must(t, err)
				_, err = worker.Step(ctx)
				storetest.Must(t, err)
				assertUnsent := func(s storage.Store) {
					t.Helper()
					status, err := s.Status(ctx, 10)
					storetest.Must(t, err)
					if len(status.GatewayJobs) != jobs || len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "ready" || status.ConversationBindings[0].ConversationID != "c" || f.count("/v1/conversations") != 1 || f.count("agui.chat") != chats || f.count("agui.run.attach") != 0 {
						t.Fatalf("unsent Query was polled, dispatched or lost its ready binding: %+v", status)
					}
					found := false
					wantState := "completed"
					if forbidden {
						wantState = "rejected"
					}
					for _, job := range status.GatewayJobs {
						if job.Outcome == "not_submitted" {
							found = true
							if job.State != wantState || job.BackendSubmissionStartedAt != 0 || job.ObservationUncertain {
								t.Fatalf("unsent Query retained an execution marker: %+v", job)
							}
						}
					}
					if !found {
						t.Fatal("missing unsent Query")
					}
				}
				assertUnsent(scoped)
				storetest.Must(t, root.Close())
				root, err = sqlite.Open(ctx, path, false)
				storetest.Must(t, err)
				storetest.Must(t, root.Recover(ctx))
				scoped = storetest.Scope(t, root, "default")
				assertUnsent(scoped)
				unavailable.Store(false)
				manager.ready(factory)
				worker.Store = scoped
				if worked, err := worker.Step(ctx); worked || err != nil {
					t.Fatalf("restart replayed a proven unsent Query: worked=%t err=%v", worked, err)
				}
				followup := storetest.Message("query-followup", "query-root", "alice")
				followup.MessageTS = "2.000001"
				_, err = scoped.Enqueue(ctx, followup)
				storetest.Must(t, err)
				_, err = worker.Step(ctx)
				storetest.Must(t, err)
				status, err := scoped.Status(ctx, 10)
				storetest.Must(t, err)
				if len(status.GatewayJobs) != jobs+1 || status.ConversationBindings[0].State != "ready" || f.count("/v1/conversations") != 1 || f.count("agui.chat") != chats+1 {
					t.Fatalf("same-thread followup did not reuse the conversation exactly once: %+v", status)
				}
			})
		}
	}
}
