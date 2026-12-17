package agently

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// The real client, shared manager, worker and native transactional Store must
// agree whether creation reached the backend. Only the backend is synthetic.
func TestUnsentCreationRecoversSameThreadAcrossRestart(t *testing.T) {
	for _, failure := range []string{"missing_session", "stale_generation_at_post", "preflight_timeout"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			fixture := newLoginFixture(t)
			fixture.expectedCreationTitle = "new question"
			var preflightTimeout, preflightReached atomic.Bool
			if failure == "preflight_timeout" {
				base := fixture.server.Config.Handler
				release := make(chan struct{})
				t.Cleanup(func() { close(release) })
				fixture.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v1/api/auth/me" && preflightTimeout.Load() {
						preflightReached.Store(true)
						select {
						case <-r.Context().Done():
						case <-release:
						}
						return
					}
					base.ServeHTTP(w, r)
				})
			}
			factory, err := fixture.login()
			storetest.Must(t, err)
			manager := NewManager(nil, nil, nil)
			if !manager.ready(factory) {
				t.Fatal("fixture did not publish ready credentials")
			}
			if failure == "missing_session" {
				fixture.mode.Store("revoked")
			} else if failure == "preflight_timeout" {
				preflightTimeout.Store(true)
			} else {
				current, generation, _ := manager.snapshot()
				native := current.(*Factory)
				guard := native.guard
				var guards atomic.Int32
				native.guard = func() error {
					if guards.Add(1) == 2 { // after identity GET, before creating POST
						manager.failed(generation, &APIError{Status: http.StatusServiceUnavailable})
					}
					return guard()
				}
			}
			path := filepath.Join(t.TempDir(), "creation.sqlite")
			root, err := sqlite.Open(ctx, path, true)
			storetest.Must(t, err)
			t.Cleanup(func() { storetest.Must(t, root.Close()) })
			storetest.Must(t, root.Migrate(ctx))
			scoped := sessionWorkerScope(t, root, fixture.server.URL)
			original := storetest.Message("unsent-first", "creation-root", "alice")
			_, err = scoped.Enqueue(ctx, original)
			storetest.Must(t, err)
			worker := gateway.Worker{Store: scoped, Clients: manager, Backend: manager, AgentID: "steward", Policy: storetest.Policy("A", "T", "agently_scheduler", "C"), Timing: gateway.QueryTiming{Timeout: time.Second}}
			worked, err := worker.Step(ctx)
			storetest.Must(t, err)
			if !worked || fixture.count("/v1/conversations") != 0 || fixture.count("agui.chat") != 0 {
				t.Fatal("failed preflight dispatched creation or prompt")
			}
			if failure == "preflight_timeout" && !preflightReached.Load() {
				t.Fatal("timeout did not reach native identity preflight")
			}
			assertUnsent := func(s storage.Store) {
				t.Helper()
				status, err := s.Status(ctx, 10)
				storetest.Must(t, err)
				if len(status.GatewayJobs) != 1 || status.GatewayJobs[0].State != "completed" || status.GatewayJobs[0].Outcome != "not_submitted" || status.GatewayJobs[0].BackendSubmissionStartedAt != 0 || len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "reserved" || status.ConversationBindings[0].ConversationID != "" || len(status.SlackOutgoingMessages) != 1 {
					t.Fatalf("unsent creation did not release its binding atomically: %+v", status)
				}
			}
			assertUnsent(scoped)
			storetest.Must(t, root.Close())
			root, err = sqlite.Open(ctx, path, false)
			storetest.Must(t, err)
			storetest.Must(t, root.Recover(ctx))
			scoped = storetest.Scope(t, root, "default")
			assertUnsent(scoped)
			fixture.mode.Store("")
			preflightTimeout.Store(false)
			if !manager.ready(factory) {
				t.Fatal("fixture did not recover credentials")
			}
			worker.Store = scoped
			if worked, err := worker.Step(ctx); worked || err != nil {
				t.Fatalf("recovery automatically replayed the unsent question: %t %v", worked, err)
			}
			followup := original
			followup.EventID, followup.MessageTS, followup.Text = "unsent-followup", "2.000001", "new question"
			_, err = scoped.Enqueue(ctx, followup)
			storetest.Must(t, err)
			worked, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err := scoped.Status(ctx, 10)
			storetest.Must(t, err)
			if !worked || fixture.count("/v1/conversations") != 1 || fixture.count("agui.chat") != 1 || len(status.GatewayJobs) != 2 || status.ConversationBindings[0].State != "ready" {
				t.Fatalf("same-thread followup did not create exactly once: %+v", status)
			}
			for _, job := range status.GatewayJobs {
				if job.Outcome != "not_submitted" && (job.State != "completed" || job.BackendSubmissionStartedAt == 0) {
					t.Fatalf("followup did not finish: %+v", job)
				}
			}
		})
	}
}

func TestDispatchedCreationFailureRemainsUnknown(t *testing.T) {
	for _, failure := range []string{"unauthorized", "lost_response", "timeout"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			fixture := newLoginFixture(t)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			base := fixture.server.Config.Handler
			var creates atomic.Int32
			fixture.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/v1/conversations" {
					creates.Add(1)
					switch failure {
					case "unauthorized":
						w.WriteHeader(http.StatusUnauthorized)
					case "lost_response":
						connection, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = connection.Close()
					case "timeout":
						select {
						case <-r.Context().Done():
						case <-release:
						}
					}
					return
				}
				base.ServeHTTP(w, r)
			})
			factory, err := fixture.login()
			storetest.Must(t, err)
			client, err := factory.ForPrincipal(ctx, "agently_scheduler")
			storetest.Must(t, err)
			create, cancel := context.WithTimeout(ctx, time.Second)
			_, err = client.CreateConversation(create, gateway.CreateConversationInput{AgentID: "steward"})
			cancel()
			if creates.Load() != 1 || err == nil || errors.Is(err, gateway.ErrConversationNotSent) {
				t.Fatalf("dispatched POST acquired unsent proof: creates=%d err=%v", creates.Load(), err)
			}
			root, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "dispatched.sqlite"), true)
			storetest.Must(t, err)
			defer root.Close()
			storetest.Must(t, root.Migrate(ctx))
			scoped := sessionWorkerScope(t, root, fixture.server.URL)
			_, err = scoped.Enqueue(ctx, storetest.Message("sent", "sent-root", "alice"))
			storetest.Must(t, err)
			manager := NewManager(nil, nil, nil)
			manager.ready(factory)
			worker := gateway.Worker{Store: scoped, Clients: manager, Backend: manager, AgentID: "steward", Policy: storetest.Policy("A", "T", "agently_scheduler", "C"), Timing: gateway.QueryTiming{Timeout: time.Second}}
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err := scoped.Status(ctx, 10)
			storetest.Must(t, err)
			if creates.Load() != 2 || len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "closed" || status.GatewayJobs[0].Reason != "conversation_closed:creation_unknown" {
				t.Fatalf("dispatched POST rejection was retried or reopened: %+v", status)
			}
		})
	}
}

func TestCreationIdentityMismatchRetainsFatalDisposition(t *testing.T) {
	fixture := newLoginFixture(t)
	factory, err := fixture.login()
	storetest.Must(t, err)
	manager := NewManager(nil, nil, nil)
	manager.ready(factory)
	fixture.mode.Store("wrong_subject")
	client, err := manager.ForPrincipal(t.Context(), "agently_scheduler")
	storetest.Must(t, err)
	_, err = client.CreateConversation(t.Context(), gateway.CreateConversationInput{AgentID: "steward"})
	if !errors.Is(err, gateway.ErrBackendAuth) || errors.Is(err, gateway.ErrConversationNotSent) || manager.State() != gateway.BackendBlocked || fixture.count("/v1/conversations") != 0 {
		t.Fatalf("identity mismatch became recoverable unsent creation: %v state=%s", err, manager.State())
	}
}
