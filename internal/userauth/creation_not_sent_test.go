package userauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestUserCreationPreservesUnsentEvidenceAndAuthenticationDisposition(t *testing.T) {
	for _, failure := range []string{"obsolete_client", "transport_guard", "posted_401"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			store := newMemoryStore()
			core := newCoreFixture(t)
			service := testService(t, store, core)
			flow := beginFlow(t, service, store, "alice", 1)
			if result := flow.callback(t, flow.state, "code-"+flow.state); result.Code != http.StatusOK {
				t.Fatalf("fixture login failed: %d", result.Code)
			}
			client, err := service.ForIdentity(ctx, gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
			if err != nil {
				t.Fatal(err)
			}
			switch failure {
			case "obsolete_client":
				service.mu.Lock()
				service.cache["alice"] = &cachedSession{err: gateway.ErrUserAuthenticationRequired}
				service.mu.Unlock()
			case "transport_guard":
				service.cache["alice"].native.SetGuard(func() error { return gateway.ErrUserAuthenticationUnavailable })
			case "posted_401":
				core.mu.Lock()
				core.createStatus = http.StatusUnauthorized
				core.mu.Unlock()
			}
			_, err = client.CreateConversation(ctx, gateway.CreateConversationInput{AgentID: "steward"})
			if err == nil || !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) && !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
				t.Fatalf("wrong user-auth disposition: %v", err)
			}
			if got, want := errors.Is(err, gateway.ErrConversationNotSent), failure != "posted_401"; got != want {
				t.Fatalf("creation evidence lost or invented: got=%t want=%t err=%v", got, want, err)
			}
		})
	}
}

type creationUserPolicy struct{ service *Service }

func (p creationUserPolicy) Authorize(ctx context.Context, message gateway.Message, binding *gateway.ConversationBinding) (gateway.Decision, error) {
	expected := ""
	if binding != nil {
		expected = binding.PrincipalID
	}
	principal, err := p.service.Resolve(ctx, message.AuthorID, expected)
	return gateway.Decision{Mode: "slack_user", PrincipalID: principal, OwnerID: message.AuthorID}, err
}

type expiringCreationFactory struct {
	service *Service
	expire  *atomic.Bool
}

func (f expiringCreationFactory) ForIdentity(ctx context.Context, identity gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	client, err := f.service.ForIdentity(ctx, identity)
	if err == nil {
		f.expire.Store(true) // after readiness, before native create preflight
	}
	return client, err
}

func TestUserUnsentCreationInvitesLoginAndResumesSameThread(t *testing.T) {
	for _, failure := range []string{"missing_session", "preflight_timeout"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			core := newCoreFixture(t)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			core.sharedSubject = true // renewed SID belongs to the same backend account
			base := core.server.Config.Handler
			var expired atomic.Bool
			var preflightReached atomic.Bool
			var queries atomic.Int32
			var run atomic.Value
			run.Store("")
			core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/api/auth/me" && expired.Load() {
					preflightReached.Store(true)
					if failure == "preflight_timeout" {
						select {
						case <-r.Context().Done():
						case <-release:
						}
					} else {
						w.WriteHeader(http.StatusUnauthorized)
					}
					return
				}
				if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/conversations/conv-") {
					id := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/conversations/"), "/")[0]
					w.Header().Set("Content-Type", "application/json")
					if strings.HasSuffix(r.URL.Path, "/transcript") {
						fmt.Fprintf(w, `{"conversation":{"conversationId":%q,"turns":[{"turnId":%q,"startedByMessageId":"user-message","user":{"messageId":"user-message"},"status":"completed","assistant":{"final":{"content":"verified followup"}}}]}}`, id, "native-"+run.Load().(string))
					} else {
						fmt.Fprintf(w, `{"id":%q,"createdByUserId":"same-backend-user","agentId":"steward","aguiThreadId":"wire-thread"}`, id)
					}
					return
				}
				if r.Method == http.MethodPost && r.URL.Path == "/v1/ag-ui/run" {
					var input struct {
						RunID string `json:"runId"`
					}
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
						t.Error(err)
					}
					run.Store(input.RunID)
					queries.Add(1)
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, "data: {\"type\":\"RUN_STARTED\",\"threadId\":\"wire-thread\",\"runId\":%q,\"protocolVersion\":\"1.0\",\"metadata\":{\"agently\":{\"identityVersion\":\"1\",\"nativeTurnId\":%q}}}\n\n", input.RunID, "native-"+input.RunID)
					return
				}
				base.ServeHTTP(w, r)
			})
			path := filepath.Join(t.TempDir(), "user-create.sqlite")
			root, err := sqlite.Open(ctx, path, true)
			storetest.Must(t, err)
			t.Cleanup(func() { storetest.Must(t, root.Close()) })
			storetest.Must(t, root.Migrate(ctx))
			identity := storetest.DefaultIntegration()
			identity.Name, identity.IdentityMode, identity.PrincipalID, identity.BackendURL = "personal", "slack_user", "", core.server.URL
			identities, err := root.ReconcileIntegrations(ctx, []storage.Integration{identity})
			storetest.Must(t, err)
			scoped := root.Scope(identities[0].ID)
			broker, err := agently.NewBrowserBroker(core.server.URL, "steward", nil)
			storetest.Must(t, err)
			newService := func() *Service {
				t.Helper()
				service, err := New(Options{IntegrationName: "personal", IntegrationID: identities[0].ID, PublicURL: "http://127.0.0.1:9188", Store: scoped, Broker: broker})
				storetest.Must(t, err)
				return service
			}
			service := newService()
			worker := gateway.Worker{Store: scoped, Clients: service, Policy: creationUserPolicy{service}, UserAuthentication: service, AgentID: "steward", Timing: gateway.QueryTiming{Timeout: time.Second}}
			enqueue := func(event, thread string) {
				t.Helper()
				message := storetest.Message(event, thread, "alice")
				message.ChannelID, message.Surface = "Dalice", gateway.SurfaceDirectMessage
				_, err := scoped.Enqueue(ctx, message)
				storetest.Must(t, err)
			}
			loginFromNotice := func(slackID string) {
				t.Helper()
				notice, err := scoped.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if notice == nil || notice.Kind != gateway.DeliveryAuthenticationNotice {
					t.Fatalf("missing existing login invitation: %+v", notice)
				}
				flow := openFlow(t, service, signInURL(t, notice.Text))
				expired.Store(false)
				if result := flow.callback(t, flow.state, "code-"+flow.state); result.Code != http.StatusOK {
					t.Fatalf("login failed: %d", result.Code)
				}
				storetest.Must(t, scoped.Delivered(ctx, notice.ID, slackID))
			}
			enqueue("initial-login", "login-root")
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			loginFromNotice("1.000001")
			enqueue("expired-create", "same-thread")
			worker.Clients = expiringCreationFactory{service, &expired}
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err := scoped.Status(ctx, 10)
			storetest.Must(t, err)
			core.mu.Lock()
			beforeCreates := core.creates
			core.mu.Unlock()
			if len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "reserved" || beforeCreates != 0 || queries.Load() != 0 || !preflightReached.Load() {
				t.Fatalf("personal preflight failure closed or dispatched creation: %+v", status)
			}
			if failure == "preflight_timeout" {
				notice, err := scoped.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if notice == nil || notice.Kind != gateway.DeliveryAuthenticationNotice || !strings.Contains(notice.Text, "temporarily unavailable") {
					t.Fatalf("missing existing unavailable notice after preflight timeout: %+v", notice)
				}
				expired.Store(false)
				storetest.Must(t, scoped.Delivered(ctx, notice.ID, "1.000002"))
			} else {
				loginFromNotice("1.000002")
			}
			storetest.Must(t, root.Close())
			root, err = sqlite.Open(ctx, path, false)
			storetest.Must(t, err)
			storetest.Must(t, root.Recover(ctx))
			scoped = root.Scope(identities[0].ID)
			service = newService()
			worker.Store, worker.Clients, worker.Policy, worker.UserAuthentication = scoped, service, creationUserPolicy{service}, service
			if worked, err := worker.Step(ctx); worked || err != nil {
				t.Fatalf("login/restart replayed original prompt: %t %v", worked, err)
			}
			enqueue("user-followup", "same-thread")
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err = scoped.Status(ctx, 10)
			storetest.Must(t, err)
			core.mu.Lock()
			creates := core.creates
			core.mu.Unlock()
			if creates != 1 || queries.Load() != 1 || status.ConversationBindings[0].State != "ready" {
				t.Fatalf("same-thread followup was blocked or duplicated: creates=%d queries=%d status=%+v", creates, queries.Load(), status)
			}
			for _, job := range status.GatewayJobs {
				if job.State != "completed" || job.Outcome != "not_submitted" && job.Outcome != "completed" {
					t.Fatalf("question did not reach correct terminal disposition: %+v", job)
				}
			}
		})
	}
}

func TestUserCreationEvidenceReachesExistingAuthenticationTransaction(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(map[bool]string{false: "unavailable", true: "required"}[required], func(t *testing.T) {
			store := newMemoryStore()
			service := testService(t, store, newCoreFixture(t))
			job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}, CreationNotSent: true}
			var err error
			if required {
				err = service.RequireLogin(context.Background(), job)
			} else {
				err = service.Unavailable(context.Background(), job)
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(store.requests) != 1 || !store.requests[0].CreationNotSent || !store.terminalJobs[job.ID] || store.submittedJobs[job.ID] {
				t.Fatalf("unsent proof did not reach existing terminal auth workflow: %+v", store.requests)
			}
		})
	}
}
