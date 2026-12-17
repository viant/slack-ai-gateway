package userauth

import (
	"context"
	"encoding/json"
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

type expireBeforeQueryFactory struct {
	service     *Service
	expired     *atomic.Bool
	beforeQuery func(context.Context) error
}

func (f expireBeforeQueryFactory) ForIdentity(ctx context.Context, identity gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	client, err := f.service.ForIdentity(ctx, identity)
	if err != nil {
		return nil, err
	}
	return expireBeforeQueryClient{AgentlyClient: client, expired: f.expired, beforeQuery: f.beforeQuery}, nil
}

type expireBeforeQueryClient struct {
	gateway.AgentlyClient
	expired     *atomic.Bool
	beforeQuery func(context.Context) error
}

func (c expireBeforeQueryClient) Query(ctx context.Context, query gateway.Query, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if c.beforeQuery != nil {
		if err := c.beforeQuery(ctx); err != nil {
			return gateway.Turn{}, err
		}
	} else {
		c.expired.Store(true) // after the worker committed its provisional marker
	}
	return c.AgentlyClient.Query(ctx, query, observe)
}

// Native personal sessions, the real client/worker and Datly must distinguish
// failed preflight from a POST which might already have reached the backend.
func TestUserUnsentQueryFinishesWithoutReplayAndReusesConversation(t *testing.T) {
	for _, scenario := range []struct {
		failure  string
		existing bool
	}{
		{"missing_session", false}, {"preflight_timeout", false},
		{"missing_session", true}, {"preflight_timeout", true},
		{"session_replaced", false}, {"session_replaced", true},
	} {
		t.Run(fmt.Sprintf("%s/existing=%t", scenario.failure, scenario.existing), func(t *testing.T) {
			failure := scenario.failure
			ctx := context.Background()
			core := newCoreFixture(t)
			core.sharedSubject = true
			var expired, reached atomic.Bool
			var queries atomic.Int32
			var run atomic.Value
			run.Store("")
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			base := core.server.Config.Handler
			core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/api/auth/me" && expired.Load() {
					reached.Store(true)
					if failure == "missing_session" {
						w.WriteHeader(http.StatusUnauthorized)
					} else {
						select {
						case <-r.Context().Done():
						case <-release:
						}
					}
					return
				}
				if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/conversations/conv-") {
					id := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/conversations/"), "/")[0]
					w.Header().Set("Content-Type", "application/json")
					if strings.HasSuffix(r.URL.Path, "/transcript") {
						fmt.Fprintf(w, `{"conversation":{"conversationId":%q,"turns":[{"turnId":%q,"startedByMessageId":"user-message","user":{"messageId":"user-message"},"status":"completed","assistant":{"final":{"content":"query followup"}}}]}}`, id, "native-"+run.Load().(string))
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
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					run.Store(input.RunID)
					queries.Add(1)
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, "data: {\"type\":\"RUN_STARTED\",\"threadId\":\"wire-thread\",\"runId\":%q,\"protocolVersion\":\"1.0\",\"metadata\":{\"agently\":{\"identityVersion\":\"1\",\"nativeTurnId\":%q}}}\n\n", input.RunID, "native-"+input.RunID)
					return
				}
				base.ServeHTTP(w, r)
			})
			path := filepath.Join(t.TempDir(), "personal-query.sqlite")
			root, err := sqlite.Open(ctx, path, true)
			storetest.Must(t, err)
			t.Cleanup(func() { storetest.Must(t, root.Close()) })
			storetest.Must(t, root.Migrate(ctx))
			integration := storetest.DefaultIntegration()
			integration.Name, integration.IdentityMode, integration.PrincipalID, integration.BackendURL = "personal", "slack_user", "", core.server.URL
			identities, err := root.ReconcileIntegrations(ctx, []storage.Integration{integration})
			storetest.Must(t, err)
			scoped := root.Scope(identities[0].ID)
			broker, err := agently.NewBrowserBroker(core.server.URL, "steward", nil)
			storetest.Must(t, err)
			newService := func() *Service {
				s, err := New(Options{IntegrationName: "personal", IntegrationID: identities[0].ID, PublicURL: "http://127.0.0.1:9188", Store: scoped, Broker: broker})
				storetest.Must(t, err)
				return s
			}
			service := newService()
			worker := gateway.Worker{Store: scoped, Clients: service, Policy: creationUserPolicy{service}, UserAuthentication: service, AgentID: "steward", Timing: gateway.QueryTiming{Timeout: time.Second}}
			enqueue := func(event, thread string) {
				message := storetest.Message(event, thread, "alice")
				message.ChannelID, message.Surface = "Dalice", gateway.SurfaceDirectMessage
				_, err := scoped.Enqueue(ctx, message)
				storetest.Must(t, err)
			}
			connect := func(notice *gateway.SlackOutgoingMessage) {
				flow := openFlow(t, service, signInURL(t, notice.Text))
				expired.Store(false)
				if response := flow.callback(t, flow.state, "code-"+flow.state); response.Code != http.StatusOK {
					t.Fatalf("personal sign-in failed: %d", response.Code)
				}
			}
			enqueue("initial-login", "login-root")
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			notice, err := scoped.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if notice == nil {
				t.Fatal("missing initial sign-in invitation")
			}
			connect(notice)
			storetest.Must(t, scoped.Delivered(ctx, notice.ID, "1.000001"))
			if scenario.existing {
				enqueue("initial-success", "same-thread")
				_, err = worker.Step(ctx)
				storetest.Must(t, err)
				response, err := scoped.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if response == nil || response.Kind != gateway.DeliveryResponse || response.Part != 0 || response.Format != gateway.ReplyMarkdown || !strings.HasPrefix(response.Text, "[View full response]("+core.server.URL+"/conversation/conv-") || !strings.HasSuffix(response.Text, ")") {
					t.Fatalf("missing separate link for successful initial turn: %+v", response)
				}
				storetest.Must(t, scoped.Delivered(ctx, response.ID, "1.000003"))
				body, err := scoped.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if body == nil || body.JobID != response.JobID || body.RootTS != "same-thread" || body.Kind != gateway.DeliveryResponse || body.Part != 1 || body.Format != gateway.ReplyMarkdown || body.Text != "query followup" {
					t.Fatalf("missing body for successful initial turn: %+v", body)
				}
				storetest.Must(t, scoped.Delivered(ctx, body.ID, "1.000004"))
				remaining, err := scoped.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if remaining != nil {
					t.Fatalf("initial turn left an unexpected delivery queued: %+v", remaining)
				}
			}
			beforeQueries := queries.Load()

			enqueue("unsent-query", "same-thread")
			factory := expireBeforeQueryFactory{service: service, expired: &expired}
			if failure == "session_replaced" {
				worker.Timing.Timeout = 5 * time.Second
				factory.beforeQuery = func(ctx context.Context) error {
					reached.Store(true)
					control := func(kind gateway.JobKind, event string) {
						message := storetest.Message(event, "rotation-controls", "alice")
						message.ChannelID, message.Surface, message.JobKind = "Dalice", gateway.SurfaceDirectMessage, kind
						_, err := scoped.Enqueue(ctx, message)
						storetest.Must(t, err)
						job, err := scoped.(gateway.AccountStore).ClaimAccountJob(ctx)
						storetest.Must(t, err)
						if job == nil || job.JobKind != kind {
							t.Fatalf("missing native account control: %+v", job)
						}
						storetest.Must(t, service.Account(ctx, job))
					}
					control(gateway.JobAccountLogout, "replace-query-logout")
					logout, err := scoped.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if logout == nil {
						t.Fatal("missing native logout acknowledgement")
					}
					storetest.Must(t, scoped.Delivered(ctx, logout.ID, "2.000001"))
					control(gateway.JobAccountLogin, "replace-query-login")
					replacement, err := scoped.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if replacement == nil {
						t.Fatal("missing replacement login invitation")
					}
					connect(replacement)
					storetest.Must(t, scoped.Delivered(ctx, replacement.ID, "2.000002"))
					return nil
				}
			}
			worker.Clients = factory
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err := scoped.Status(ctx, 10)
			storetest.Must(t, err)
			if !reached.Load() || queries.Load() != beforeQueries || len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "ready" || status.ConversationBindings[0].ConversationID == "" {
				t.Fatalf("unsent Query lost its established conversation: %+v", status)
			}
			conversation := status.ConversationBindings[0].ConversationID
			for _, job := range status.GatewayJobs {
				if job.ThreadTS == "rotation-controls" {
					continue
				}
				if scenario.existing && job.Outcome == "completed" {
					continue
				}
				if job.State != "completed" || job.Outcome != "not_submitted" || job.BackendSubmissionStartedAt != 0 || job.ObservationUncertain || job.Reason == "conversation_closed" {
					t.Fatalf("proven unsent Query stayed in reconciliation: %+v", job)
				}
			}
			notice, err = scoped.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if notice == nil || !strings.Contains(notice.Text, "Your question was not submitted.") || strings.Contains(notice.Text, "existing request") || strings.Contains(notice.Text, "We will check") {
				t.Fatalf("unsent Query received misleading notice: %+v", notice)
			}
			if failure == "missing_session" {
				connect(notice)
			} else {
				expired.Store(false)
			}
			storetest.Must(t, scoped.Delivered(ctx, notice.ID, "1.000002"))
			storetest.Must(t, root.Close())
			root, err = sqlite.Open(ctx, path, false)
			storetest.Must(t, err)
			storetest.Must(t, root.Recover(ctx))
			scoped = root.Scope(identities[0].ID)
			service = newService()
			worker.Store, worker.Clients, worker.Policy, worker.UserAuthentication = scoped, service, creationUserPolicy{service}, service
			if worked, err := worker.Step(ctx); worked || err != nil || queries.Load() != beforeQueries {
				t.Fatalf("restart automatically replayed unsent Query: %t %v", worked, err)
			}
			enqueue("query-followup", "same-thread")
			_, err = worker.Step(ctx)
			storetest.Must(t, err)
			status, err = scoped.Status(ctx, 10)
			storetest.Must(t, err)
			core.mu.Lock()
			creates := core.creates
			core.mu.Unlock()
			if creates != 1 || queries.Load() != beforeQueries+1 || status.ConversationBindings[0].ConversationID != conversation || status.ConversationBindings[0].State != "ready" {
				t.Fatalf("same-thread followup recreated or replayed work: creates=%d queries=%d status=%+v", creates, queries.Load(), status)
			}
		})
	}
}
