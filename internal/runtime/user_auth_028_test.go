package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type individualRuntime028 struct {
	mu         sync.Mutex
	store      authstate.Store
	principals map[string]string
	queries    map[string]int
	created    map[string]int
	identities []gateway.ExecutionIdentity
}

func (b *individualRuntime028) Resolve(_ context.Context, user, expected string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.principals[user]
	if p == "" {
		return "", gateway.ErrUserAuthenticationRequired
	}
	if expected != "" && expected != p {
		return "", gateway.ErrDenied
	}
	return p, nil
}
func (b *individualRuntime028) RequireLogin(ctx context.Context, j *gateway.GatewayJob) error {
	_, err := b.store.RequireUserAuth(ctx, authstate.RequireRequest{JobID: j.ID, SlackUserID: j.AuthorID, TicketHash: fmt.Sprintf("%064x", j.ID), NoticeText: "This question was not submitted. Sign in at https://gateway.example.test/login", ExpiresAt: time.Now().Add(10 * time.Minute)})
	return err
}
func (b *individualRuntime028) Unavailable(context.Context, *gateway.GatewayJob) error {
	return errors.New("unexpected temporary authentication failure")
}
func (b *individualRuntime028) Account(ctx context.Context, j *gateway.GatewayJob) error {
	return b.store.FinishAccount(ctx, j.ID, "Account command: "+string(j.JobKind))
}

func (b *individualRuntime028) ForIdentity(ctx context.Context, id gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	if _, err := b.Resolve(ctx, id.SlackUserID, id.PrincipalID); err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.identities = append(b.identities, id)
	b.mu.Unlock()
	return individualClient028{backend: b, user: id.SlackUserID}, nil
}

type individualClient028 struct {
	backend *individualRuntime028
	user    string
}

func (c individualClient028) CreateConversation(context.Context, gateway.CreateConversationInput) (string, error) {
	c.backend.mu.Lock()
	c.backend.created[c.user]++
	c.backend.mu.Unlock()
	return "conversation-" + c.user, nil
}
func (c individualClient028) Query(_ context.Context, q gateway.Query, _ func(gateway.Turn) error) (gateway.Turn, error) {
	c.backend.mu.Lock()
	c.backend.queries[c.user]++
	c.backend.mu.Unlock()
	return gateway.Turn{ID: q.MessageID, State: "completed", Content: "response for " + c.user}, nil
}
func (c individualClient028) ReadTurn(context.Context, string, string, func(gateway.Turn) error) (gateway.Turn, error) {
	return gateway.Turn{}, errors.New("unexpected read")
}

type individualDirectory028 struct{}

func (individualDirectory028) Channel(_ context.Context, w, id string, _ bool) (gateway.ChannelInfo, error) {
	return gateway.ChannelInfo{WorkspaceID: w, ID: id, IM: true, PeerID: strings.TrimPrefix(id, "D-")}, nil
}
func (individualDirectory028) User(_ context.Context, w, id string) (gateway.UserInfo, error) {
	return gateway.UserInfo{WorkspaceID: w, ID: id}, nil
}

type individualSender028 struct {
	delivered chan gateway.SlackOutgoingMessage
}

func (s individualSender028) Send(_ context.Context, d gateway.SlackOutgoingMessage) (string, error) {
	s.delivered <- d
	return "2.000001", nil
}
func (s individualSender028) SendStatus(_ context.Context, p gateway.GatewayJobProgress, _ string) (gateway.StatusReceipt, error) {
	if p.Target == gateway.StatusTargetAgentSession {
		return gateway.StatusReceipt{Acknowledged: true, AgentStatus: p.SessionState, SessionStatus: p.SessionState}, nil
	}
	return gateway.StatusReceipt{Acknowledged: true, SlackTS: "3.000001"}, nil
}

func TestIndividualAuthenticationDoesNotStopAnotherRuntimeUser(t *testing.T) {
	for _, mode := range []gateway.StatusMode{gateway.StatusMessage, gateway.StatusAgentSession, gateway.StatusHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
				defer cancel()
				db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "user-auth.sqlite"), true)
				storetest.Must(t, err)
				defer db.Close()
				storetest.Must(t, db.Migrate(ctx))
				identities, err := db.ReconcileIntegrations(ctx, []storage.Integration{{Name: "individual", AppID: "A", WorkspaceID: "T", BackendType: "agently", BackendURL: "https://backend.example.test", BackendAgentID: "steward", IdentityMode: "slack_user"}})
				storetest.Must(t, err)
				scope := db.Scope(identities[0].ID)
				backend := &individualRuntime028{store: scope, principals: map[string]string{"bob": "backend-bob"}, queries: map[string]int{}, created: map[string]int{}}
				resolver, err := gateway.NewChannelPolicyResolver(gateway.ChannelScope{}, gateway.AccessRules{DirectMessages: &gateway.DirectMessageRule{Enabled: true, Users: &gateway.UserRule{Scope: "workspace_members_only"}}})
				storetest.Must(t, err)
				route := gateway.Route{AppID: "A", WorkspaceID: "T", Resolver: resolver}
				sinks := make(chan gateway.EventSink, 1)
				delivered := make(chan gateway.SlackOutgoingMessage, 8)
				r := &runner.Runtime{Store: scope, Clients: backend, UserAuthentication: backend, Policy: gateway.UserPolicy{Route: route, Directory: individualDirectory028{}, Authentication: backend}, Route: route, AgentID: "steward", StatusMode: mode, Log: slog.New(slog.NewTextHandler(logWriterFunc(func(p []byte) (int, error) { t.Logf("%s", p); return len(p), nil }), nil)), Source: sourceFunc(func(ctx context.Context, s gateway.EventSink, ready func()) error {
					ready()
					sinks <- s
					<-ctx.Done()
					return nil
				}), Sender: individualSender028{delivered: delivered}}
				done := make(chan error, 1)
				go func() { done <- r.Run(ctx) }()
				var sink gateway.EventSink
				select {
				case sink = <-sinks:
				case err := <-done:
					t.Fatalf("runtime failed before admission: %v", err)
				case <-ctx.Done():
					t.Fatal("no Slack source")
				}
				message := func(event, root, user string) gateway.Message {
					m := storetest.Message(event, root, user)
					m.ChannelID = "D-" + user
					m.Surface = gateway.SurfaceDirectMessage
					return m
				}
				for _, m := range []gateway.Message{message("alice-initial", "100.1", "alice"), message("bob-ready", "101.1", "bob")} {
					result, err := sink.Accept(ctx, m)
					storetest.Must(t, err)
					if !result.Accepted {
						t.Fatal("message was not admitted")
					}
				}
				seen := map[string]gateway.SlackOutgoingMessage{}
				for len(seen) < 2 {
					select {
					case d := <-delivered:
						seen[d.ChannelID] = d
					case err := <-done:
						t.Fatalf("one user's missing session stopped runtime: %v", err)
					case <-ctx.Done():
						t.Fatal("missing authentication notice or independent response")
					}
				}
				if seen["D-alice"].Kind != gateway.DeliveryAuthenticationNotice || !strings.Contains(seen["D-alice"].Text, "not submitted") || seen["D-bob"].Kind != gateway.DeliveryResponse {
					t.Fatalf("incorrect per-user replies: %+v", seen)
				}
				// A distinct unauthenticated question in another thread replaces the
				// invitation through the real runtime/native outbox. Redelivery of
				// that same Slack event must not rotate the credential generation.
				firstJob := seen["D-alice"].JobID
				before, err := scope.UserSession(ctx, "alice")
				storetest.Must(t, err)
				again := message("alice-new-question", "102.1", "alice")
				accepted, err := sink.Accept(ctx, again)
				storetest.Must(t, err)
				if !accepted.Accepted {
					t.Fatal("second ordinary question was not admitted")
				}
				duplicate, err := sink.Accept(ctx, again)
				storetest.Must(t, err)
				if !duplicate.Duplicate {
					t.Fatal("same ordinary Slack event was not deduplicated")
				}
				select {
				case notice := <-delivered:
					if notice.ChannelID != "D-alice" || notice.Kind != gateway.DeliveryAuthenticationNotice || notice.JobID == firstJob {
						t.Fatalf("second question did not produce its own invitation: %+v", notice)
					}
				case err := <-done:
					t.Fatalf("replacement stopped runtime: %v", err)
				case <-ctx.Done():
					t.Fatal("missing replacement authentication notice")
				}
				after, err := scope.UserSession(ctx, "alice")
				storetest.Must(t, err)
				if after.Revision != before.Revision+1 {
					t.Fatal("new question or duplicate changed the wrong credential generation")
				}
				old, err := scope.LoginAttempt(ctx, authstate.Selector{TicketHash: fmt.Sprintf("%064x", firstJob)})
				storetest.Must(t, err)
				if old == nil || old.State != "failed" {
					t.Fatal("new question retained the previous invitation")
				}
				backend.mu.Lock()
				aliceCalls, bobCalls := backend.queries["alice"], backend.queries["bob"]
				backend.principals["alice"] = "backend-alice"
				backend.mu.Unlock()
				if aliceCalls != 0 || bobCalls != 1 {
					t.Fatalf("missing login reached backend or blocked Bob: alice=%d bob=%d", aliceCalls, bobCalls)
				}
				followup := message("alice-after-login", "100.1", "alice")
				followup.MessageTS = "100.2"
				_, err = sink.Accept(ctx, followup)
				storetest.Must(t, err)
				select {
				case d := <-delivered:
					if d.ChannelID != "D-alice" || !strings.Contains(d.Text, "response for alice") {
						t.Fatalf("unexpected post-login response: %+v", d)
					}
				case err := <-done:
					t.Fatalf("runtime stopped after login: %v", err)
				case <-ctx.Done():
					t.Fatal("new authenticated message did not complete")
				}
				backend.mu.Lock()
				aliceCalls = backend.queries["alice"]
				created := backend.created["alice"]
				backend.mu.Unlock()
				if aliceCalls != 1 || created != 1 {
					t.Fatal("initial unsubmitted question was replayed after login")
				}
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})

		})
	}
}
