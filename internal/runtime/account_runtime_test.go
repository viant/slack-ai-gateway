package runtime_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestRuntimeAccountIntakeNativeOutboxAndDuplicate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "account.sqlite"), true)
		storetest.Must(t, err)
		defer db.Close()
		storetest.Must(t, db.Migrate(ctx))
		ids, err := db.ReconcileIntegrations(ctx, []storage.Integration{{Name: "personal", AppID: "A", WorkspaceID: "T", BackendType: "agently", BackendURL: "https://backend.example.test", BackendAgentID: "steward", IdentityMode: "slack_user"}})
		storetest.Must(t, err)
		scope := db.Scope(ids[0].ID)
		backend := &individualRuntime028{store: scope, principals: map[string]string{}, queries: map[string]int{}, created: map[string]int{}}
		resolver, err := gateway.NewChannelPolicyResolver(gateway.ChannelScope{}, gateway.AccessRules{DirectMessages: &gateway.DirectMessageRule{Enabled: true, Users: &gateway.UserRule{Scope: "workspace_members_only"}}})
		storetest.Must(t, err)
		route := gateway.Route{AppID: "A", WorkspaceID: "T", Resolver: resolver}
		sinks := make(chan gateway.EventSink, 1)
		delivered := make(chan gateway.SlackOutgoingMessage, 8)
		r := &runner.Runtime{Store: scope, Clients: backend, UserAuthentication: backend, Policy: gateway.UserPolicy{Route: route, Directory: individualDirectory028{}, Authentication: backend}, Route: route, AgentID: "steward", StatusMode: gateway.StatusHybrid, Sender: individualSender028{delivered: delivered}, Source: sourceFunc(func(ctx context.Context, s gateway.EventSink, ready func()) error {
			ready()
			sinks <- s
			<-ctx.Done()
			return nil
		})}
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		var sink gateway.EventSink
		select {
		case sink = <-sinks:
		case err := <-done:
			t.Fatalf("startup: %v", err)
		case <-ctx.Done():
			t.Fatal("source timeout")
		}
		for n, command := range []string{"!account login", "!account status", "!account logout", "!account invalid"} {
			m := storetest.Message(command, "100.1", "alice")
			m.Surface, m.ChannelID, m.Text = gateway.SurfaceDirectMessage, "D-alice", command
			m.MessageTS = time.Unix(int64(100+n), 0).Format(time.RFC3339)
			result, err := sink.Accept(ctx, m)
			storetest.Must(t, err)
			if !result.Accepted {
				t.Fatal("control not accepted")
			}
			duplicate, err := sink.Accept(ctx, m)
			storetest.Must(t, err)
			if !duplicate.Duplicate {
				t.Fatal("duplicate control not deduplicated")
			}
			select {
			case d := <-delivered:
				if d.Kind != gateway.DeliveryAuthenticationNotice || d.Part >= 0 || d.Format != gateway.ReplyPlain || !strings.Contains(d.Text, "account") {
					t.Fatalf("invalid account result: %+v", d)
				}
			case err := <-done:
				t.Fatalf("account stopped runtime: %v", err)
			case <-ctx.Done():
				t.Fatalf("no result for %s", command)
			}
		}
		backend.mu.Lock()
		calls := len(backend.queries) + len(backend.created) + len(backend.identities)
		backend.mu.Unlock()
		if calls != 0 {
			t.Fatal("account command reached model or conversation creation")
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
