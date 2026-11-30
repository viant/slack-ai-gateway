package cli

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestDisplayNameReconciliationPreservesSessionAndSubmittedBinding(t *testing.T) {
	ctx := context.Background()
	c, err := config.Load(filepath.Join("..", "..", "examples", "gateway.user-oauth.example.yaml"))
	storetest.Must(t, err)
	c.Integrations[0].DisplayName = "Original presentation 035"
	topology, err := c.Topology()
	storetest.Must(t, err)
	root, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "display-name.sqlite"), true)
	storetest.Must(t, err)
	defer root.Close()
	storetest.Must(t, root.Migrate(ctx))
	wanted := integrationIdentity(topology[0])
	registered, err := root.ReconcileIntegrations(ctx, []storage.Integration{wanted})
	storetest.Must(t, err)
	scope := root.Scope(registered[0].ID)
	message := storetest.Message("login", "login", "alice")
	message.AppID, message.WorkspaceID, message.ChannelID, message.Surface = wanted.AppID, wanted.WorkspaceID, "D-alice", gateway.SurfaceDirectMessage
	_, err = scope.Enqueue(ctx, message)
	storetest.Must(t, err)
	job, err := scope.ClaimJob(ctx)
	storetest.Must(t, err)
	if job == nil {
		t.Fatal("missing native sign-in question")
	}
	invitation, err := scope.RequireUserAuth(ctx, authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", TicketHash: strings.Repeat("a", 64), NoticeText: "Sign in", ExpiresAt: time.Now().Add(10 * time.Minute)})
	storetest.Must(t, err)
	if invitation == nil || invitation.Attempt == nil {
		t.Fatal("missing native sign-in invitation")
	}
	attempt := invitation.Attempt
	_, err = scope.ClaimLogin(ctx, attempt.ID, strings.Repeat("b", 64))
	storetest.Must(t, err)
	storetest.Must(t, scope.SetLoginState(ctx, attempt.ID, strings.Repeat("b", 64), strings.Repeat("c", 64)))
	_, err = scope.ConsumeLogin(ctx, strings.Repeat("c", 64), strings.Repeat("b", 64))
	storetest.Must(t, err)
	storetest.Must(t, scope.FinishLogin(ctx, attempt.ID, attempt.SessionRevision, "subject-alice", "native-session-035", "Slack Alice"))
	message.EventID, message.RootTS, message.MessageTS = "running", "running", "running"
	_, err = scope.Enqueue(ctx, message)
	storetest.Must(t, err)
	job, err = scope.ClaimJob(ctx)
	storetest.Must(t, err)
	if job == nil || job.EventID != "running" {
		t.Fatal("missing native running question")
	}
	binding, err := scope.BindJob(ctx, job.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"})
	storetest.Must(t, err)
	storetest.Must(t, scope.BeginCreate(ctx, binding.ID))
	storetest.Must(t, scope.SetConversation(ctx, binding.ID, "conversation-035"))
	storetest.Must(t, scope.BeginQuery(ctx, job.ID))
	beforeSession, err := scope.UserSession(ctx, "alice")
	storetest.Must(t, err)
	beforeBinding, err := scope.GetBinding(ctx, message.ThreadKey)
	storetest.Must(t, err)

	c.Integrations[0].DisplayName = "  Updated presentation 035  "
	topology, err = c.Topology()
	storetest.Must(t, err)
	if topology[0].DisplayName != "Updated presentation 035" || !reflect.DeepEqual(integrationIdentity(topology[0]), wanted) {
		t.Fatal("presentation name changed the persisted integration identity")
	}
	updated, err := root.ReconcileIntegrations(ctx, []storage.Integration{integrationIdentity(topology[0])})
	storetest.Must(t, err)
	if len(updated) != 1 || updated[0].ID != registered[0].ID || !updated[0].Active {
		t.Fatal("changing only display_name replaced the active assignment")
	}
	scope = root.Scope(updated[0].ID)
	afterSession, err := scope.UserSession(ctx, "alice")
	storetest.Must(t, err)
	afterBinding, err := scope.GetBinding(ctx, message.ThreadKey)
	storetest.Must(t, err)
	if !reflect.DeepEqual(afterSession, beforeSession) || !reflect.DeepEqual(afterBinding, beforeBinding) {
		t.Fatal("changing only display_name changed the ready credential or submitted conversation")
	}
	view, err := scope.Status(ctx, 10)
	storetest.Must(t, err)
	if len(view.GatewayJobs) != 2 || view.GatewayJobs[0].ID != job.ID || view.GatewayJobs[0].State != "querying" || view.GatewayJobs[0].BackendSubmissionStartedAt == 0 || view.GatewayJobs[0].GatewayRequestID != job.GatewayRequestID {
		t.Fatal("changing only display_name changed the original submitted request")
	}
	encoded, err := json.Marshal(view)
	storetest.Must(t, err)
	if strings.Contains(string(encoded), "Original presentation 035") || strings.Contains(string(encoded), "Updated presentation 035") {
		t.Fatal("presentation name leaked into persisted operator metadata")
	}
}
