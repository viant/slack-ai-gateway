package retention_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/retention"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestNativeResumeAfterRestartAndIntegrationRemovalKeepsClosureNotices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "retention.sqlite")
	root, err := sqlite.Open(ctx, path, true)
	storetest.Must(t, err)
	t.Cleanup(func() {
		if root != nil {
			storetest.Must(t, root.Close())
		}
	})
	storetest.Must(t, root.Migrate(ctx))
	integrationID := storetest.RegisterDefault(t, root)
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)")
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, db.Close()) })
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	result, err := db.ExecContext(ctx, `INSERT INTO conversation_binding
		(integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,
		gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,
		backend_protocol_messages,backend_protocol_state,created_at,updated_at,last_activity_at)
		VALUES (?,'C','old-thread','old-backend','shared_channel','shared','shared','ready',
		'[{"role":"user","content":"old body"}]','{"old":true}',?,?,?)`, integrationID, old, old, old)
	storetest.Must(t, err)
	bindingID, err := result.LastInsertId()
	storetest.Must(t, err)
	// A stuck execution must expire on age too; no backend call resolves it.
	_, err = db.ExecContext(ctx, `INSERT INTO gateway_job
		(gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,
		slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_text,
		prompt_has_attachments,gateway_execution_state,created_at,gateway_execution_updated_at,gateway_status_updated_at)
		VALUES ('old-request',?,?,'old-event','C','old-thread','1.000001','alice','old prompt',
		0,'querying',?,?,?)`, integrationID, bindingID, old, old, old)
	storetest.Must(t, err)
	p := gateway.DefaultRetentionPolicy("default")
	p.Enabled = true
	c := gateway.RetentionCandidate{Kind: gateway.RetentionConversation, IntegrationName: p.Name,
		IntegrationID: integrationID, BindingID: bindingID, At: old,
		Thread: gateway.PhysicalThreadKey{AppID: "A", WorkspaceID: "T", ChannelID: "C", RootTS: "old-thread"}}
	begun, err := root.Scope(0).(gateway.RetentionStore).BeginRetention(ctx, c, []gateway.RetentionPolicy{p}, time.Now())
	storetest.Must(t, err)
	if !begun {
		t.Fatal("old context was not durably retired")
	}
	storetest.Must(t, root.Close())
	root, err = sqlite.Open(ctx, path, true)
	storetest.Must(t, err)
	storetest.Must(t, root.Migrate(ctx))
	maintenance := retention.New(root, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	storetest.Must(t, maintenance.Prepare(ctx))
	if !maintenance.HasWork() {
		t.Fatal("missing configuration discarded an interrupted purge")
	}
	// Match production startup: install retirement before reconciling identities.
	_, err = root.ReconcileIntegrations(ctx, nil)
	storetest.Must(t, err)
	// Simulate an already-admitted local notice. It has no backend binding and
	// remains deliverable while the old bound context is removed.
	_, err = db.ExecContext(ctx, `INSERT INTO gateway_job
		(gateway_request_id,integration_id,slack_event_id,slack_channel_id,slack_thread_root_message_id,
		slack_prompt_message_id,slack_prompt_author_id,prompt_text,prompt_has_attachments,
		gateway_execution_state,slack_progress_state,created_at,gateway_execution_updated_at,
		gateway_status_updated_at,gateway_execution_finished_at)
		VALUES ('local-notice',?,'notice-event','C','old-thread','2.000001','alice','new prompt',
		0,'completed','skipped',?,?,?,?)`, integrationID, old, old, old, old)
	storetest.Must(t, err)
	storetest.Must(t, maintenance.RunResumes(ctx))
	var state, messages, protocolState string
	var backend sql.NullString
	var deleted sql.NullTime
	storetest.Must(t, db.QueryRowContext(ctx, `SELECT gateway_binding_state,backend_conversation_id,
		backend_protocol_messages,backend_protocol_state,retention_deleted_at FROM conversation_binding WHERE id=?`, bindingID).
		Scan(&state, &backend, &messages, &protocolState, &deleted))
	if state != "closed" || backend.Valid || messages != "[]" || protocolState != "{}" || !deleted.Valid {
		t.Fatalf("unfinished anchor: state=%s backend=%v messages=%s protocol=%s deleted=%v", state, backend.Valid, messages, protocolState, deleted.Valid)
	}
	var boundJobs, notices int
	storetest.Must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=?", bindingID).Scan(&boundJobs))
	storetest.Must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM gateway_job WHERE slack_event_id='notice-event' AND conversation_binding_id IS NULL").Scan(&notices))
	if boundJobs != 0 || notices != 1 || maintenance.HasWork() {
		t.Fatalf("bound jobs=%d notices=%d maintenance=%v", boundJobs, notices, maintenance.HasWork())
	}
}
