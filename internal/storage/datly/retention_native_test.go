package datly_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func retentionNativeContentAndContext(t *testing.T, driver string) {
	f := newRetentionFixture(t, driver)
	ctx := context.Background()
	original, jobID, binding := f.turn(t, "retention-native", "native-thread", false)
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", old, jobID)
	storetest.Must(t, err)
	_, err = f.db.Exec("UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
	storetest.Must(t, err)
	_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, jobID)
	storetest.Must(t, err)
	root := f.root.Scope(0).(gateway.RetentionStore)
	page, err := root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionContent, Name: "retention", Cutoff: time.Now().Add(-7 * 24 * time.Hour), Limit: 10})
	storetest.Must(t, err)
	if len(page.Candidates) != 1 {
		t.Fatalf("content candidates=%+v", page)
	}
	c := page.Candidates[0]
	for n := 0; n < 3; n++ {
		result, e := root.RetentionStep(ctx, c, 1, time.Now())
		storetest.Must(t, e)
		var bodies int
		storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_text IS NOT NULL", jobID).Scan(&bodies))
		t.Logf("content step%d result=%+v remaining=%d", n, result, bodies)
		if result.Rows > 1 {
			t.Fatal("content budget exceeded")
		}
		if result.Done {
			break
		}
		if n == 2 {
			t.Fatal("content did not finish")
		}
	}
	var cleared bool
	storetest.Must(t, f.db.QueryRow("SELECT prompt_text IS NULL AND gateway_execution_result_text IS NULL AND content_purged_at IS NOT NULL FROM gateway_job WHERE id=?", jobID).Scan(&cleared))
	if !cleared {
		t.Fatal("content marker/body missing")
	}
	inserted, err := f.store.Enqueue(ctx, original)
	storetest.Must(t, err)
	if inserted {
		t.Fatal("soft cleanup lost deduplication")
	}
	page, err = root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionConversation, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10})
	storetest.Must(t, err)
	if len(page.Candidates) != 1 {
		t.Fatalf("conversation candidates=%+v", page)
	}
	c = page.Candidates[0]
	p := gateway.DefaultRetentionPolicy("retention")
	p.Enabled = true
	begun, err := root.BeginRetention(ctx, c, []gateway.RetentionPolicy{p}, time.Now())
	storetest.Must(t, err)
	if !begun {
		t.Fatal("context was not marked")
	}
	var startedBefore, startedAfter time.Time
	storetest.Must(t, f.db.QueryRow("SELECT retention_delete_started_at FROM conversation_binding WHERE id=?", c.BindingID).Scan(&startedBefore))
	// Simulate an unknown Begin outcome: the caller retries the original
	// candidate after its transaction committed, with no policy remaining.
	begun, err = root.BeginRetention(ctx, c, nil, time.Now())
	storetest.Must(t, err)
	if !begun {
		t.Fatal("retry did not resume the original durable anchor")
	}
	storetest.Must(t, f.db.QueryRow("SELECT retention_delete_started_at FROM conversation_binding WHERE id=?", c.BindingID).Scan(&startedAfter))
	if !startedBefore.Equal(startedAfter) {
		t.Fatal("retry replaced the original retention marker")
	}
	c.Kind = gateway.RetentionResume
	for n := 0; n < 15; n++ {
		result, e := root.RetentionStep(ctx, c, 1, time.Now())
		storetest.Must(t, e)
		if result.Rows > 1 {
			t.Fatal("context budget exceeded")
		}
		if result.Done {
			break
		}
		if n == 14 {
			t.Fatal("context did not finish")
		}
	}
	var count int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=?", binding.ID).Scan(&count))
	if count != 0 {
		t.Fatal("bound jobs survived")
	}
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM conversation_binding WHERE id=? AND gateway_binding_state='closed' AND retention_delete_started_at IS NOT NULL AND retention_deleted_at IS NOT NULL AND backend_conversation_id IS NULL AND backend_protocol_messages='[]' AND backend_protocol_state='{}'", binding.ID).Scan(&count))
	if count != 1 {
		t.Fatal("closed tombstone missing")
	}
	c.Kind = gateway.RetentionConversation
	begun, err = root.BeginRetention(ctx, c, nil, time.Now())
	storetest.Must(t, err)
	if begun {
		t.Fatal("completed anchor was resumed")
	}
}

func retentionNativeTechnicalSendingAndLoginFence(t *testing.T, driver string) {
	f := newRetentionFixture(t, driver)
	ctx := context.Background()
	account031Enqueue(t, f.store, "old-account", "account-thread", "alice", gateway.JobAccountStatus)
	job := account031Claim(t, f.store, gateway.JobAccountStatus)
	storetest.Must(t, f.store.(gateway.AccountStore).FinishAccount(ctx, job.ID, "account result"))
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", old, job.ID)
	storetest.Must(t, err)
	root := f.root.Scope(0).(gateway.RetentionStore)
	scan := gateway.RetentionScan{Kind: gateway.RetentionTechnical, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10}
	page, err := root.RetentionCandidates(ctx, scan)
	storetest.Must(t, err)
	if len(page.Candidates) != 1 {
		t.Fatalf("technical candidates=%+v", page)
	}
	candidate := page.Candidates[0]
	sending, err := f.store.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if sending == nil {
		t.Fatal("missing account reply")
	}
	result, err := root.RetentionStep(ctx, candidate, 1, time.Now())
	storetest.Must(t, err)
	if result.Rows != 0 {
		t.Fatal("technical cleanup erased an active send")
	}
	storetest.Must(t, f.store.Delivered(ctx, sending.ID, "200.000003"))
	_, err = f.db.Exec("INSERT INTO backend_user_session(id,integration_id,slack_user_id,session_value,session_state,created_at,updated_at) VALUES(1000,?,'alice','synthetic-session','ready',?,?)", candidate.IntegrationID, old, old)
	storetest.Must(t, err)
	_, err = f.db.Exec("INSERT INTO backend_login_attempt(backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(1000,?,0,'synthetic-ticket','pending',?,?,?)", job.ID, time.Now().Add(time.Hour), old, old)
	storetest.Must(t, err)
	page, err = root.RetentionCandidates(ctx, scan)
	storetest.Must(t, err)
	if len(page.Candidates) != 0 {
		t.Fatal("live login attempt was eligible")
	}
	_, err = f.db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE job_id=?", old, job.ID)
	storetest.Must(t, err)
	for n := 0; n < 8; n++ {
		result, err = root.RetentionStep(ctx, candidate, 1, time.Now())
		storetest.Must(t, err)
		if result.Rows > 1 {
			t.Fatal("technical budget exceeded")
		}
		if result.Done {
			break
		}
		if n == 7 {
			t.Fatal("technical cleanup did not finish")
		}
	}
	var count int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=?", job.ID).Scan(&count))
	if count != 0 {
		t.Fatal("old technical job survived")
	}
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM backend_user_session WHERE id=1000 AND session_value='synthetic-session' AND session_state='ready'").Scan(&count))
	if count != 1 {
		t.Fatal("technical cleanup changed the linked account")
	}
}

func retentionNativeUnboundPublicationAndQueuedNotice(t *testing.T, driver string) {
	f := newRetentionFixture(t, driver)
	ctx := context.Background()
	_, boundID, binding := f.turn(t, "context-first", "queued-thread", false)
	queued := storetest.Message("queued-before-retire", "queued-thread", "alice")
	queued.StatusMode = gateway.StatusHybrid
	accepted, err := f.store.Enqueue(ctx, queued)
	storetest.Must(t, err)
	if !accepted {
		t.Fatal("queued prompt missing")
	}
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	_, err = f.db.Exec("UPDATE gateway_job SET gateway_execution_state='querying',gateway_execution_finished_at=NULL,backend_poll_ready=0 WHERE id=?", boundID)
	storetest.Must(t, err)
	_, err = f.db.Exec("UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
	storetest.Must(t, err)
	root := f.root.Scope(0).(gateway.RetentionStore)
	page, err := root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionConversation, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10})
	storetest.Must(t, err)
	if len(page.Candidates) != 1 {
		t.Fatal("old context candidate missing")
	}
	c := page.Candidates[0]
	p := gateway.DefaultRetentionPolicy("retention")
	p.Enabled = true
	begun, err := root.BeginRetention(ctx, c, []gateway.RetentionPolicy{p}, time.Now())
	storetest.Must(t, err)
	if !begun {
		t.Fatal("old context not marked")
	}
	worked, err := f.worker.Step(ctx)
	storetest.Must(t, err)
	if !worked || len(f.inputs()) != 1 {
		t.Fatal("queued prompt was blocked by old FIFO or reached backend")
	}
	notice, err := f.store.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if notice == nil || notice.ContextOwned {
		t.Fatal("closed-thread notice was blocked or context-owned")
	}
	storetest.Must(t, f.store.Delivered(ctx, notice.ID, "200.000009"))
	c.Kind = gateway.RetentionResume
	for n := 0; n < 12; n++ {
		r, e := root.RetentionStep(ctx, c, 1, time.Now())
		storetest.Must(t, e)
		if r.Done {
			break
		}
		if n == 11 {
			t.Fatal("purge did not finish")
		}
	}
	var count int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_agent_session_publication WHERE slack_thread_root_message_id='queued-thread'").Scan(&count))
	if count != 0 {
		t.Fatal("unbound source publication survived forever")
	}
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE slack_event_id='queued-before-retire' AND conversation_binding_id IS NULL AND gateway_execution_reason='conversation_closed'").Scan(&count))
	if count != 1 {
		t.Fatal("purge removed the fresh unbound closed notice")
	}
}

func retentionNativePhysicalRowBudget(t *testing.T, driver string) {
	f := newRetentionFixture(t, driver)
	ctx := context.Background()
	_, jobID, binding := f.turn(t, "wide-context", "wide-thread", true)
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	tx, err := f.db.BeginTx(ctx, nil)
	storetest.Must(t, err)
	for n := 1; n <= 205; n++ {
		_, attachmentErr := tx.Exec("INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,created_at,updated_at) VALUES(?,?,?,'retained-file',?,?)", jobID, n, fmt.Sprintf("F-%d", n), old, old)
		storetest.Must(t, attachmentErr)
		r, e := tx.Exec("INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,created_at,updated_at) VALUES(?,?,'old body','delivered',?,?)", jobID, n, old, old)
		storetest.Must(t, e)
		id, e := r.LastInsertId()
		storetest.Must(t, e)
		_, e = tx.Exec("INSERT INTO slack_delivery_resolution(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at) VALUES(?,'delivered',0,?)", id, old)
		storetest.Must(t, e)
	}
	_, err = tx.Exec("UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
	storetest.Must(t, err)
	storetest.Must(t, tx.Commit())
	root := f.root.Scope(0).(gateway.RetentionStore)
	page, err := root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionConversation, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 1})
	storetest.Must(t, err)
	c := page.Candidates[0]
	p := gateway.DefaultRetentionPolicy("retention")
	p.Enabled = true
	begun, err := root.BeginRetention(ctx, c, []gateway.RetentionPolicy{p}, time.Now())
	storetest.Must(t, err)
	if !begun {
		t.Fatal("wide context not marked")
	}
	c.Kind = gateway.RetentionResume
	total := func() int {
		sum := 0
		for _, table := range []string{"gateway_job", "gateway_job_attachment", "slack_outgoing_message", "slack_delivery_resolution", "slack_delivery_attempt", "backend_login_attempt", "slack_agent_session_publication", "conversation_binding"} {
			var n int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
			sum += n
		}
		return sum
	}
	for n := 0; n < 20; n++ {
		before := total()
		r, e := root.RetentionStep(ctx, c, 100, time.Now())
		storetest.Must(t, e)
		removed := before - total()
		if removed > 100 || r.Rows > 100 {
			t.Fatalf("hidden cascade exceeded physical row budget: removed=%d reported=%d", removed, r.Rows)
		}
		if r.Done {
			if removed+1 > 100 {
				t.Fatal("final metadata exceeded budget")
			}
			return
		}
	}
	t.Fatal("bounded context cleanup did not finish")
}

func TestRetentionNative(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				run  func(*testing.T, string)
			}{
				{"ContentAndContext", retentionNativeContentAndContext},
				{"TechnicalSendingAndLoginFence", retentionNativeTechnicalSendingAndLoginFence},
				{"UnboundPublicationAndQueuedNotice", retentionNativeUnboundPublicationAndQueuedNotice},
				{"PhysicalRowBudget", retentionNativePhysicalRowBudget},
				{"ForeignOptout", retentionNativeForeignOptout},
			} {
				t.Run(tc.name, func(t *testing.T) { tc.run(t, driver) })
			}
		})
	}
}

func retentionNativeForeignOptout(t *testing.T, driver string) {
	f := newRetentionFixture(t, driver)
	ctx := context.Background()
	_, jobID, _ := f.turn(t, "foreign-policy", "foreign-thread", false)
	old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
	_, err := f.db.Exec("UPDATE gateway_job SET conversation_binding_id=NULL,gateway_execution_finished_at=? WHERE id=?", old, jobID)
	storetest.Must(t, err)
	root := f.root.Scope(0).(gateway.RetentionStore)
	scan := gateway.RetentionScan{Kind: gateway.RetentionTechnical, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10}
	page, err := root.RetentionCandidates(ctx, scan)
	storetest.Must(t, err)
	if len(page.Candidates) != 1 {
		t.Fatalf("missing initial technical candidate: %+v", page)
	}
	candidate := page.Candidates[0]
	inserted, err := f.db.Exec("INSERT INTO integration(name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,backend_identity_mode,created_at,updated_at) SELECT 'foreign-optout',0,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,backend_identity_mode,created_at,updated_at FROM integration WHERE id=?", candidate.IntegrationID)
	storetest.Must(t, err)
	foreignID, err := inserted.LastInsertId()
	storetest.Must(t, err)
	_, err = f.db.Exec("UPDATE slack_agent_session_publication SET initial_integration_id=? WHERE status_source_job_id=?", foreignID, jobID)
	storetest.Must(t, err)
	page, err = root.RetentionCandidates(ctx, scan)
	storetest.Must(t, err)
	if len(page.Candidates) != 0 {
		t.Fatal("technical cleanup admitted an opted-out publication owner")
	}
	result, err := root.RetentionStep(ctx, candidate, 100, time.Now())
	storetest.Must(t, err)
	if result.Rows != 0 {
		t.Fatal("stale candidate modified a foreign opted-out publication graph")
	}
	var count int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_agent_session_publication WHERE initial_integration_id=?", foreignID).Scan(&count))
	if count != 1 {
		t.Fatal("foreign opted-out publication was deleted")
	}
}
