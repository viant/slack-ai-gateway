package datly_test

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage/mysql"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// This correctness companion uses the actual intake, AG-UI SDK, native store
// graphs and recovery path. Each variant gets a new owned MySQL database; no
// benchmark dataset, application database or production configuration is used.
func TestRetentionMySQLIndexContract(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL index contract")
	}
	if os.Getenv("SLACK_AI_GATEWAY_MYSQL_TEST_DSN") == "" {
		t.Skip("set SLACK_AI_GATEWAY_MYSQL_TEST_DSN for an isolated administrative connection")
	}
	for _, variant := range mysqlIndexVariants {
		t.Run(variant.Name, func(t *testing.T) {
			f := newRetentionFixture(t, "mysql")
			mysqlIndexApplyVariant(t, f.db, variant)
			ctx := t.Context()
			original, jobID, binding := f.turn(t, "index-original", "index-old-thread", true)
			_, unrelatedID, unrelated := f.turn(t, "index-unrelated", "index-other-thread", false)
			now := time.Now().UTC().Truncate(time.Millisecond)
			old := now.Add(-90 * 24 * time.Hour)
			// Delivered parts have deliberately different id/index ordering, so a
			// valid alternate index must not change which bodies a chunk clears.
			for _, index := range []int{31, 4, 25, 2, 70, 8, 100} {
				r, err := f.db.ExecContext(ctx, `INSERT INTO slack_outgoing_message
(job_id,slack_message_index,slack_message_text,slack_delivery_state,created_at,updated_at)
VALUES (?,?,'extra delivered response','delivered',?,?)`, jobID, index, old, old)
				storetest.Must(t, err)
				partID, err := r.LastInsertId()
				storetest.Must(t, err)
				_, err = f.db.ExecContext(ctx, `INSERT INTO slack_delivery_resolution
(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at)
VALUES (?,'delivered',0,?)`, partID, old)
				storetest.Must(t, err)
			}
			_, err := f.db.ExecContext(ctx, "UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", old, jobID)
			storetest.Must(t, err)
			_, err = f.db.ExecContext(ctx, "UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, jobID)
			storetest.Must(t, err)
			retention := f.root.(gateway.RetentionStore)
			page, err := retention.RetentionCandidates(ctx, gateway.RetentionScan{
				Kind: gateway.RetentionContent, Name: "retention", Cutoff: now.Add(-7 * 24 * time.Hour), Limit: 10,
			})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 || page.Candidates[0].JobID != jobID {
				t.Fatalf("soft retention selected unexpected jobs: %+v", page)
			}
			mysqlIndexContractDrain(t, f, retention, page.Candidates[0], 3)
			var cleared bool
			storetest.Must(t, f.db.QueryRowContext(ctx, `SELECT prompt_text IS NULL AND gateway_execution_result_text IS NULL
AND content_purged_at IS NOT NULL AND NOT EXISTS
(SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=gateway_job.id AND o.slack_message_text IS NOT NULL)
FROM gateway_job WHERE id=?`, jobID).Scan(&cleared))
			if !cleared {
				t.Fatal("soft cleanup did not clear every delivered body and mark the job")
			}
			inserted, err := f.store.Enqueue(ctx, original)
			storetest.Must(t, err)
			if inserted {
				t.Fatal("soft cleanup lost event deduplication")
			}
			_, _, continued := f.turn(t, "index-followup", "index-old-thread", false)
			inputs := f.inputs()
			if len(inputs) != 3 || continued.ID != binding.ID || continued.ConversationID != binding.ConversationID || inputs[2].ThreadID != inputs[0].ThreadID || len(inputs[2].Messages) != 3 || !strings.Contains(string(inputs[2].State), "9007199254740993") {
				t.Fatal("soft cleanup lost native AG-UI continuation or its opaque state")
			}
			if string(inputs[2].Messages[0].Content) != `"Prompt index-original"` || string(inputs[2].Messages[1].Content) != `"The mouse helped the baker."` {
				t.Fatal("soft cleanup changed retained AG-UI message history")
			}
			_, err = f.db.ExecContext(ctx, "UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
			storetest.Must(t, err)
			page, err = retention.RetentionCandidates(ctx, gateway.RetentionScan{
				Kind: gateway.RetentionConversation, Name: "retention", Cutoff: now.Add(-60 * 24 * time.Hour), Limit: 10,
			})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 || page.Candidates[0].BindingID != binding.ID {
				t.Fatalf("hard retention selected unexpected contexts: %+v", page)
			}
			candidate := page.Candidates[0]
			policy := gateway.DefaultRetentionPolicy("retention")
			policy.Enabled = true
			begun, err := retention.BeginRetention(ctx, candidate, []gateway.RetentionPolicy{policy}, now)
			storetest.Must(t, err)
			if !begun {
				t.Fatal("hard cleanup did not persist its retirement anchor")
			}
			candidate.Kind = gateway.RetentionResume
			partial := mysqlIndexContractStep(t, f, retention, candidate, 1, now)
			if partial.Done || partial.Rows != 1 {
				t.Fatalf("fixture did not stop during a bounded partial deletion: %+v", partial)
			}
			var started time.Time
			var liveJobs int
			storetest.Must(t, f.db.QueryRowContext(ctx, "SELECT retention_delete_started_at FROM conversation_binding WHERE id=?", binding.ID).Scan(&started))
			storetest.Must(t, f.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=?", binding.ID).Scan(&liveJobs))
			if liveJobs != 2 {
				t.Fatal("first retention chunk skipped the resolution dependency phase")
			}
			mysqlIndexContractReopen(t, f, candidate.IntegrationID)
			retention = f.root.(gateway.RetentionStore)
			page, err = retention.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionResume, Limit: 10})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 || page.Candidates[0].BindingID != binding.ID || !page.Candidates[0].At.Equal(started) {
				t.Fatalf("restart lost the durable partial deletion anchor: %+v", page)
			}
			// Once started, recovery follows durable state even when the original
			// retention policy is no longer configured.
			candidate = page.Candidates[0]
			candidate.Kind = gateway.RetentionConversation
			begun, err = retention.BeginRetention(ctx, candidate, nil, time.Now())
			storetest.Must(t, err)
			if !begun {
				t.Fatal("restart could not resume deletion without the old configuration")
			}
			candidate.Kind = gateway.RetentionResume
			mysqlIndexContractDrain(t, f, retention, candidate, 3)
			var tombstone bool
			storetest.Must(t, f.db.QueryRowContext(ctx, `SELECT gateway_binding_state='closed'
AND retention_delete_started_at IS NOT NULL AND retention_deleted_at IS NOT NULL
AND backend_conversation_id IS NULL AND backend_protocol_messages='[]' AND backend_protocol_state='{}'
FROM conversation_binding WHERE id=?`, binding.ID).Scan(&tombstone))
			if !tombstone {
				t.Fatal("hard cleanup did not leave the closed native tombstone")
			}
			var leftovers int
			storetest.Must(t, f.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=?", binding.ID).Scan(&leftovers))
			if leftovers != 0 {
				t.Fatal("hard cleanup retained jobs from the deleted context")
			}
			storetest.Must(t, f.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM slack_agent_session_publication WHERE slack_channel_id=? AND slack_thread_root_message_id=?", original.ChannelID, original.RootTS).Scan(&leftovers))
			if leftovers != 0 {
				t.Fatal("hard cleanup retained the deleted context's publication")
			}
			closed := storetest.Message("index-after-close", original.RootTS, "alice")
			closed.StatusMode = gateway.StatusHybrid
			accepted, err := (gateway.Intake{Store: f.store, StatusMode: gateway.StatusHybrid, Route: storetest.Route("A", "T", "C")}).Accept(ctx, closed)
			storetest.Must(t, err)
			if !accepted.Accepted || accepted.Duplicate {
				t.Fatal("closed-thread prompt did not enter the native notice path")
			}
			acknowledgeTerminationStatuses(t, f.store, "urgent", time.Now())
			worked, err := f.worker.Step(ctx)
			storetest.Must(t, err)
			if worked || len(f.inputs()) != 3 {
				t.Fatal("closed-thread intake created backend work instead of its immediate local notice")
			}
			notice, err := f.store.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if notice == nil || notice.ContextOwned || notice.RootTS != original.RootTS || notice.Text != gateway.ConversationClosureNotice("conversation_closed", false, "") {
				t.Fatalf("closed-thread notice was lost or acquired context ownership: %+v", notice)
			}
			storetest.Must(t, f.store.Delivered(ctx, notice.ID, "200.000099"))
			var unrelatedIntact bool
			storetest.Must(t, f.db.QueryRowContext(ctx, `SELECT j.prompt_text='Prompt index-unrelated'
AND j.gateway_execution_result_text='The mouse helped the baker.' AND j.content_purged_at IS NULL
AND b.gateway_binding_state='ready' AND b.backend_conversation_id=?
AND EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_message_text IS NOT NULL AND o.slack_delivery_state='delivered')
FROM gateway_job j JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE j.id=? AND b.id=?`, unrelated.ConversationID, unrelatedID, unrelated.ID).Scan(&unrelatedIntact))
			if !unrelatedIntact {
				t.Fatal("cleanup or recovery damaged the unrelated live context")
			}
			mysqlIndexContractForeignKeys(t, f, unrelatedID)
		})
	}
}

func mysqlIndexContractDrain(t *testing.T, f *retentionFixture, retention gateway.RetentionStore, candidate gateway.RetentionCandidate, limit int) {
	t.Helper()
	for step := 0; step < 64; step++ {
		result := mysqlIndexContractStep(t, f, retention, candidate, limit, time.Now())
		if result.Done {
			return
		}
	}
	t.Fatal("bounded native cleanup did not finish")
}

func mysqlIndexContractStep(t *testing.T, f *retentionFixture, retention gateway.RetentionStore, candidate gateway.RetentionCandidate, limit int, at time.Time) gateway.RetentionResult {
	t.Helper()
	// No concurrent writer runs in this correctness fixture. Count the actual
	// records/bodies before and after each native transaction independently of
	// its reported Rows. Hard deletion also counts the one final tombstone
	// update, which keeps the binding row and clears its unfinished marker.
	units := func() int {
		query := `SELECT (SELECT COUNT(*) FROM gateway_job WHERE content_purged_at IS NULL)
+ (SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_message_text IS NOT NULL)
+ (SELECT COUNT(*) FROM gateway_job_attachment)`
		if candidate.Kind != gateway.RetentionContent {
			query = `SELECT (SELECT COUNT(*) FROM integration)
+ (SELECT COUNT(*) FROM conversation_binding)
+ (SELECT COUNT(*) FROM gateway_job)
+ (SELECT COUNT(*) FROM gateway_job_attachment)
+ (SELECT COUNT(*) FROM slack_outgoing_message)
+ (SELECT COUNT(*) FROM slack_delivery_resolution)
+ (SELECT COUNT(*) FROM slack_delivery_attempt)
+ (SELECT COUNT(*) FROM slack_agent_session_publication)
+ (SELECT COUNT(*) FROM backend_user_session)
+ (SELECT COUNT(*) FROM backend_login_attempt)
+ (SELECT COUNT(*) FROM conversation_binding WHERE retention_delete_started_at IS NOT NULL AND retention_deleted_at IS NULL)`
		}
		var count int
		storetest.Must(t, f.db.QueryRowContext(t.Context(), query).Scan(&count))
		return count
	}
	before := units()
	result, err := retention.RetentionStep(t.Context(), candidate, limit, at)
	storetest.Must(t, err)
	changed := before - units()
	if changed < 0 || changed > limit || result.Rows != changed {
		t.Fatalf("native retention row budget mismatch: kind=%s limit=%d actual=%d reported=%+v", candidate.Kind, limit, changed, result)
	}
	return result
}

func mysqlIndexContractReopen(t *testing.T, f *retentionFixture, integrationID int64) {
	t.Helper()
	cfg, err := driver.ParseDSN(os.Getenv("SLACK_AI_GATEWAY_MYSQL_TEST_DSN"))
	if err != nil {
		t.Fatal("invalid MySQL test DSN")
	}
	// Select only the fixture's already-owned database, never the administrative
	// DSN's original database. Reopening performs no schema provisioning.
	storetest.Must(t, f.db.QueryRowContext(t.Context(), "SELECT DATABASE()").Scan(&cfg.DBName))
	cfg.ParseTime = true
	storetest.Must(t, f.root.Close())
	owner, err := mysql.Open(t.Context(), cfg.FormatDSN(), nil)
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, owner.Close()) })
	storetest.Must(t, owner.Recover(t.Context()))
	f.root, f.store = owner, owner.Scope(integrationID)
	f.worker.Store = f.store
}

func mysqlIndexContractForeignKeys(t *testing.T, f *retentionFixture, sourceJobID int64) {
	t.Helper()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO gateway_job
(gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_has_attachments,gateway_execution_state,created_at,gateway_execution_updated_at,gateway_status_updated_at)
SELECT 'index-invalid-parent',integration_id,9223372036854775000,'index-invalid-parent',slack_channel_id,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_has_attachments,'completed',created_at,gateway_execution_updated_at,gateway_status_updated_at
FROM gateway_job WHERE id=?`, []any{sourceJobID}},
		{`INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_delivery_state,created_at,updated_at)
VALUES (9223372036854775000,0,'delivered',?,?)`, []any{time.Now(), time.Now()}},
	} {
		_, err := f.db.ExecContext(t.Context(), statement.sql, statement.args...)
		var foreignKey *driver.MySQLError
		if !errors.As(err, &foreignKey) || foreignKey.Number != 1452 {
			t.Fatalf("index variant lost native foreign-key enforcement: %v", err)
		}
	}
}
