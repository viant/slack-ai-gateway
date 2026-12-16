package datly_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type delivery040Fixture struct {
	root        storage.Store
	db          *sql.DB
	integration int64
	store       gateway.Store
	job         *gateway.GatewayJob
	message     gateway.Message
}

type delivery040Attempt struct {
	ID, OutgoingID int64
	Number         int
	Started        time.Time
	Finished       sql.NullTime
	Outcome        string
	Code, Category string
	HTTP, Duration sql.NullInt64
	Details        sql.NullString
	SlackTS        string
}

type delivery040Outgoing struct {
	ID, JobID      int64
	Part, Attempts int
	Kind, State    string
	Text           sql.NullString
	Format         string
	SlackTS        string
	Next           sql.NullTime
}

type delivery040CountingSender struct{ calls int }

func (s *delivery040CountingSender) Send(context.Context, gateway.SlackOutgoingMessage) (string, error) {
	s.calls++
	return "400.000110", nil
}

func delivery040New(t *testing.T, driver string, parts ...gateway.ReplyPart) *delivery040Fixture {
	t.Helper()
	root, db := sharedFixture(t, driver)
	id := storetest.RegisterDefault(t, root)
	message := storetest.Message("delivery040-original", "400.000001", "alice")
	store, job := delivery038Complete(t, root, id, message, true, parts...)
	return &delivery040Fixture{root: root, db: db, integration: id, store: store, job: job, message: message}
}

func delivery040Attempts(t *testing.T, db *sql.DB, outgoingID int64) []delivery040Attempt {
	t.Helper()
	rows, err := db.Query(`SELECT id,outgoing_message_id,attempt_number,started_at,finished_at,outcome,
error_code,error_category,http_status,duration_ms,details,slack_message_id
FROM slack_delivery_attempt WHERE outgoing_message_id=? ORDER BY attempt_number`, outgoingID)
	storetest.Must(t, err)
	defer rows.Close()
	var result []delivery040Attempt
	for rows.Next() {
		var row delivery040Attempt
		storetest.Must(t, rows.Scan(&row.ID, &row.OutgoingID, &row.Number, &row.Started, &row.Finished, &row.Outcome,
			&row.Code, &row.Category, &row.HTTP, &row.Duration, &row.Details, &row.SlackTS))
		result = append(result, row)
	}
	storetest.Must(t, rows.Err())
	return result
}

func delivery040OutgoingRows(t *testing.T, db *sql.DB, jobID int64) []delivery040Outgoing {
	t.Helper()
	rows, err := db.Query(`SELECT id,job_id,slack_message_index,slack_delivery_attempts,slack_message_kind,
slack_delivery_state,slack_message_text,slack_message_format,slack_message_id,slack_delivery_next_attempt_at
FROM slack_outgoing_message WHERE job_id=? ORDER BY slack_message_index,id`, jobID)
	storetest.Must(t, err)
	defer rows.Close()
	var result []delivery040Outgoing
	for rows.Next() {
		var row delivery040Outgoing
		storetest.Must(t, rows.Scan(&row.ID, &row.JobID, &row.Part, &row.Attempts, &row.Kind, &row.State,
			&row.Text, &row.Format, &row.SlackTS, &row.Next))
		result = append(result, row)
	}
	storetest.Must(t, rows.Err())
	return result
}

func delivery040Claim(t *testing.T, store gateway.Store) *gateway.SlackOutgoingMessage {
	t.Helper()
	row, err := store.ClaimDelivery(context.Background())
	storetest.Must(t, err)
	if row == nil {
		t.Fatal("missing expected native delivery claim")
	}
	return row
}

// Only the fixture clock is advanced. Production claims and receipts continue
// through the native graph; tests never wait through the real 15/60s backoff.
func delivery040Due(t *testing.T, db *sql.DB, id int64) {
	t.Helper()
	_, err := db.Exec("UPDATE slack_outgoing_message SET slack_delivery_next_attempt_at=? WHERE id=?", time.Now().UTC().Add(-time.Hour), id)
	storetest.Must(t, err)
}

func delivery040Result(outcome gateway.DeliveryOutcome) gateway.DeliveryResult {
	return gateway.DeliveryResult{Outcome: outcome, FinishedAt: time.Now().UTC().Truncate(time.Millisecond)}
}

func delivery040Notice() *gateway.ReplyPart {
	return &gateway.ReplyPart{Text: "The response could not be delivered. Open the full response: https://backend.example.test/conversation/existing", Format: gateway.ReplyPlain}
}

func delivery040AssertResultKept(t *testing.T, f *delivery040Fixture) {
	t.Helper()
	var text, state, outcome string
	storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_result_text,gateway_execution_state,gateway_execution_outcome FROM gateway_job WHERE id=?", f.job.ID).Scan(&text, &state, &outcome))
	if text != "preserved backend result" || state != "completed" || outcome != "completed" {
		t.Fatal("delivery retry changed the completed backend execution or full result")
	}
}

func delivery040Trigger(t *testing.T, driver string, db *sql.DB, name, table, event, condition string) {
	t.Helper()
	statement := "CREATE TRIGGER " + name + " BEFORE " + event + " ON " + table + " WHEN " + condition + " BEGIN SELECT RAISE(ABORT,'delivery040 fixture rollback'); END"
	if driver == "mysql" {
		statement = "CREATE TRIGGER " + name + " BEFORE " + event + " ON " + table + " FOR EACH ROW BEGIN IF " + condition + " THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='delivery040 fixture rollback'; END IF; END"
	}
	_, err := db.Exec(statement)
	storetest.Must(t, err)
}

func TestDeliveryRetry040NativeHistoryAndReceiptsAreAtomicAndFenced(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver,
				gateway.ReplyPart{Text: "original first part", Format: gateway.ReplyMarkdown},
				gateway.ReplyPart{Text: "original later part", Format: gateway.ReplyMarkdown})
			before := delivery040OutgoingRows(t, f.db, f.job.ID)
			delivery040Trigger(t, driver, f.db, "delivery040_claim_failure", "slack_delivery_attempt", "INSERT", "NEW.attempt_number=1")
			if _, err := f.store.ClaimDelivery(ctx); err == nil {
				t.Fatal("claim succeeded without its mandatory attempt child")
			}
			if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) || len(delivery040Attempts(t, f.db, before[0].ID)) != 0 {
				t.Fatal("failed history insertion left a consumed claim or counter")
			}
			_, err := f.db.Exec("DROP TRIGGER delivery040_claim_failure")
			storetest.Must(t, err)
			type claimResult struct {
				row *gateway.SlackOutgoingMessage
				err error
			}
			claims := make(chan claimResult, 4)
			for range 4 {
				go func() {
					row, err := f.store.ClaimDelivery(ctx)
					claims <- claimResult{row: row, err: err}
				}()
			}
			var first *gateway.SlackOutgoingMessage
			for range 4 {
				claimed := <-claims
				storetest.Must(t, claimed.err)
				if claimed.row != nil {
					if first != nil {
						t.Fatal("concurrent owners claimed the same response more than once")
					}
					first = claimed.row
				}
			}
			if first == nil {
				t.Fatal("concurrent claims lost the pending response")
			}
			history := delivery040Attempts(t, f.db, first.ID)
			if first.Attempts != 1 || first.FinalizeOnly || len(history) != 1 || history[0].Number != 1 || history[0].Outcome != "started" || history[0].Started.IsZero() || history[0].Finished.Valid || history[0].HTTP.Valid || history[0].Duration.Valid {
				t.Fatalf("native claim did not atomically record an open attempt with unknown diagnostics: %+v %+v", first, history)
			}
			unknown := delivery040Result(gateway.DeliveryOutcomeUnknown)
			unknown.FinishedAt = unknown.FinishedAt.Add(time.Hour)
			delivery040Trigger(t, driver, f.db, "delivery040_receipt_failure", "slack_delivery_attempt", "UPDATE", "NEW.outcome='unknown'")
			if err := f.store.FinishDelivery(ctx, *first, unknown); err == nil {
				t.Fatal("receipt succeeded without its attempt outcome")
			}
			if current := delivery040OutgoingRows(t, f.db, f.job.ID); current[0].State != "sending" || current[0].Attempts != 1 || !reflect.DeepEqual(history, delivery040Attempts(t, f.db, first.ID)) {
				t.Fatal("failed receipt partially committed the parent or history")
			}
			_, err = f.db.Exec("DROP TRIGGER delivery040_receipt_failure")
			storetest.Must(t, err)
			storetest.Must(t, f.store.FinishDelivery(ctx, *first, unknown))
			committed, recorded := delivery040OutgoingRows(t, f.db, f.job.ID), delivery040Attempts(t, f.db, first.ID)
			storetest.Must(t, f.store.FinishDelivery(ctx, *first, unknown))
			if !reflect.DeepEqual(committed, delivery040OutgoingRows(t, f.db, f.job.ID)) || !reflect.DeepEqual(recorded, delivery040Attempts(t, f.db, first.ID)) {
				t.Fatal("duplicate receipt changed the parent, deadline or attempt history")
			}
			delivery040Due(t, f.db, first.ID)
			second := delivery040Claim(t, f.store)
			if second.ID != first.ID || second.Attempts != 2 || second.Text != first.Text || second.Format != first.Format {
				t.Fatal("retry lost its durable identity, count, content or format")
			}
			stale := delivery040Result(gateway.DeliveryOutcomeDelivered)
			stale.SlackTS = "400.000050"
			if err := f.store.FinishDelivery(ctx, *first, stale); !errors.Is(err, gateway.ErrConflict) {
				t.Fatalf("old attempt overwrote the newer active claim: %v", err)
			}
			permanent := delivery040Result(gateway.DeliveryOutcomeRejected)
			permanent.Code, permanent.Category, permanent.HTTPStatus = "invalid_blocks_format", "rejected", 400
			duration := int64(7)
			permanent.DurationMS, permanent.FailureNotice = &duration, delivery040Notice()
			permanent.Details = "PRIVATE_UPSTREAM_BODY Authorization: Bearer private-token"
			delivery040Trigger(t, driver, f.db, "delivery040_notice_failure", "slack_outgoing_message", "INSERT", "NEW.slack_message_kind='delivery_failure_notice'")
			if err := f.store.FinishDelivery(ctx, *second, permanent); err == nil {
				t.Fatal("abandonment succeeded without its required notice")
			}
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			history = delivery040Attempts(t, f.db, first.ID)
			if len(rows) != 2 || rows[0].State != "sending" || rows[1].State != "pending" || len(history) != 2 || history[1].Outcome != "started" {
				t.Fatal("failed notice insert partially abandoned/skipped the response or finished history")
			}
			_, err = f.db.Exec("DROP TRIGGER delivery040_notice_failure")
			storetest.Must(t, err)
			storetest.Must(t, f.store.FinishDelivery(ctx, *second, permanent))
			final, history := delivery040OutgoingRows(t, f.db, f.job.ID), delivery040Attempts(t, f.db, first.ID)
			if len(final) != 3 || final[0].State != "abandoned" || final[0].Attempts != 2 || final[1].State != "skipped" || final[1].Attempts != 0 || final[2].Kind != gateway.DeliveryFailureNotice {
				t.Fatalf("permanent rejection did not atomically end the answer and add one notice: %+v", final)
			}
			if history[1].Outcome != "rejected" || history[1].Code != "invalid_blocks_format" || !history[1].HTTP.Valid || history[1].HTTP.Int64 != 400 || !history[1].Duration.Valid || history[1].Duration.Int64 != duration || strings.Contains(history[1].Details.String, "PRIVATE_") || strings.Contains(history[1].Details.String, "private-token") {
				t.Fatalf("attempt history lost known diagnostics or retained private upstream details: %+v", history[1])
			}
			storetest.Must(t, f.store.FinishDelivery(ctx, *second, permanent))
			if !reflect.DeepEqual(final, delivery040OutgoingRows(t, f.db, f.job.ID)) || !reflect.DeepEqual(history, delivery040Attempts(t, f.db, first.ID)) {
				t.Fatal("duplicate terminal receipt created another notice or history row")
			}
			snapshot, err := f.root.Status(ctx, 1)
			storetest.Must(t, err)
			if len(snapshot.SlackDeliveryAttempts) != 1 {
				t.Fatalf("operational history did not honor its row limit: %d", len(snapshot.SlackDeliveryAttempts))
			}
			encoded, err := json.Marshal(snapshot)
			storetest.Must(t, err)
			if !strings.Contains(string(encoded), "slack_delivery_attempts") || strings.Contains(string(encoded), "PRIVATE_") || strings.Contains(string(encoded), "private-token") {
				t.Fatal("operational snapshot omitted history or exposed an upstream body")
			}
			delivery040AssertResultKept(t, f)
		})
	}
}

func TestDeliveryRetry040BackoffIsPerPartAndPreservesAllOutcomeFacts(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "same payload on every attempt", Format: gateway.ReplyMarkdown})
			first := delivery040Claim(t, f.store)
			failure := delivery040Result(gateway.DeliveryOutcomeUnknown)
			failure.FinishedAt = failure.FinishedAt.Add(time.Hour)
			storetest.Must(t, f.store.FinishDelivery(ctx, *first, failure))
			row := delivery040OutgoingRows(t, f.db, f.job.ID)[0]
			if row.State != "pending" || !row.Next.Valid || !row.Next.Time.Equal(failure.FinishedAt.Add(15*time.Second)) {
				t.Fatalf("first retry was not scheduled 15 seconds after its failure: %+v", row)
			}
			cooldown, err := f.root.Scope(f.integration).DeliveryNotBefore(ctx, "T")
			storetest.Must(t, err)
			if cooldown.After(time.Now()) {
				t.Fatalf("ordinary backoff became a shared bot cooldown: %v", cooldown)
			}
			other := storetest.Message("delivery040-independent", "400.000002", "alice")
			_, otherJob := delivery038Complete(t, f.root, f.integration, other, true, gateway.ReplyPart{Text: "another user's answer", Format: gateway.ReplyPlain})
			independent := delivery040Claim(t, f.root.Scope(f.integration))
			if independent.JobID != otherJob.ID {
				t.Fatal("one thread's retry delayed another thread")
			}
			ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS = "400.000060"
			storetest.Must(t, f.root.Scope(f.integration).FinishDelivery(ctx, *independent, ack))
			if h := delivery040Attempts(t, f.db, independent.ID); len(h) != 1 || h[0].Outcome != "delivered" || h[0].HTTP.Valid || h[0].Duration.Valid || h[0].SlackTS != ack.SlackTS {
				t.Fatalf("successful SDK acknowledgement invented absent HTTP/duration facts: %+v", h)
			}
			delivery040Due(t, f.db, first.ID)
			second := delivery040Claim(t, f.store)
			failure = delivery040Result(gateway.DeliveryOutcomeNotSent)
			failure.FinishedAt = failure.FinishedAt.Add(time.Hour)
			storetest.Must(t, f.store.FinishDelivery(ctx, *second, failure))
			row = delivery040OutgoingRows(t, f.db, f.job.ID)[0]
			if second.Attempts != 2 || !row.Next.Valid || !row.Next.Time.Equal(failure.FinishedAt.Add(time.Minute)) {
				t.Fatalf("second retry did not retain its 60-second per-part backoff: %+v", row)
			}
			delivery040Due(t, f.db, first.ID)
			third := delivery040Claim(t, f.store)
			if third.Attempts != 3 || third.Text != first.Text || third.Format != first.Format || third.FinalizeOnly {
				t.Fatalf("third attempt changed content/format or lost its remaining real send: %+v", third)
			}
			zero := int64(0)
			ack = delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS, ack.DurationMS = "400.000061", &zero
			storetest.Must(t, f.store.FinishDelivery(ctx, *third, ack))
			history := delivery040Attempts(t, f.db, first.ID)
			if len(history) != 3 || history[0].Outcome != "unknown" || history[1].Outcome != "not_sent" || history[2].Outcome != "delivered" || !history[2].Duration.Valid || history[2].Duration.Int64 != 0 {
				t.Fatalf("history confused not-sent, uncertain, delivered or observed zero duration: %+v", history)
			}
			if row = delivery040OutgoingRows(t, f.db, f.job.ID)[0]; row.State != "delivered" || row.Attempts != 3 || row.Next.Valid {
				t.Fatalf("confirmed final attempt remained scheduled: %+v", row)
			}
			delivery040AssertResultKept(t, f)
		})
	}
}

func TestDeliveryRetry040ThreeUnknownAttemptsEndAnswerAndBoundNotice(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver,
				gateway.ReplyPart{Text: "first answer part", Format: gateway.ReplyPlain},
				gateway.ReplyPart{Text: "middle answer part", Format: gateway.ReplyPlain},
				gateway.ReplyPart{Text: "last answer part", Format: gateway.ReplyPlain})
			followup := f.message
			followup.EventID, followup.MessageTS = "delivery040-followup", "400.000003"
			_, nextJob := delivery038Complete(t, f.root, f.integration, followup, false, gateway.ReplyPart{Text: "next answer", Format: gateway.ReplyPlain})
			now := time.Now().UTC().Truncate(time.Millisecond)
			delivery038SeedStatus(t, f.db, f.job.ID, "ready", true, now)
			var responseID int64
			for attempt := 1; attempt <= 3; attempt++ {
				claimed := delivery040Claim(t, f.store)
				if claimed.JobID != f.job.ID || claimed.Part != 0 || claimed.Attempts != attempt || claimed.FinalizeOnly {
					t.Fatalf("response budget or ordering was bypassed: %+v", claimed)
				}
				responseID = claimed.ID
				result := delivery040Result(gateway.DeliveryOutcomeUnknown)
				result.FinishedAt = result.FinishedAt.Add(time.Hour)
				result.FailureNotice = delivery040Notice()
				storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, result))
				if attempt < 3 {
					if early, err := f.store.ClaimDelivery(ctx); err != nil || early != nil {
						t.Fatalf("a later part/job escaped the earlier retry: %+v %v", early, err)
					}
					delivery040Due(t, f.db, claimed.ID)
				}
			}
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			if len(rows) != 4 || rows[0].State != "abandoned" || rows[0].Attempts != 3 || rows[1].State != "skipped" || rows[2].State != "skipped" || rows[1].Attempts != 0 || rows[2].Attempts != 0 || rows[3].Kind != gateway.DeliveryFailureNotice {
				t.Fatalf("exhaustion did not end the response as one atomic unit: %+v", rows)
			}
			next := delivery040Claim(t, f.store)
			if next.JobID != nextJob.ID {
				t.Fatalf("an abandoned answer or its notice blocked the next response: %+v", next)
			}
			ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS = "400.000070"
			storetest.Must(t, f.store.FinishDelivery(ctx, *next, ack))
			for attempt := 1; attempt <= 3; attempt++ {
				claimed := delivery040Claim(t, f.store)
				if claimed.Kind != gateway.DeliveryFailureNotice || claimed.Attempts != attempt || claimed.FinalizeOnly {
					t.Fatalf("failure notice did not receive its own bounded budget: %+v", claimed)
				}
				failure := delivery040Result(gateway.DeliveryOutcomeUnknown)
				failure.FailureNotice = delivery040Notice() // Must not recursively create a notice.
				storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, failure))
				if attempt == 1 {
					later := f.message
					later.EventID, later.MessageTS = "delivery040-after-notice", "400.000006"
					_, laterJob := delivery038Complete(t, f.root, f.integration, later, false, gateway.ReplyPart{Text: "response after notice creation", Format: gateway.ReplyPlain})
					independent := delivery040Claim(t, f.store)
					if independent.JobID != laterJob.ID {
						t.Fatalf("a pending notice became a barrier for a later response: %+v", independent)
					}
					ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
					ack.SlackTS = "400.000071"
					storetest.Must(t, f.store.FinishDelivery(ctx, *independent, ack))
				}
				if attempt < 3 {
					delivery040Due(t, f.db, claimed.ID)
				}
			}
			if rows = delivery040OutgoingRows(t, f.db, f.job.ID); len(rows) != 4 || rows[3].State != "abandoned" || rows[3].Attempts != 3 || len(delivery040Attempts(t, f.db, responseID)) != 3 || len(delivery040Attempts(t, f.db, rows[3].ID)) != 3 {
				t.Fatalf("notice failure recursed or escaped its budget: %+v", rows)
			}
			sender := &delivery039Sender{}
			worker := &gateway.StatusWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"), Now: func() time.Time { return now }}
			delivery038Step(t, worker, "urgent", true)
			if len(sender.statuses) != 1 || sender.statuses[0].Phase != "delivery_uncertain" || !sender.statuses[0].Terminal {
				t.Fatalf("abandonment became successful completion or active delivery: %+v", sender.statuses)
			}
			before := delivery040OutgoingRows(t, f.db, f.job.ID)
			for range 2 {
				storetest.Must(t, f.root.Recover(ctx))
				if claimed, err := f.store.ClaimDelivery(ctx); err != nil || claimed != nil {
					t.Fatalf("restart recreated publication work after both budgets ended: %+v %v", claimed, err)
				}
				now = now.Add(time.Hour)
				delivery038Step(t, worker, "heartbeat", false)
			}
			if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) {
				t.Fatal("restart changed abandoned/skipped response rows")
			}
			delivery040AssertResultKept(t, f)
		})
	}
}

func TestDeliveryRetry040RecoveryPreservesBudgetAndDoesNotInventLegacyHistory(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, tc := range []struct {
				name, state, progress string
				attempts              int
				started               bool
				finalize              bool
			}{
				{name: "legacy_unknown", state: "delivery_unknown", progress: "settled", attempts: 1},
				{name: "interrupted_started", state: "sending", progress: "failed", attempts: 1, started: true},
				{name: "legacy_sending_muted", state: "sending", progress: "skipped", attempts: 1},
				{name: "legacy_failed", state: "failed", progress: "settled", attempts: 1, finalize: true},
				{name: "legacy_exhausted", state: "delivery_unknown", progress: "failed", attempts: 3, finalize: true},
				{name: "legacy_large_counter_muted", state: "pending", progress: "skipped", attempts: 17, finalize: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					f := delivery040New(t, driver, gateway.ReplyPart{Text: "persisted legacy response", Format: gateway.ReplyPlain})
					rows := delivery040OutgoingRows(t, f.db, f.job.ID)
					if tc.started {
						delivery040Claim(t, f.store)
					}
					_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state=?,slack_delivery_attempts=? WHERE id=?", tc.state, tc.attempts, rows[0].ID)
					storetest.Must(t, err)
					_, err = f.db.Exec("UPDATE gateway_job SET slack_progress_state=?,slack_progress_phase='delivery_uncertain',slack_progress_reason=?,slack_progress_message_id='400.000080',slack_progress_refresh_at=NULL,slack_progress_next_attempt_at=NULL WHERE id=?", tc.progress, gateway.DeliveryStatusFinalPrefix+"send_unknown", f.job.ID)
					storetest.Must(t, err)
					storetest.Must(t, f.root.Recover(ctx))
					history := delivery040Attempts(t, f.db, rows[0].ID)
					if tc.started {
						if len(history) != 1 || history[0].Number != 1 || history[0].Outcome != "unknown" || !history[0].Finished.Valid || history[0].HTTP.Valid || history[0].Duration.Valid {
							t.Fatalf("interrupted attempt was invented as not sent or left started: %+v", history)
						}
					} else if len(history) != 0 {
						t.Fatal("recovery fabricated a history row for an old runtime")
					}
					storetest.Must(t, f.root.Recover(ctx))
					if !reflect.DeepEqual(history, delivery040Attempts(t, f.db, rows[0].ID)) {
						t.Fatal("second restart duplicated or rewrote recovered attempt history")
					}
					delivery040Due(t, f.db, rows[0].ID)
					claimed := delivery040Claim(t, f.store)
					if claimed.FinalizeOnly != tc.finalize {
						t.Fatalf("legacy publication received the wrong send/finalization path: %+v", claimed)
					}
					if tc.finalize {
						if claimed.Attempts != tc.attempts || !reflect.DeepEqual(history, delivery040Attempts(t, f.db, rows[0].ID)) {
							t.Fatal("local finalization consumed a POST attempt or created fake history")
						}
						result := delivery040Result(gateway.DeliveryOutcomeNotSent)
						storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, result))
						if after := delivery040OutgoingRows(t, f.db, f.job.ID); after[0].State != "abandoned" || after[0].Attempts != tc.attempts || len(after) != 2 || after[1].Kind != gateway.DeliveryFailureNotice || after[1].Text.String == "" || strings.Contains(after[1].Text.String, "https://") {
							t.Fatalf("exhausted legacy response did not finalize locally with one fallback notice: %+v", after)
						}
					} else {
						if claimed.Attempts != tc.attempts+1 {
							t.Fatal("legacy recovery reset its durable attempt budget")
						}
						result := delivery040Result(gateway.DeliveryOutcomeDelivered)
						result.SlackTS = "400.000081"
						storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, result))
						current := delivery040Attempts(t, f.db, rows[0].ID)
						if len(current) != len(history)+1 || current[len(current)-1].Number != tc.attempts+1 || current[len(current)-1].Outcome != "delivered" {
							t.Fatalf("new history did not continue the legacy numbering: %+v", current)
						}
					}
					if tc.progress == "skipped" && closure024Job(t, f.root, f.job.ID).ProgressState != "skipped" {
						t.Fatal("automatic retry reactivated a manually muted progress message")
					}
					if !tc.finalize && tc.progress != "skipped" {
						if status := closure024Job(t, f.root, f.job.ID); status.ProgressState != "ready" || status.Phase != "completed" {
							t.Fatalf("a recovered settled/failed progress message did not wake for true completion: %+v", status)
						}
					}
					delivery040AssertResultKept(t, f)
				})
			}
		})
	}
}

func TestDeliveryRetry040PersistsTruncatedMultipartPayloadAcrossRestart(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, format := range []gateway.ReplyFormat{gateway.ReplyPlain, gateway.ReplyMarkdown} {
				t.Run(string(format), func(t *testing.T) {
					ctx := context.Background()
					f := delivery040New(t, driver,
						gateway.ReplyPart{Text: "already published prefix", Format: format},
						gateway.ReplyPart{Text: strings.Repeat("original body 漢字 &amp;\n", 100), Format: format},
						gateway.ReplyPart{Text: "unpublished tail one", Format: format},
						gateway.ReplyPart{Text: "unpublished tail two", Format: format})
					now := time.Now().UTC().Truncate(time.Millisecond)
					delivery038SeedStatus(t, f.db, f.job.ID, "ready", true, now)
					followup := f.message
					followup.EventID, followup.MessageTS = "delivery040-after-truncation", "400.000004"
					_, nextJob := delivery038Complete(t, f.root, f.integration, followup, false, gateway.ReplyPart{Text: "independent next answer", Format: format})
					prefix := delivery040Claim(t, f.store)
					ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
					ack.SlackTS = "400.000090"
					storetest.Must(t, f.store.FinishDelivery(ctx, *prefix, ack))
					offending := delivery040Claim(t, f.store)
					replacement := gateway.ReplyPart{Text: "shorter preserved body 漢字 &amp;\n\n⚠️ RESPONSE SHORTENED\nOpen the full response: https://backend.example.test/conversation/existing", Format: format}
					failure := delivery040Result(gateway.DeliveryOutcomeRejected)
					failure.Code, failure.Category, failure.Replacement = "msg_too_long", "length", &gateway.DeliveryReplacement{Mode: gateway.ReplacementShorten, Parts: []gateway.ReplyPart{replacement}}
					storetest.Must(t, f.store.FinishDelivery(ctx, *offending, failure))
					rows := delivery040OutgoingRows(t, f.db, f.job.ID)
					if len(rows) != 4 || rows[0].State != "delivered" || rows[0].Text.String != "already published prefix" || rows[1].Kind != gateway.DeliveryResponseTruncated || rows[1].Text.String != replacement.Text || rows[1].Format != string(format) || rows[2].State != "skipped" || rows[3].State != "skipped" || rows[2].Attempts != 0 || rows[3].Attempts != 0 {
						t.Fatalf("truncation did not atomically preserve the prefix and end the response at its shortened part: %+v", rows)
					}
					storetest.Must(t, f.root.Recover(ctx))
					delivery040Due(t, f.db, offending.ID)
					retry := delivery040Claim(t, f.store)
					if retry.ID != offending.ID || retry.Attempts != 2 || retry.Text != replacement.Text || retry.Format != format || retry.Kind != gateway.DeliveryResponseTruncated {
						t.Fatalf("restart did not load the persisted shortened payload: %+v", retry)
					}
					storetest.Must(t, f.store.FinishDelivery(ctx, *retry, delivery040Result(gateway.DeliveryOutcomeUnknown)))
					storetest.Must(t, f.root.Recover(ctx))
					delivery040Due(t, f.db, offending.ID)
					last := delivery040Claim(t, f.store)
					if last.Attempts != 3 || last.Text != replacement.Text || strings.Count(last.Text, "RESPONSE SHORTENED") != 1 || last.Format != format {
						t.Fatal("uncertain retry changed the persisted text, duplicated the warning or changed format")
					}
					ack = delivery040Result(gateway.DeliveryOutcomeDelivered)
					ack.SlackTS = "400.000091"
					storetest.Must(t, f.store.FinishDelivery(ctx, *last, ack))
					sender := &delivery039Sender{}
					worker := &gateway.StatusWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"), Now: func() time.Time { return now }}
					delivery038Step(t, worker, "urgent", true)
					if len(sender.statuses) != 1 || sender.statuses[0].Phase != "completed_shortened" || !sender.statuses[0].Terminal {
						t.Fatalf("shortened delivery claimed that the entire answer had been posted: %+v", sender.statuses)
					}
					next := delivery040Claim(t, f.store)
					if next.JobID != nextJob.ID || next.Text != "independent next answer" || next.Kind != gateway.DeliveryResponse {
						t.Fatalf("skipped tail blocked or altered the following response: %+v", next)
					}
					wrongFormat := gateway.ReplyPlain
					if format == gateway.ReplyPlain {
						wrongFormat = gateway.ReplyMarkdown
					}
					invalid := delivery040Result(gateway.DeliveryOutcomeRejected)
					invalid.Code, invalid.Category = "msg_too_long", "length"
					invalid.Replacement = &gateway.DeliveryReplacement{Mode: gateway.ReplacementShorten, Parts: []gateway.ReplyPart{{Text: "x", Format: wrongFormat}}}
					storetest.Must(t, f.store.FinishDelivery(ctx, *next, invalid))
					if rows := delivery040OutgoingRows(t, f.db, nextJob.ID); rows[0].State != "abandoned" || rows[0].Text.String != "independent next answer" || rows[0].Format != string(format) || rows[0].Kind != gateway.DeliveryResponse {
						t.Fatal("invalid replacement converted format or stranded a rejected send")
					}
					history := delivery040Attempts(t, f.db, offending.ID)
					if len(history) != 3 || history[0].Outcome != "rejected" || history[0].Code != "msg_too_long" || history[1].Outcome != "unknown" || history[2].Outcome != "delivered" {
						t.Fatalf("shortened retries lost their original length rejection or budget: %+v", history)
					}
					delivery040AssertResultKept(t, f)
				})
			}
		})
	}
}

func TestDeliveryRetry040Real429RetainsSharedCooldown(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "rate limited response", Format: gateway.ReplyPlain})
			claimed := delivery040Claim(t, f.store)
			result := delivery040Result(gateway.DeliveryOutcomeRejected)
			result.Code, result.Category, result.HTTPStatus = "ratelimited", "rate_limited", 429
			result.RateLimitedUntil = time.Now().UTC().Add(time.Hour).Truncate(time.Millisecond)
			storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, result))
			other := storetest.Message("delivery040-rate-other", "400.000005", "alice")
			otherStore, _ := delivery038Complete(t, f.root, f.integration, other, true, gateway.ReplyPart{Text: "other answer", Format: gateway.ReplyPlain})
			if early, err := otherStore.ClaimDelivery(ctx); err != nil || early != nil {
				t.Fatalf("delivery Retry-After failed to gate another thread: %+v %v", early, err)
			}
			cooldown, err := f.root.Scope(f.integration).DeliveryNotBefore(ctx, "T")
			storetest.Must(t, err)
			if !cooldown.Equal(result.RateLimitedUntil) {
				t.Fatalf("shared bot deadline=%v, want %v", cooldown, result.RateLimitedUntil)
			}
			history := delivery040Attempts(t, f.db, claimed.ID)
			if len(history) != 1 || history[0].Outcome != "rejected" || !history[0].HTTP.Valid || history[0].HTTP.Int64 != 429 {
				t.Fatalf("rate limit was misrepresented as an unknown POST: %+v", history)
			}
		})
	}
}

func TestDeliveryRetry040NativeWorkerFinalizesLegacyFailureWithoutPosting(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "legacy rejected response", Format: gateway.ReplyPlain})
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='failed',slack_delivery_attempts=1 WHERE job_id=?", f.job.ID)
			storetest.Must(t, err)
			_, err = f.db.Exec("UPDATE gateway_job SET slack_progress_state='skipped',slack_progress_reason='manual_skip' WHERE id=?", f.job.ID)
			storetest.Must(t, err)
			sender := &delivery040CountingSender{}
			worker := &gateway.DeliveryWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C")}
			worked, err := worker.Step(ctx)
			storetest.Must(t, err)
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			if !worked || sender.calls != 0 || len(rows) != 2 || rows[0].State != "abandoned" || rows[0].Attempts != 1 || rows[1].Kind != gateway.DeliveryFailureNotice || len(delivery040Attempts(t, f.db, rows[0].ID)) != 0 {
				t.Fatalf("legacy local finalization posted or invented a new attempt/history: worked=%v calls=%d rows=%+v", worked, sender.calls, rows)
			}
			if state := closure024Job(t, f.root, f.job.ID); state.ProgressState != "skipped" {
				t.Fatal("legacy recovery reactivated a manually skipped progress message")
			}
		})
	}
}

func TestDeliveryRetry040InterruptedLocalFinalizationNeverBecomesAnotherPost(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "permanently rejected legacy payload", Format: gateway.ReplyPlain})
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='failed',slack_delivery_attempts=1 WHERE job_id=?", f.job.ID)
			storetest.Must(t, err)
			before := delivery040OutgoingRows(t, f.db, f.job.ID)
			var updatedBefore time.Time
			storetest.Must(t, f.db.QueryRow("SELECT updated_at FROM slack_outgoing_message WHERE id=?", before[0].ID).Scan(&updatedBefore))
			var old *gateway.SlackOutgoingMessage
			for range 2 {
				claimed := delivery040Claim(t, f.store)
				if !claimed.FinalizeOnly || claimed.Attempts != 1 || claimed.State != "failed" {
					t.Fatalf("local finalization was turned into an actual Slack attempt: %+v", claimed)
				}
				old = claimed
				if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) || len(delivery040Attempts(t, f.db, claimed.ID)) != 0 {
					t.Fatal("FinalizeOnly claim consumed or rewrote durable state before local completion")
				}
				var updatedAfter time.Time
				storetest.Must(t, f.db.QueryRow("SELECT updated_at FROM slack_outgoing_message WHERE id=?", claimed.ID).Scan(&updatedAfter))
				if !updatedAfter.Equal(updatedBefore) {
					t.Fatal("FinalizeOnly claim performed an otherwise invisible parent write")
				}
				// The process disappears before recording the local result. A new
				// process must still know this was a permanent legacy failure.
				storetest.Must(t, f.root.Recover(ctx))
			}
			sender := &delivery040CountingSender{}
			worker := &gateway.DeliveryWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C")}
			worked, err := worker.Step(ctx)
			storetest.Must(t, err)
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			if !worked || sender.calls != 0 || len(rows) != 2 || rows[0].State != "abandoned" || rows[0].Attempts != 1 || rows[1].Kind != gateway.DeliveryFailureNotice || len(delivery040Attempts(t, f.db, old.ID)) != 0 {
				t.Fatalf("restarting local finalization posted the rejected payload or duplicated notice/history: %+v", rows)
			}
			storetest.Must(t, f.store.FinishDelivery(ctx, *old, delivery040Result(gateway.DeliveryOutcomeNotSent)))
			if !reflect.DeepEqual(rows, delivery040OutgoingRows(t, f.db, f.job.ID)) {
				t.Fatal("late duplicate local receipt created another notice")
			}
		})
	}
}

func TestDeliveryRetry040PreparedLocalFinalizationSurvivesNativeRetention(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "legacy failed response before retention", Format: gateway.ReplyPlain})
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='failed',slack_delivery_attempts=1 WHERE job_id=?", f.job.ID)
			storetest.Must(t, err)
			sender := &delivery040CountingSender{}
			worker := &gateway.DeliveryWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C")}
			var prepared *gateway.PreparedOutbound
			storetest.Must(t, gateway.InThread(ctx, f.store, func(local gateway.Store) error {
				var err error
				prepared, err = worker.Prepare(ctx, local)
				return err
			}))
			if prepared == nil {
				t.Fatal("missing local finalization preparation")
			}
			defer prepared.Release()
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			if len(rows) != 2 || rows[0].State != "abandoned" || rows[0].Attempts != 1 || rows[1].Kind != gateway.DeliveryFailureNotice || len(delivery040Attempts(t, f.db, rows[0].ID)) != 0 || sender.calls != 0 {
				t.Fatalf("Prepare released ownership before finishing the local disposition: %+v", rows)
			}
			binding, err := f.store.GetBinding(ctx, f.message.ThreadKey)
			storetest.Must(t, err)
			if binding == nil {
				t.Fatal("missing conversation before retention")
			}
			old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
			_, err = f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", old, f.job.ID)
			storetest.Must(t, err)
			_, err = f.db.Exec("UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
			storetest.Must(t, err)
			_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, f.job.ID)
			storetest.Must(t, err)
			retention := f.root.Scope(0).(gateway.RetentionStore)
			page, err := retention.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionConversation, Name: "default", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 {
				t.Fatalf("local finalization left an unexpected context retention barrier: %+v", page)
			}
			candidate := page.Candidates[0]
			policy := gateway.DefaultRetentionPolicy("default")
			policy.Enabled = true
			begun, err := retention.BeginRetention(ctx, candidate, []gateway.RetentionPolicy{policy}, time.Now())
			storetest.Must(t, err)
			if !begun {
				t.Fatal("native retention did not fence the inactive context")
			}
			candidate.Kind = gateway.RetentionResume
			done := false
			for range 12 {
				result, err := retention.RetentionStep(ctx, candidate, 1, time.Now())
				storetest.Must(t, err)
				if result.Done {
					done = true
					break
				}
			}
			var jobs int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=?", f.job.ID).Scan(&jobs))
			if !done || jobs != 0 || len(delivery040OutgoingRows(t, f.db, f.job.ID)) != 0 {
				t.Fatal("native retention did not remove the local result before continuation")
			}
			result := prepared.Send(ctx)
			if result.Err != nil {
				t.Fatalf("a pure local continuation became a transport failure after retention: %v", result.Err)
			}
			storetest.Must(t, result.Commit(ctx, f.store))
			if sender.calls != 0 {
				t.Fatal("retired local finalization issued a Slack request")
			}
		})
	}
}

func TestDeliveryRetry040RetentionDeletesHistoryBeforeParentsWithinPhysicalBudget(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, terminal := range []string{"delivered", "abandoned"} {
				t.Run(terminal, func(t *testing.T) {
					ctx := context.Background()
					f := delivery040New(t, driver, gateway.ReplyPart{Text: "retained response", Format: gateway.ReplyPlain})
					for attempt := 1; attempt <= 3; attempt++ {
						claimed := delivery040Claim(t, f.store)
						result := delivery040Result(gateway.DeliveryOutcomeUnknown)
						if attempt == 3 && terminal == "delivered" {
							result.Outcome, result.SlackTS = gateway.DeliveryOutcomeDelivered, "400.000100"
						}
						storetest.Must(t, f.store.FinishDelivery(ctx, *claimed, result))
						if attempt < 3 {
							delivery040Due(t, f.db, claimed.ID)
						}
					}
					if terminal == "abandoned" {
						notice := delivery040Claim(t, f.store)
						if notice.Kind != gateway.DeliveryFailureNotice {
							t.Fatalf("abandoned retention fixture lacked its bounded notice: %+v", notice)
						}
						result := delivery040Result(gateway.DeliveryOutcomeDelivered)
						result.SlackTS = "400.000101"
						storetest.Must(t, f.store.FinishDelivery(ctx, *notice, result))
					}
					_, err := f.store.ClaimStatus(ctx, time.Now(), "urgent") // No prior progress message: settle as skipped.
					storetest.Must(t, err)
					binding, err := f.store.GetBinding(ctx, f.message.ThreadKey)
					storetest.Must(t, err)
					if binding == nil {
						t.Fatal("missing retained conversation binding")
					}
					old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
					_, err = f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", old, f.job.ID)
					storetest.Must(t, err)
					_, err = f.db.Exec("UPDATE conversation_binding SET last_activity_at=? WHERE id=?", old, binding.ID)
					storetest.Must(t, err)
					_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, f.job.ID)
					storetest.Must(t, err)
					retention := f.root.Scope(0).(gateway.RetentionStore)
					page, err := retention.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionConversation, Name: "default", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10})
					storetest.Must(t, err)
					if len(page.Candidates) != 1 {
						t.Fatalf("completed history pinned its parent indefinitely: %+v", page)
					}
					candidate := page.Candidates[0]
					policy := gateway.DefaultRetentionPolicy("default")
					policy.Enabled = true
					begun, err := retention.BeginRetention(ctx, candidate, []gateway.RetentionPolicy{policy}, time.Now())
					storetest.Must(t, err)
					if !begun {
						t.Fatal("history-bearing context did not begin retention")
					}
					candidate.Kind = gateway.RetentionResume
					counts := func() (attempts, parents int) {
						storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt").Scan(&attempts))
						storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message").Scan(&parents))
						return
					}
					beforeAttempts, beforeParents := counts()
					expectedAttempts, expectedParents := 3, 1
					if terminal == "abandoned" {
						expectedAttempts, expectedParents = 4, 2
					}
					if beforeAttempts != expectedAttempts || beforeParents != expectedParents {
						t.Fatal("retention fixture did not contain the bounded history")
					}
					done := false
					for range 12 {
						result, err := retention.RetentionStep(ctx, candidate, 1, time.Now())
						storetest.Must(t, err)
						afterAttempts, afterParents := counts()
						if result.Rows > 1 || beforeAttempts+beforeParents-afterAttempts-afterParents > 1 {
							t.Fatal("retention bypassed its physical row budget through FK CASCADE")
						}
						if afterParents < beforeParents && beforeAttempts != 0 {
							t.Fatal("outbox parent was removed before its history children")
						}
						beforeAttempts, beforeParents = afterAttempts, afterParents
						if result.Done {
							done = true
							break
						}
					}
					if !done || beforeAttempts != 0 || beforeParents != 0 {
						t.Fatal("history or its parent survived completed bounded retention")
					}
				})
			}
		})
	}
}
