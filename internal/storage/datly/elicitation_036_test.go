package datly_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestElicitation036NativePersistenceAndRecovery(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			m := storetest.Message("elicitation-event", "elicitation-thread", "alice")
			m.StatusMode = gateway.StatusMessage
			job, _, _ := attachment037Prepare(t, s, m)
			storetest.Must(t, s.BeginQuery(ctx, job.ID))
			statuses := s.(gateway.StatusStore)
			storetest.Must(t, statuses.RecordObservation(ctx, job.ID, "waiting_for_user", time.Now()))
			forms := s.(gateway.ElicitationStore)
			request := gateway.Elicitation{ID: "native-form", Message: "Choose settings", Schema: json.RawMessage(`{"type":"object","properties":{"enabled":{"type":"boolean"},"count":{"type":"integer"}}}`)}
			key := gateway.ElicitationKey{JobID: job.ID, NativeID: request.ID}
			blocks := `[{"type":"section","text":{"type":"plain_text","text":"Choose settings"}}]`
			notice := gateway.ReplyPart{Text: "Complete the form", Format: gateway.ReplyPlain, Blocks: blocks}
			if err := forms.ObserveElicitation(ctx, job.ID, request, notice); err != nil {
				for cause := err; cause != nil; cause = errors.Unwrap(cause) {
					t.Logf("synthetic fixture cause: %T: %v", cause, cause)
				}
				t.Fatal("cannot persist synthetic elicitation")
			}
			storetest.Must(t, forms.ObserveElicitation(ctx, job.ID, request, gateway.ReplyPart{Text: "changed notice", Format: gateway.ReplyPlain}))
			var requests, invitations int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_elicitation WHERE job_id=?", job.ID).Scan(&requests))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_kind='elicitation_notice'", job.ID).Scan(&invitations))
			if requests != 1 || invitations != 1 {
				t.Fatal("repeated observation duplicated invitation or request")
			}
			now := time.Now()
			status, err := statuses.ClaimStatus(ctx, now, "urgent")
			storetest.Must(t, err)
			if status == nil || status.Phase != "waiting_for_user" ||
				gateway.StatusText(*status, now, "") != gateway.StatusText(*status, now.Add(time.Minute), "") {
				t.Fatal("confirmed form did not expose stable waiting status")
			}
			storetest.Must(t, statuses.FinishStatus(ctx, *status, gateway.StatusResult{State: "ready", SlackTS: "1.000001"}, now))
			if repeated, err := statuses.ClaimStatus(ctx, now.Add(time.Hour), "heartbeat"); err != nil || repeated != nil {
				t.Fatalf("waiting for input produced a progress heartbeat: %+v %v", repeated, err)
			}
			delivery, err := s.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if delivery == nil || delivery.Kind != gateway.DeliveryElicitationNotice || delivery.Part >= 0 || delivery.Blocks != blocks || delivery.Text != notice.Text {
				t.Fatalf("immutable invitation lost its payload: %+v", delivery)
			}
			storetest.Must(t, s.FailDelivery(ctx, delivery.ID))
			record, err := forms.GetElicitation(ctx, key)
			storetest.Must(t, err)
			if record.Job.AuthorID != "alice" || record.Binding == nil || record.State != "waiting" || record.SchemaHash != gateway.ElicitationSchemaHash(request.Schema) {
				t.Fatalf("form lost original owner/binding/schema: %+v", record)
			}
			response := json.RawMessage(`{"enabled":false,"count":0}`)
			for _, bad := range []struct{ hash, actor string }{{"old-schema", "alice"}, {record.SchemaHash, "bob"}} {
				if err := forms.QueueElicitationResponse(ctx, key, bad.hash, bad.actor, response, "V-original", "view-hash"); !errors.Is(err, gateway.ErrConflict) {
					t.Fatal("stale schema or different Slack author accepted", err)
				}
			}
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, record.SchemaHash, "alice", response, "V-original", "view-hash"))
			if pending, err := forms.ClaimElicitationResponse(ctx); err != nil || pending != nil {
				t.Fatal("response dispatched before processing ACK", err)
			}
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, record.SchemaHash, "alice", response, "V-duplicate", "different-hash"))
			if err := forms.QueueElicitationResponse(ctx, key, record.SchemaHash, "alice", json.RawMessage(`{"enabled":true}`), "V", ""); !errors.Is(err, gateway.ErrElicitationResolved) {
				t.Fatal("queued exact response was replaced", err)
			}
			storetest.Must(t, forms.ActivateElicitationResponse(ctx, key, "alice"))
			claim, err := forms.ClaimElicitationResponse(ctx)
			storetest.Must(t, err)
			if claim == nil || string(claim.Response) != string(response) || claim.ViewID != "V-original" || claim.ViewHash != "view-hash" {
				t.Fatalf("claim changed exact false/zero response or view: %+v", claim)
			}
			// A lost receipt is recovered using the same body, with a new local claim.
			storetest.Must(t, root.Recover(ctx))
			if err := forms.FinishElicitationResponse(ctx, key, claim.ClaimCount, "accepted", time.Time{}, ""); !errors.Is(err, gateway.ErrConflict) {
				t.Fatal("pre-restart claim still owns the response", err)
			}
			recovered, err := forms.ClaimElicitationResponse(ctx)
			storetest.Must(t, err)
			if recovered == nil || string(recovered.Response) != string(response) || recovered.ClaimCount <= claim.ClaimCount {
				t.Fatalf("recovery lost frozen body or claim fence: %+v", recovered)
			}
			storetest.Must(t, forms.FinishElicitationResponse(ctx, key, recovered.ClaimCount, "accepted", time.Time{}, ""))
			if another, err := forms.ClaimElicitationResponse(ctx); err != nil || another != nil {
				t.Fatal("accepted response was claimed again", err)
			}
			storetest.Must(t, s.Complete(ctx, job.ID, job.GatewayRequestID, "result", []gateway.ReplyPart{{Text: "result", Format: gateway.ReplyPlain}}))
			result, err := s.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if result == nil || result.Kind != gateway.DeliveryResponse {
				t.Fatal("failed invitation blocked the final response")
			}
			if err := forms.QueueElicitationResponse(ctx, key, record.SchemaHash, "alice", response, "V", ""); !errors.Is(err, gateway.ErrElicitationResolved) {
				t.Fatal("completed task accepted another form answer", err)
			}
		})
	}
}

func TestElicitation036AckFallbackAndCorrectedResponse(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			job, _, _ := attachment037Prepare(t, s, storetest.Message("ack-lost", "ack-thread", "alice"))
			storetest.Must(t, s.BeginQuery(ctx, job.ID))
			forms := s.(gateway.ElicitationStore)
			request := gateway.Elicitation{ID: "native-form", Message: "Count", Schema: json.RawMessage(`{"type":"object","properties":{"count":{"type":"integer"}}}`)}
			key := gateway.ElicitationKey{JobID: job.ID, NativeID: request.ID}
			storetest.Must(t, forms.ObserveElicitation(ctx, job.ID, request, gateway.ReplyPart{Text: "Complete form", Format: gateway.ReplyPlain}))
			response := json.RawMessage(`{"count":0}`)
			hash := gateway.ElicitationSchemaHash(request.Schema)
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, hash, "alice", response, "V", "view-hash"))
			// Advance only the owned fixture's deadline: ACK/Activate was lost.
			_, err := db.Exec("UPDATE gateway_elicitation SET next_attempt_at=? WHERE job_id=?", time.Now().UTC().Add(-time.Second), job.ID)
			storetest.Must(t, err)
			page, err := s.(gateway.ThreadWorkPlanner).WorkPage(ctx, time.Now(), nil)
			storetest.Must(t, err)
			found := false
			for _, candidate := range page.Candidates {
				if candidate.Thread.RootTS == job.RootTS && candidate.Account.ProbeNow {
					found = true
				}
			}
			if !found {
				t.Fatal("staged response fallback was invisible to the control scheduler")
			}
			claim, err := forms.ClaimElicitationResponse(ctx)
			storetest.Must(t, err)
			if claim == nil || string(claim.Response) != string(response) {
				t.Fatal("lost processing ACK stranded the response")
			}
			storetest.Must(t, forms.FinishElicitationResponse(ctx, key, claim.ClaimCount, "failed", time.Time{}, "invalid_response"))
			corrected := json.RawMessage(`{"count":1}`)
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, hash, "alice", corrected, "V-corrected", "new-hash"))
			storetest.Must(t, forms.ActivateElicitationResponse(ctx, key, "alice"))
			if err := forms.FinishElicitationResponse(ctx, key, claim.ClaimCount, "accepted", time.Time{}, ""); !errors.Is(err, gateway.ErrConflict) {
				t.Fatal("old attempt overwrote corrected response", err)
			}
			next, err := forms.ClaimElicitationResponse(ctx)
			storetest.Must(t, err)
			if next == nil || string(next.Response) != string(corrected) || next.ViewID != "V-corrected" {
				t.Fatal("corrected response lost its body or modal")
			}
			storetest.Must(t, forms.FinishElicitationResponse(ctx, key, next.ClaimCount, "pending", time.Now().Add(time.Hour), "authentication_required"))
			if premature, err := forms.ClaimElicitationResponse(ctx); err != nil || premature != nil {
				t.Fatal("future response retry ignored its deadline", err)
			}
			record, err := forms.GetElicitation(ctx, key)
			storetest.Must(t, err)
			if string(record.Response) != string(corrected) || record.LastError != "authentication_required" {
				t.Fatal("waiting for sign-in lost the exact answer or reason")
			}
		})
	}
}

type retryingElicitation struct {
	gateway.AgentlyClient
	payloads []string
}

func (c *retryingElicitation) ForIdentity(context.Context, gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	return c, nil
}

func (c *retryingElicitation) ListPendingElicitations(context.Context, string) ([]gateway.Elicitation, error) {
	// The native receipt may already exist after the first ambiguous request.
	if len(c.payloads) != 0 {
		return nil, nil
	}
	return []gateway.Elicitation{{ID: "ask", Schema: json.RawMessage(`{"type":"object"}`)}}, nil
}

func (c *retryingElicitation) ResolveElicitation(_ context.Context, _, _ string, answer json.RawMessage) error {
	c.payloads = append(c.payloads, string(answer))
	return elicitationRateLimited{}
}

type elicitationRateLimited struct{}

func (elicitationRateLimited) Error() string             { return "synthetic retryable failure" }
func (elicitationRateLimited) RetryDelay() time.Duration { return 40 * time.Second }

func TestElicitationRetryBudgetAndUncertainState(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			job, _, _ := attachment037Prepare(t, s, storetest.Message("retry-form", "retry-thread", "alice"))
			storetest.Must(t, s.BeginQuery(ctx, job.ID))
			forms := s.(gateway.ElicitationStore)
			request := gateway.Elicitation{ID: "ask", Schema: json.RawMessage(`{"type":"object"}`)}
			key := gateway.ElicitationKey{JobID: job.ID, NativeID: request.ID}
			answer := json.RawMessage(`{"enabled":false,"count":0}`)
			hash := gateway.ElicitationSchemaHash(request.Schema)
			storetest.Must(t, forms.ObserveElicitation(ctx, job.ID, request, gateway.ReplyPart{Text: "Complete the form", Format: gateway.ReplyPlain}))
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, hash, "alice", answer, "view", ""))
			storetest.Must(t, forms.ActivateElicitationResponse(ctx, key, "alice"))

			backend := &retryingElicitation{}
			worker := gateway.Worker{Store: s, Policy: storetest.Policy("A", "T", "shared", "C"), Clients: backend}
			for attempt := 1; attempt <= gateway.MaxElicitationAttempts; attempt++ {
				before := time.Now()
				worked, err := worker.StepControl(ctx)
				storetest.Must(t, err)
				if !worked || len(backend.payloads) != attempt || backend.payloads[attempt-1] != string(answer) {
					t.Fatalf("attempt %d failed to dispatch the original answer", attempt)
				}
				record, err := forms.GetElicitation(ctx, key)
				storetest.Must(t, err)
				if attempt == gateway.MaxElicitationAttempts {
					if record.State != "uncertain" || !record.NextAttemptAt.IsZero() {
						t.Fatal("exhausted answer remained eligible for dispatch")
					}
					break
				}
				floor := 40 * time.Second
				if attempt == 2 {
					floor = time.Minute
				}
				if record.State != "pending" || record.NextAttemptAt.Before(before.Add(floor-time.Millisecond)) {
					t.Fatalf("attempt %d failed to honor its next-attempt floor", attempt)
				}
				if worked, err = worker.StepControl(ctx); err != nil || worked {
					t.Fatal("response retried before its deadline", err)
				}
				_, err = db.Exec("UPDATE gateway_elicitation SET next_attempt_at=? WHERE job_id=?", time.Now().Add(-time.Second).UTC(), job.ID)
				storetest.Must(t, err)
			}
			storetest.Must(t, root.Recover(ctx))
			if worked, err := worker.StepControl(ctx); err != nil || worked {
				t.Fatal("restart revived an exhausted answer", err)
			}
			if err := forms.QueueElicitationResponse(ctx, key, hash, "alice", json.RawMessage(`{"enabled":true}`), "other", ""); !errors.Is(err, gateway.ErrElicitationResolved) {
				t.Fatal("uncertain answer was replaced", err)
			}
		})
	}
}

func TestElicitationContentRetentionRemovesSavedInputAndInvitationBlocks(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			f := newRetentionFixture(t, driver)
			_, jobID, _ := f.turn(t, "form-content", "form-content-thread", false)
			old := time.Now().UTC().Add(-90 * 24 * time.Hour)
			_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=?,slack_progress_state='settled' WHERE id=?", old, jobID)
			storetest.Must(t, err)
			_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, jobID)
			storetest.Must(t, err)
			_, err = f.db.Exec("INSERT INTO gateway_elicitation(job_id,backend_elicitation_id,request_json,schema_hash,response_json,invitation_index,created_at,updated_at) VALUES(?,'form','{}','hash','{}',-1,?,?)", jobID, old, old)
			storetest.Must(t, err)
			_, err = f.db.Exec("INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_blocks,slack_message_kind,slack_delivery_state,created_at,updated_at) VALUES(?,-1,'[]','elicitation_notice','delivered',?,?)", jobID, old, old)
			storetest.Must(t, err)
			root := f.root.Scope(0).(gateway.RetentionStore)
			page, err := root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionContent, Name: "retention", Cutoff: old.Add(time.Hour), Limit: 2})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 {
				t.Fatal("fixture job was not eligible for content retention")
			}
			for range 15 {
				result, err := root.RetentionStep(ctx, page.Candidates[0], 1, time.Now())
				storetest.Must(t, err)
				if result.Rows > 1 {
					t.Fatal("elicitation cleanup exceeded the retention row budget")
				}
				if result.Done {
					var privateRows int
					storetest.Must(t, f.db.QueryRow(`SELECT (SELECT COUNT(*) FROM gateway_elicitation WHERE job_id=?)
+ (SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_blocks IS NOT NULL)`, jobID, jobID).Scan(&privateRows))
					if privateRows != 0 {
						t.Fatal("form schema, answer, or invitation blocks survived content retention")
					}
					return
				}
			}
			t.Fatal("retention never completed")
		})
	}
}
