package datly_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackLegacyPendingPromptIsNeverReplayed(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			root, db := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			s := root.Scope(id)
			_, err := s.Enqueue(ctx, storetest.Message("deferred", "thread", "alice"))
			storetest.Must(t, err)
			// Before the manual resend policy a failed access check put the
			// prompt back in pending with a due date and no submission marker.
			_, err = db.Exec("UPDATE gateway_job SET backend_next_poll_at=? WHERE integration_id=?", time.Now().Add(-time.Minute).UTC(), id)
			storetest.Must(t, err)
			for range 2 {
				job, err := s.ClaimJob(ctx)
				storetest.Must(t, err)
				if job != nil {
					t.Fatal("legacy prompt returned for execution")
				}
			}
			snapshot, err := s.Status(ctx, 10)
			storetest.Must(t, err)
			j := snapshot.GatewayJobs[0]
			if j.Outcome != "not_submitted" || j.Reason != gateway.SlackUnavailableReason || j.NextAttemptAt != 0 ||
				j.BackendSubmissionStartedAt != 0 || len(snapshot.SlackOutgoingMessages) != 1 {
				t.Fatalf("expected one durable resend notice: %+v", snapshot)
			}
		})
	}
}

func TestWorkDiscoverySlackFinalVerification(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			s := root.Scope(id)
			planner := s.(gateway.ThreadWorkPlanner)
			_, err := s.Enqueue(ctx, storetest.Message("uncertain", "uncertain", "alice"))
			storetest.Must(t, err)
			now := time.Now().UTC().Truncate(time.Millisecond).Add(time.Second)
			since := now.Add(-10 * time.Minute)
			_, err = db.Exec("UPDATE gateway_job SET gateway_execution_state='querying', backend_poll_ready=1, backend_observation_uncertain_since=?, backend_next_poll_at=? WHERE integration_id=?", since, now, id)
			storetest.Must(t, err)
			beforeSubmission := discoveryFor(t, root, id, now)
			if !beforeSubmission.Query.ProbeNow || !beforeSubmission.FinalAt.IsZero() {
				t.Fatalf("unsubmitted job admitted to final verification: %+v", beforeSubmission)
			}
			_, err = db.Exec("UPDATE gateway_job SET backend_submission_started_at=? WHERE integration_id=?", since, id)
			storetest.Must(t, err)
			page, err := planner.WorkPage(ctx, now, nil)
			storetest.Must(t, err)
			if len(page.Candidates) != 1 || !page.Candidates[0].Query.ProbeNow || !page.Candidates[0].FinalAt.Equal(since.Add(gateway.ReconciliationMaxWait)) {
				t.Fatalf("uncertainty window lost during ordinary due discovery: %+v", page.Candidates)
			}
			next := now.Add(time.Hour)
			_, err = db.Exec("UPDATE gateway_job SET backend_next_poll_at=? WHERE integration_id=?", next, id)
			storetest.Must(t, err)
			page, err = planner.WorkPage(ctx, now, nil)
			storetest.Must(t, err)
			if page.Deadline == nil || !page.Deadline.Query.NextAt.Equal(next) || !page.Deadline.FinalAt.Equal(next) {
				t.Fatalf("future poll deadline did not bound final verification: %+v", page.Deadline)
			}
			_, err = db.Exec("UPDATE gateway_job SET backend_poll_ready=0 WHERE integration_id=?", id)
			storetest.Must(t, err)
			if c := discoveryFor(t, root, id, next); !c.FinalAt.IsZero() || c.Query.ProbeNow {
				t.Fatalf("job with an active poll admitted for final verification: %+v", c)
			}
		})
	}
}

func TestWorkDiscoverySlackDistinguishesFormsAndAccountCommands(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, _ := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			s := root.Scope(id)
			planner := s.(gateway.ThreadWorkPlanner)
			prompt := storetest.Message("question", "thread", "alice")
			prompt.ChannelID, prompt.Surface = "Dalice", gateway.SurfaceDirectMessage
			job, _, _ := attachment037Prepare(t, s, prompt)
			storetest.Must(t, s.BeginQuery(ctx, job.ID))
			forms := s.(gateway.ElicitationStore)
			request := gateway.Elicitation{ID: "form", Message: "Count", Schema: json.RawMessage(`{"type":"object","properties":{"count":{"type":"integer"}}}`)}
			key := gateway.ElicitationKey{JobID: job.ID, NativeID: request.ID}
			storetest.Must(t, forms.ObserveElicitation(ctx, job.ID, request, gateway.ReplyPart{Text: "Complete form", Format: gateway.ReplyPlain}))
			planner.TakeWorkHints()
			storetest.Must(t, forms.QueueElicitationResponse(ctx, key, gateway.ElicitationSchemaHash(request.Schema), "alice", json.RawMessage(`{"count":0}`), "V", "view-hash"))
			storetest.Must(t, forms.ActivateElicitationResponse(ctx, key, "alice"))
			if hints := planner.TakeWorkHints(); len(hints) != 1 || !hints[0].FormOnly || !hints[0].Account.ProbeNow {
				t.Fatalf("form hint lost control classification: %+v", hints)
			}
			if c := discoveryFor(t, root, id, time.Now().Add(time.Second)); !c.FormOnly || !c.Account.ProbeNow {
				t.Fatalf("form discovery lost control classification: %+v", c)
			}
			account031Enqueue(t, s, "command", "thread", "alice", gateway.JobAccountStatus)
			page, err := planner.WorkPage(ctx, time.Now().Add(time.Second), nil)
			storetest.Must(t, err)
			if len(page.Candidates) != 1 || !page.Candidates[0].Account.ProbeNow || page.Candidates[0].FormOnly {
				t.Fatalf("coalesced form obscured an account command: %+v", page.Candidates)
			}
		})
	}
}
