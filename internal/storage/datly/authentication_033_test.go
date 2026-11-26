package datly_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func authentication033Message(event, user string) gateway.Message {
	m := storetest.Message(event, event, user)
	m.Surface = gateway.SurfaceDirectMessage
	m.ChannelID = "D" + user
	return m
}
func authentication033Job(t *testing.T, s storage.Store, event, user string, started bool) *gateway.GatewayJob {
	t.Helper()
	ctx := context.Background()
	m := authentication033Message(event, user)
	_, err := s.Enqueue(ctx, m)
	auth028Must(t, err)
	local := gateway.ForThread(s, m.PhysicalThread())
	job, err := local.ClaimJob(ctx)
	auth028Must(t, err)
	if job == nil || job.EventID != event {
		t.Fatalf("missing physical-thread question %s: %+v", event, job)
	}
	if started {
		binding, err := local.BindJob(ctx, job.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-" + user, OwnerID: user})
		auth028Must(t, err)
		auth028Must(t, local.BeginCreate(ctx, binding.ID))
		auth028Must(t, local.SetConversation(ctx, binding.ID, "conversation-"+event))
		auth028Must(t, local.BeginQuery(ctx, job.ID))
	}
	return job
}
func authentication033Reclaim(t *testing.T, s storage.Store, job *gateway.GatewayJob) *gateway.GatewayJob {
	t.Helper()
	current, err := gateway.ForThread(s, job.PhysicalThread()).ClaimJob(context.Background())
	auth028Must(t, err)
	if current == nil || current.ID != job.ID {
		t.Fatalf("submitted question was not reclaimed: %+v", current)
	}
	return current
}

func TestAuthentication033EveryUnsubmittedQuestionReplacesAllPhases(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			account031Enqueue(t, s, "logout", "logout", "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			signedOut, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			first := authentication033Job(t, s, "first-question", "alice", false)
			current, err := s.RequireUserAuth(ctx, account032Request(first, fmt.Sprintf("%064x", 1), nil))
			auth028Must(t, err)
			if current == nil || current.Attempt == nil || current.Session.State != "signed_out" || current.Session.Revision != signedOut.Revision+1 {
				t.Fatal("ordinary question did not request sign-in after logout")
			}
			for n, phase := range []string{"pending", "starting", "redirected", "exchanging", "expired"} {
				old := current.Attempt
				browser, state := fmt.Sprintf("%064x", 100+n), fmt.Sprintf("%064x", 200+n)
				if phase != "pending" && phase != "expired" {
					_, err = s.ClaimLogin(ctx, old.ID, browser)
					auth028Must(t, err)
				}
				if phase == "redirected" || phase == "exchanging" {
					auth028Must(t, s.SetLoginState(ctx, old.ID, browser, state))
				}
				if phase == "exchanging" {
					_, err = s.ConsumeLogin(ctx, state, browser)
					auth028Must(t, err)
				}
				if phase == "expired" {
					_, err = db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().UTC().Add(-time.Minute), old.ID)
					auth028Must(t, err)
				}
				var oldExpiry time.Time
				auth028Must(t, db.QueryRow("SELECT expires_at FROM backend_login_attempt WHERE id=?", old.ID).Scan(&oldExpiry))
				event := "question-" + phase
				job := authentication033Job(t, s, event, "alice", false)
				request := account032Request(job, fmt.Sprintf("%064x", 300+n), nil)
				fresh, err := s.RequireUserAuth(ctx, request)
				auth028Must(t, err)
				if fresh == nil || fresh.Attempt == nil || fresh.Attempt.ID == old.ID || fresh.Attempt.TicketHash == old.TicketHash || fresh.Session.Revision != old.SessionRevision+1 || fresh.Session.State != "signed_out" || !fresh.Attempt.ExpiresAt.Equal(request.ExpiresAt) {
					t.Fatalf("%s did not receive a fresh invitation: %+v", phase, fresh)
				}
				previous, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: old.TicketHash})
				auth028Must(t, err)
				if previous.State != "failed" || !previous.ExpiresAt.Equal(oldExpiry) {
					t.Fatalf("%s retirement extended or kept old invitation: %+v", phase, previous)
				}
				if _, err = s.ClaimLogin(ctx, old.ID, browser); !errors.Is(err, authstate.ErrInvalidAttempt) {
					t.Fatalf("retired %s link was usable: %v", phase, err)
				}
				if phase == "exchanging" {
					if err = s.FinishLogin(ctx, old.ID, old.SessionRevision, "stale-user", "stale-session", ""); !errors.Is(err, authstate.ErrInvalidAttempt) {
						t.Fatalf("in-progress old callback won after replacement: %v", err)
					}
				}
				var jobState, outcome, reason, format, text string
				var binding, submission any
				auth028Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,gateway_execution_reason,conversation_binding_id,backend_submission_started_at FROM gateway_job WHERE id=?", job.ID).Scan(&jobState, &outcome, &reason, &binding, &submission))
				if jobState != "completed" || outcome != "not_submitted" || reason != "authentication_required" || binding != nil || submission != nil {
					t.Fatalf("question entered execution: %s/%s/%s", jobState, outcome, reason)
				}
				auth028Must(t, db.QueryRow("SELECT slack_message_format,slack_message_text FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&format, &text))
				if format != "markdown" || !strings.Contains(text, request.TicketHash) {
					t.Fatal("new question has no durable clickable invitation")
				}
				var live, count int
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE login_state IN ('pending','starting','redirected','exchanging')").Scan(&live))
				if live != 1 {
					t.Fatalf("replacement left %d live attempts", live)
				}
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
				inserted, err := s.Enqueue(ctx, authentication033Message(event, "alice"))
				auth028Must(t, err)
				if inserted {
					t.Fatal("Slack redelivery created another question")
				}
				replay, err := s.RequireUserAuth(ctx, account032Request(job, "invalid-prospective-hash", nil))
				auth028Must(t, err)
				if replay != nil {
					t.Fatal("terminal question replay rotated its invitation")
				}
				var after int
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&after))
				if after != count {
					t.Fatal("replay added attempt")
				}
				current = fresh
			}
			account031Enqueue(t, s, "logout-again", "logout-again", "alice", gateway.JobAccountLogout)
			secondLogout := account031Claim(t, s, gateway.JobAccountLogout)
			retired, err := s.SignOut(ctx, secondLogout.ID)
			auth028Must(t, err)
			if retired.Revision != current.Session.Revision+1 {
				t.Fatal("logout did not invalidate automatic invitation")
			}
			if _, err = s.ClaimLogin(ctx, current.Attempt.ID, fmt.Sprintf("%064x", 999)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatal("automatic invitation survived later logout")
			}
		})
	}
}

func TestAuthentication033SubmittedWorkRemainsPassiveAfterLogout(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			running := authentication033Job(t, s, "running", "alice", true)
			original := auth028Require(t, s, running, "a")
			var since, submitted time.Time
			var requestID string
			auth028Must(t, db.QueryRow("SELECT backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", running.ID).Scan(&since, &submitted, &requestID))
			// A question accepted before logout can still be processed afterwards:
			// the rule distinguishes backend submission, not Slack event chronology.
			queuedMessage := authentication033Message("queued-before-logout", "alice")
			_, err := s.Enqueue(ctx, queuedMessage)
			auth028Must(t, err)
			account031Enqueue(t, s, "logout", "logout", "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			_, err = s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			checkPassive := func(token string) {
				t.Helper()
				_, err := db.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", running.ID)
				auth028Must(t, err)
				claim := authentication033Reclaim(t, s, running)
				if claim.BackendSubmissionStartedAt.IsZero() {
					t.Fatal("reclaim lost submission marker")
				}
				var before int
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&before))
				result, err := s.RequireUserAuth(ctx, account032Request(claim, token, nil))
				auth028Must(t, err)
				if result != nil {
					t.Fatal("background logout observation produced an invitation")
				}
				var count, poll int
				var state string
				var afterSince, afterSubmitted time.Time
				var afterRequest string
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
				auth028Must(t, db.QueryRow("SELECT gateway_execution_state,backend_poll_ready,backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", running.ID).Scan(&state, &poll, &afterSince, &afterSubmitted, &afterRequest))
				if before != count || state != "querying" || poll != 1 || !since.Equal(afterSince) || !submitted.Equal(afterSubmitted) || requestID != afterRequest {
					t.Fatal("passive observation changed invitation or submission/uncertainty identity")
				}
			}
			checkPassive(strings.Repeat("b", 64))
			queued, err := gateway.ForThread(s, queuedMessage.PhysicalThread()).ClaimJob(ctx)
			auth028Must(t, err)
			if queued == nil {
				t.Fatal("queued unsubmitted question disappeared")
			}
			invitation, err := s.RequireUserAuth(ctx, account032Request(queued, strings.Repeat("c", 64), nil))
			auth028Must(t, err)
			if invitation == nil || invitation.Attempt == nil || invitation.Session.State != "signed_out" {
				t.Fatal("queued unsubmitted question did not receive a link")
			}
			checkPassive(strings.Repeat("d", 64))
			stillPending, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: invitation.Attempt.TicketHash})
			auth028Must(t, err)
			if stillPending.State != "pending" || !stillPending.ExpiresAt.Equal(invitation.Attempt.ExpiresAt) {
				t.Fatal("observer replaced or extended active invitation")
			}
			_, err = s.ClaimLogin(ctx, stillPending.ID, strings.Repeat("e", 64))
			auth028Must(t, err)
			auth028Must(t, s.SetLoginState(ctx, stillPending.ID, strings.Repeat("e", 64), strings.Repeat("f", 64)))
			checkPassive(fmt.Sprintf("%064x", 100))
			_, err = db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().UTC().Add(-time.Minute), stillPending.ID)
			auth028Must(t, err)
			checkPassive(fmt.Sprintf("%064x", 101))
			stale, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: original.TicketHash})
			auth028Must(t, err)
			if stale.State != "failed" {
				t.Fatal("original pre-logout link was restored")
			}
		})
	}
}

func TestAuthentication033ReadyWinnerAndUnavailable(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			first := authentication033Job(t, s, "first", "alice", false)
			attempt := auth028Require(t, s, first, "a")
			running := authentication033Job(t, s, "running", "alice", true)
			_, err := s.RequireUserAuth(ctx, account032Request(running, strings.Repeat("c", 64), nil))
			auth028Must(t, err)
			var since, submission time.Time
			var requestID string
			var messages int
			auth028Must(t, db.QueryRow("SELECT backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", running.ID).Scan(&since, &submission, &requestID))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", running.ID).Scan(&messages))
			pending := authentication033Job(t, s, "foreground-race", "alice", false)
			attempt = auth028Exchange(t, s, attempt, "b")
			auth028Must(t, s.FinishLogin(ctx, attempt.ID, attempt.SessionRevision, "subject-alice", "ready-native-session", "Slack Alice"))
			before, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			winner, err := s.RequireUserAuth(ctx, account032Request(pending, strings.Repeat("d", 64), nil))
			auth028Must(t, err)
			if winner == nil || winner.Attempt != nil || winner.Session.Revision != before.Revision || winner.Session.SessionValue != before.SessionValue {
				t.Fatal("ordinary ready winner produced another invitation")
			}
			var state, outcome, reason, text, format string
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,gateway_execution_reason FROM gateway_job WHERE id=?", pending.ID).Scan(&state, &outcome, &reason))
			auth028Must(t, db.QueryRow("SELECT slack_message_text,slack_message_format FROM slack_outgoing_message WHERE job_id=?", pending.ID).Scan(&text, &format))
			if state != "completed" || outcome != "not_submitted" || reason != "authentication_completed" || format != "plain" || text != "Sign-in has completed. Your question was not submitted. Send it again." {
				t.Fatalf("ready winner disposition is misleading: %s/%s/%s/%s", state, outcome, reason, text)
			}
			_, err = db.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", running.ID)
			auth028Must(t, err)
			claim := authentication033Reclaim(t, s, running)
			winner, err = s.RequireUserAuth(ctx, account032Request(claim, strings.Repeat("e", 64), nil))
			auth028Must(t, err)
			if winner == nil || winner.Attempt != nil || winner.Session.Revision != before.Revision {
				t.Fatal("submitted ready winner did not use durable credential")
			}
			var poll, count int
			var afterSince, afterSubmission, next time.Time
			var afterRequest string
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_reason,backend_poll_ready,backend_next_poll_at,backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", running.ID).Scan(&state, &reason, &poll, &next, &afterSince, &afterSubmission, &afterRequest))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", running.ID).Scan(&count))
			if state != "querying" || reason != "" || poll != 1 || next.After(time.Now()) || !since.Equal(afterSince) || !submission.Equal(afterSubmission) || afterRequest != requestID || count != messages {
				t.Fatal("ready observation replayed or changed its original uncertainty budget/outbox")
			}
			unavailable := authentication033Job(t, s, "unavailable", "alice", false)
			_, err = s.RequireUserAuth(ctx, authstate.RequireRequest{Reason: "authentication_unavailable", JobID: unavailable.ID, SlackUserID: "alice", NoticeText: "Authentication is temporarily unavailable."})
			auth028Must(t, err)
			auth028Must(t, db.QueryRow("SELECT gateway_execution_reason FROM gateway_job WHERE id=?", unavailable.ID).Scan(&reason))
			if reason != "authentication_unavailable" {
				t.Fatal("ready guard swallowed temporary unavailability")
			}
			claim = authentication033Reclaim(t, s, running)
			_, err = s.RequireUserAuth(ctx, authstate.RequireRequest{Reason: "authentication_unavailable", JobID: claim.ID, SlackUserID: "alice", NoticeText: "Authentication is temporarily unavailable."})
			auth028Must(t, err)
			auth028Must(t, db.QueryRow("SELECT gateway_execution_reason,backend_next_poll_at,backend_observation_uncertain_since FROM gateway_job WHERE id=?", running.ID).Scan(&reason, &next, &afterSince))
			if reason != "authentication_unavailable" || !next.After(time.Now()) || !since.Equal(afterSince) {
				t.Fatal("temporary unavailability lost normal backoff or uncertainty budget")
			}
			after, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if after.Revision != before.Revision || after.SessionValue != before.SessionValue || !after.UpdatedAt.Equal(before.UpdatedAt) || after.PrincipalID != before.PrincipalID {
				t.Fatal("ready/unavailable paths changed preserved credential")
			}
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
			if count != 1 {
				t.Fatal("ready or unavailable paths created an invitation")
			}
		})
	}
}

func TestAuthentication033ReplacementRollbackRestartAndExplicitCAS(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			first := authentication033Job(t, s, "first", "alice", false)
			initial, err := s.RequireUserAuth(ctx, account032Request(first, strings.Repeat("a", 64), nil))
			auth028Must(t, err)
			account031Enqueue(t, s, "explicit", "explicit", "alice", gateway.JobAccountLogin)
			explicit := account031Claim(t, s, gateway.JobAccountLogin)
			expected := initial.Session.Revision
			explicitRequest := account032Request(explicit, strings.Repeat("e", 64), &expected)
			newer := authentication033Job(t, s, "newer", "alice", false)
			current, err := s.RequireUserAuth(ctx, account032Request(newer, strings.Repeat("b", 64), nil))
			auth028Must(t, err)
			if _, err = s.RequireUserAuth(ctx, explicitRequest); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("explicit stale snapshot silently retried: %v", err)
			}
			auth028Must(t, s.FinishAccount(ctx, explicit.ID, "Your account changed while sign-in was being prepared. Use !account login again."))
			rollback := authentication033Job(t, s, "rollback", "alice", false)
			request := account032Request(rollback, strings.Repeat("c", 64), nil)
			trigger := "CREATE TRIGGER authentication033_rollback BEFORE UPDATE ON gateway_job WHEN NEW.slack_event_id='rollback' AND NEW.gateway_execution_state='completed' BEGIN SELECT RAISE(ABORT,'authentication033 fixture rollback'); END"
			if driver == "mysql" {
				trigger = "CREATE TRIGGER authentication033_rollback BEFORE UPDATE ON gateway_job FOR EACH ROW BEGIN IF NEW.slack_event_id='rollback' AND NEW.gateway_execution_state='completed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='authentication033 fixture rollback'; END IF; END"
			}
			_, err = db.Exec(trigger)
			auth028Must(t, err)
			if _, err = s.RequireUserAuth(ctx, request); err == nil {
				t.Fatal("fixture did not roll back automatic replacement")
			}
			snapshot, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if snapshot.Session.Revision != current.Session.Revision || snapshot.Attempt == nil || snapshot.Attempt.State != "pending" {
				t.Fatal("rollback leaked a new epoch or retired current invitation")
			}
			var attempts, messages int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&attempts))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", rollback.ID).Scan(&messages))
			if attempts != 2 || messages != 0 {
				t.Fatal("rollback leaked attempt or notice")
			}
			_, err = db.Exec("DROP TRIGGER authentication033_rollback")
			auth028Must(t, err)
			auth028Must(t, s.Recover(ctx))
			recovered := authentication033Reclaim(t, s, rollback)
			fresh, err := s.RequireUserAuth(ctx, account032Request(recovered, request.TicketHash, nil))
			auth028Must(t, err)
			if fresh == nil || fresh.Attempt == nil || fresh.Session.Revision != current.Session.Revision+1 {
				t.Fatal("recovered unsubmitted question did not replace invitation")
			}
			auth028Must(t, s.Recover(ctx))
			replay, err := s.RequireUserAuth(ctx, account032Request(recovered, "invalid-hash", nil))
			auth028Must(t, err)
			if replay != nil {
				t.Fatal("restart replay rotated terminal invitation")
			}
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&attempts))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", rollback.ID).Scan(&messages))
			if attempts != 3 || messages != 1 {
				t.Fatal("restart duplicated invitation or outbox")
			}
		})
	}
}
