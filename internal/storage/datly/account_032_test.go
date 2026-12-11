package datly_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func account032Request(j *gateway.GatewayJob, token string, revision *int64) authstate.RequireRequest {
	return authstate.RequireRequest{JobID: j.ID, SlackUserID: j.AuthorID, TicketHash: token, NoticeText: "[Sign in](https://gateway.example/start?ticket=" + token + ")", ExpiresAt: time.Now().UTC().Add(10 * time.Minute).Truncate(time.Millisecond), ExpectedRevision: revision}
}

func TestAccount032ExplicitLoginReplacesAllUnfinishedPhases(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			account031Enqueue(t, s, "first", "controls", "alice", gateway.JobAccountLogin)
			first := account031Claim(t, s, gateway.JobAccountLogin)
			current, err := s.RequireUserAuth(ctx, account032Request(first, fmt.Sprintf("%064x", 1), nil))
			auth028Must(t, err)
			if current == nil || current.Attempt == nil || current.Session == nil {
				t.Fatal("missing first durable login result")
			}
			// Nonready account metadata is historical; fresh invitations preserve it.
			_, err = db.Exec("UPDATE backend_user_session SET backend_principal_id='historic-user',session_value='nonready-value',slack_user_display_name='Slack Alice' WHERE id=?", current.Session.ID)
			auth028Must(t, err)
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
				// A legacy invitation may lack an acknowledgement. A new invitation
				// persists immediately, while delivery observes the old bounded budget.
				if phase == "pending" {
					_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='delivery_unknown',slack_delivery_attempts=1 WHERE job_id=?", old.JobID)
					auth028Must(t, err)
				}
				event := "replace-" + phase
				account031Enqueue(t, s, event, "controls", "alice", gateway.JobAccountLogin)
				job := account031Claim(t, s, gateway.JobAccountLogin)
				expected := old.SessionRevision
				request := account032Request(job, fmt.Sprintf("%064x", 300+n), &expected)
				next, err := s.RequireUserAuth(ctx, request)
				auth028Must(t, err)
				if next == nil || next.Attempt == nil || next.Session == nil || next.Attempt.ID == old.ID || next.Session.Revision != expected+1 || next.Attempt.SessionRevision != next.Session.Revision {
					t.Fatalf("%s was not superseded: %+v", phase, next)
				}
				if next.Session.State != "required" || next.Session.PrincipalID != "historic-user" || next.Session.SessionValue != "nonready-value" || next.Session.SlackUserDisplayName != "Slack Alice" {
					t.Fatalf("%s replacement changed account metadata: %+v", phase, next.Session)
				}
				previous, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: old.TicketHash})
				auth028Must(t, err)
				if previous.State != "failed" {
					t.Fatalf("%s attempt remains usable: %s", phase, previous.State)
				}
				if _, err = s.ClaimLogin(ctx, old.ID, browser); !errors.Is(err, authstate.ErrInvalidAttempt) {
					t.Fatalf("%s old link restarted: %v", phase, err)
				}
				if phase == "exchanging" {
					if err = s.FinishLogin(ctx, old.ID, old.SessionRevision, "stale-user", "stale-session", ""); !errors.Is(err, authstate.ErrInvalidAttempt) {
						t.Fatalf("old callback overwrote replacement: %v", err)
					}
				}
				snapshot, err := s.AccountSnapshot(ctx, "alice")
				auth028Must(t, err)
				if snapshot == nil || snapshot.Session == nil || snapshot.Attempt == nil || snapshot.Attempt.State != "pending" || !snapshot.Attempt.ExpiresAt.Equal(request.ExpiresAt) || snapshot.Session.Revision != next.Session.Revision {
					t.Fatalf("new attempt is absent from status snapshot: %+v", snapshot)
				}
				metadata, err := json.Marshal(snapshot.Attempt)
				auth028Must(t, err)
				if strings.Contains(string(metadata), old.TicketHash) || strings.Contains(string(metadata), request.TicketHash) {
					t.Fatal("safe sign-in status contains ticket material")
				}
				var live int
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE login_state IN ('pending','starting','redirected','exchanging')").Scan(&live))
				if live != 1 {
					t.Fatalf("replacement left %d live attempts", live)
				}
				if phase == "pending" {
					var text string
					auth028Must(t, db.QueryRow("SELECT slack_message_text FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&text))
					if !strings.Contains(text, request.TicketHash) {
						t.Fatal("replacement did not immediately persist the new invitation")
					}
					var legacyID int64
					var retryAt, updatedAt time.Time
					auth028Must(t, db.QueryRow("SELECT id,updated_at FROM slack_outgoing_message WHERE job_id=?", old.JobID).Scan(&legacyID, &updatedAt))
					legacy, err := s.ClaimDelivery(ctx)
					auth028Must(t, err)
					if legacy != nil {
						t.Fatalf("legacy invitation skipped its initial retry delay: %+v", legacy)
					}
					var state string
					var attempts, history, observed int
					auth028Must(t, db.QueryRow("SELECT slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at FROM slack_outgoing_message WHERE id=?", legacyID).Scan(&state, &attempts, &retryAt))
					if state != "pending" || attempts != 1 || retryAt.Sub(updatedAt) != gateway.DeliveryRetryDelay(1) {
						t.Fatal("legacy invitation did not retain its first 15-second backoff")
					}
					for attempt := 2; attempt <= gateway.MaxDeliveryAttempts; attempt++ {
						// Advance only this durable row; do not sleep or bypass ClaimDelivery.
						_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_next_attempt_at=? WHERE id=?", time.Now().UTC().Add(-time.Minute), legacyID)
						auth028Must(t, err)
						legacy, err = s.ClaimDelivery(ctx)
						auth028Must(t, err)
						if legacy == nil || legacy.ID != legacyID || legacy.FinalizeOnly || legacy.Attempts != attempt || !strings.Contains(legacy.Text, old.TicketHash) {
							t.Fatalf("legacy invitation did not continue its bounded budget: %+v", legacy)
						}
						finished := time.Now().UTC().Truncate(time.Millisecond)
						auth028Must(t, s.FinishDelivery(ctx, *legacy, gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeUnknown, FinishedAt: finished}))
						if attempt < gateway.MaxDeliveryAttempts {
							auth028Must(t, db.QueryRow("SELECT slack_delivery_next_attempt_at FROM slack_outgoing_message WHERE id=?", legacyID).Scan(&retryAt))
							if retryAt.Sub(finished) != gateway.DeliveryRetryDelay(attempt) {
								t.Fatal("legacy invitation lost its second 60-second backoff")
							}
							if early, err := s.ClaimDelivery(ctx); err != nil || early != nil {
								t.Fatalf("new invitation bypassed the earlier retry: %+v %v", early, err)
							}
						}
					}
					auth028Must(t, db.QueryRow("SELECT slack_delivery_state,slack_delivery_attempts FROM slack_outgoing_message WHERE id=?", legacyID).Scan(&state, &attempts))
					auth028Must(t, db.QueryRow("SELECT COUNT(*),COALESCE(SUM(CASE WHEN attempt_number IN (2,3) AND outcome='unknown' THEN 1 ELSE 0 END),0) FROM slack_delivery_attempt WHERE outgoing_message_id=?", legacyID).Scan(&history, &observed))
					if state != "abandoned" || attempts != gateway.MaxDeliveryAttempts || history != 2 || observed != 2 {
						t.Fatal("legacy invitation did not exhaust its existing budget with new attempt evidence")
					}
					delivery, err := s.ClaimDelivery(ctx)
					auth028Must(t, err)
					if delivery == nil || delivery.JobID != job.ID || !strings.Contains(delivery.Text, request.TicketHash) {
						t.Fatalf("old unknown delivery blocks new link: %+v", delivery)
					}
					auth028Must(t, s.Delivered(ctx, delivery.ID, "320.000001"))
					// Redelivery of the same Slack event is not a request for another link.
					duplicate := storetest.Message(event, "controls", "alice")
					duplicate.Surface = gateway.SurfaceDirectMessage
					duplicate.ChannelID = "Dalice"
					duplicate.JobKind = gateway.JobAccountLogin
					inserted, err := s.Enqueue(ctx, duplicate)
					auth028Must(t, err)
					if inserted {
						t.Fatal("duplicate Slack event created new command")
					}
				}
				replay, err := s.RequireUserAuth(ctx, account032Request(job, fmt.Sprintf("%064x", 400+n), &expected))
				auth028Must(t, err)
				if replay != nil {
					t.Fatal("terminal command replay issued another login")
				}
				durable, err := s.UserSession(ctx, "alice")
				auth028Must(t, err)
				if durable.Revision != next.Session.Revision {
					t.Fatal("terminal replay advanced revision")
				}
				current = next
			}
		})
	}
}

func TestAccount032ReadyCallbackWinsBeforeReplacement(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			prompt := auth028Job(t, s, "first-login", "alice", false)
			old := auth028Require(t, s, prompt, "a")
			account031Enqueue(t, s, "replace", "controls", "alice", gateway.JobAccountLogin)
			job := account031Claim(t, s, gateway.JobAccountLogin)
			expected := old.SessionRevision
			request := account032Request(job, strings.Repeat("c", 64), &expected)
			old = auth028Exchange(t, s, old, "b")
			auth028Must(t, s.FinishLogin(ctx, old.ID, old.SessionRevision, "connected-user", "connected-session", "Slack Alice"))
			winner, err := s.RequireUserAuth(ctx, request)
			auth028Must(t, err)
			if winner == nil || winner.Attempt != nil || winner.Session == nil || winner.Session.State != "ready" || winner.Session.Revision != expected+1 || winner.Session.PrincipalID != "connected-user" || winner.Session.SessionValue != "connected-session" {
				t.Fatalf("completed callback did not win: %+v", winner)
			}
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
			if count != 1 {
				t.Fatal("callback winner still created replacement")
			}
			var text, format string
			auth028Must(t, db.QueryRow("SELECT slack_message_text,slack_message_format FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&text, &format))
			if text != "You are already signed in as connected-user. To sign in again, use !account logout followed by !account login." || format != "plain" {
				t.Fatalf("callback winner returned false invitation: %s/%s", format, text)
			}
			snapshot, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if snapshot.Session == nil || snapshot.Session.State != "ready" || snapshot.Attempt != nil {
				t.Fatalf("ready snapshot retained obsolete attempt: %+v", snapshot)
			}
			replay, err := s.RequireUserAuth(ctx, request)
			auth028Must(t, err)
			if replay != nil {
				t.Fatal("terminal ready result was not idempotent")
			}
			// A ready credential remains authoritative even if an older caller captured
			// a different revision or supplied unusable prospective ticket metadata.
			account031Enqueue(t, s, "already-ready", "controls", "alice", gateway.JobAccountLogin)
			another := account031Claim(t, s, gateway.JobAccountLogin)
			stale := int64(-1)
			request = account032Request(another, "not-a-valid-hash", &stale)
			result, err := s.RequireUserAuth(ctx, request)
			auth028Must(t, err)
			if result.Session.Revision != winner.Session.Revision || result.Session.SessionValue != winner.Session.SessionValue || result.Attempt != nil {
				t.Fatal("ready login changed credential epoch")
			}
		})
	}
}

func TestAccount032ReplacementRollbackAndSnapshotRecovery(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			account031Enqueue(t, s, "old", "controls", "alice", gateway.JobAccountLogin)
			first := account031Claim(t, s, gateway.JobAccountLogin)
			old, err := s.RequireUserAuth(ctx, account032Request(first, strings.Repeat("a", 64), nil))
			auth028Must(t, err)
			_, err = s.ClaimLogin(ctx, old.Attempt.ID, strings.Repeat("b", 64))
			auth028Must(t, err)
			snapshot, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if snapshot.Attempt == nil || snapshot.Attempt.State != "starting" {
				t.Fatal("in-progress sign-in omitted from snapshot")
			}
			account031Enqueue(t, s, "replacement", "controls", "alice", gateway.JobAccountLogin)
			job := account031Claim(t, s, gateway.JobAccountLogin)
			revision := old.Session.Revision
			request := account032Request(job, strings.Repeat("c", 64), &revision)
			trigger := "CREATE TRIGGER account032_rollback BEFORE UPDATE ON gateway_job WHEN NEW.slack_event_id='replacement' AND NEW.gateway_execution_state='completed' BEGIN SELECT RAISE(ABORT,'account032 fixture rollback'); END"
			if driver == "mysql" {
				trigger = "CREATE TRIGGER account032_rollback BEFORE UPDATE ON gateway_job FOR EACH ROW BEGIN IF NEW.slack_event_id='replacement' AND NEW.gateway_execution_state='completed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='account032 fixture rollback'; END IF; END"
			}
			_, err = db.Exec(trigger)
			auth028Must(t, err)
			if _, err = s.RequireUserAuth(ctx, request); err == nil {
				t.Fatal("fixture did not roll back replacement")
			}
			after, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if after.Session.Revision != old.Session.Revision || after.Attempt == nil || after.Attempt.State != "starting" {
				t.Fatalf("rollback leaked replacement state: %+v", after)
			}
			var attempts, messages int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&attempts))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&messages))
			if attempts != 1 || messages != 0 {
				t.Fatal("rollback leaked attempt or outbox")
			}
			_, err = db.Exec("DROP TRIGGER account032_rollback")
			auth028Must(t, err)
			fresh, err := s.RequireUserAuth(ctx, request)
			auth028Must(t, err)
			if fresh.Attempt == nil || fresh.Session.Revision != revision+1 {
				t.Fatal("replacement did not recover after rollback")
			}
			auth028Must(t, s.Recover(ctx))
			recovered, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if recovered.Attempt == nil || recovered.Attempt.State != "pending" || !recovered.Attempt.ExpiresAt.Equal(request.ExpiresAt) {
				t.Fatal("restart recovery lost newest sign-in status")
			}
			account031Enqueue(t, s, "stale-caller", "controls", "alice", gateway.JobAccountLogin)
			staleJob := account031Claim(t, s, gateway.JobAccountLogin)
			staleRequest := account032Request(staleJob, strings.Repeat("d", 64), &revision)
			if _, err = s.RequireUserAuth(ctx, staleRequest); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("nonready stale CAS replaced current attempt: %v", err)
			}
			stillCurrent, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if stillCurrent.Session.Revision != fresh.Session.Revision || stillCurrent.Attempt == nil || stillCurrent.Attempt.State != "pending" {
				t.Fatal("failed CAS retired the current attempt")
			}
			auth028Must(t, s.FinishAccount(ctx, staleJob.ID, "Your account changed while sign-in was being prepared. Use !account login again."))
			_, err = db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().UTC().Add(-time.Minute), fresh.Attempt.ID)
			auth028Must(t, err)
			expired, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if expired.Attempt == nil || expired.Attempt.State != "pending" || !expired.Attempt.ExpiresAt.Before(time.Now()) {
				t.Fatal("expired attempt metadata is missing from status")
			}
			auth028Must(t, s.FailLogin(ctx, fresh.Attempt.ID))
			failed, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if failed.Attempt == nil || failed.Attempt.State != "failed" {
				t.Fatal("failed sign-in missing from status")
			}
			auth028Must(t, s.MarkSessionRequired(ctx, fresh.Session.ID, fresh.Session.Revision))
			advanced, err := s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
			if advanced.Attempt != nil {
				t.Fatal("snapshot returned attempt from old credential revision")
			}
			other, err := s.AccountSnapshot(ctx, "bob")
			auth028Must(t, err)
			if other.Session != nil || other.Attempt != nil {
				t.Fatal("account snapshot leaked another Slack user's state")
			}
			// Read-only snapshots remain legal after runtime thread ownership starts.
			s.(interface{ StartThreadOwnership() }).StartThreadOwnership()
			_, err = s.AccountSnapshot(ctx, "alice")
			auth028Must(t, err)
		})
	}
}
