package datly_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
)

const authentication034SignedOutNotice = "Checking this request was paused because the gateway was signed out. If you are still signed out, use !account login."

type authentication034Facts struct {
	binding                          int64
	request, reason, state, outcome  string
	submitted                        time.Time
	uncertain, next, finished        sql.NullTime
	pollReady, pollAttempts, notices int
}

func authentication034Read(t *testing.T, db *sql.DB, jobID int64) authentication034Facts {
	t.Helper()
	var facts authentication034Facts
	auth028Must(t, db.QueryRow("SELECT conversation_binding_id,gateway_request_id,backend_submission_started_at,backend_observation_uncertain_since,backend_next_poll_at,gateway_execution_reason,gateway_execution_state,gateway_execution_outcome,gateway_execution_finished_at,backend_poll_ready,backend_poll_attempts FROM gateway_job WHERE id=?", jobID).Scan(&facts.binding, &facts.request, &facts.submitted, &facts.uncertain, &facts.next, &facts.reason, &facts.state, &facts.outcome, &facts.finished, &facts.pollReady, &facts.pollAttempts))
	auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_kind='authentication_notice'", jobID).Scan(&facts.notices))
	return facts
}

func authentication034Reclaim(t *testing.T, s storage.Store, db *sql.DB, job *gateway.GatewayJob) *gateway.GatewayJob {
	t.Helper()
	_, err := db.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", job.ID)
	auth028Must(t, err)
	return authentication033Reclaim(t, s, job)
}

func authentication034Require(t *testing.T, s storage.Store, db *sql.DB, job *gateway.GatewayJob, reason string) authentication034Facts {
	t.Helper()
	before := time.Now().UTC().Truncate(time.Millisecond)
	result, err := s.RequireUserAuth(context.Background(), authstate.RequireRequest{JobID: job.ID, SlackUserID: job.AuthorID, Reason: reason, NoticeText: "Prospective authentication notice"})
	auth028Must(t, err)
	after := time.Now().UTC()
	if result != nil {
		t.Fatal("passive signed-out observation created an invitation")
	}
	facts := authentication034Read(t, db, job.ID)
	if facts.reason != reason || facts.state != "querying" || facts.pollReady != 1 || !facts.uncertain.Valid || !facts.next.Valid || facts.next.Time.Before(before.Add(15*time.Second)) || facts.next.Time.After(after.Add(15*time.Second)) {
		t.Fatalf("passive observation lost its reason, uncertainty or normal poll: %+v", facts)
	}
	return facts
}

func authentication034Preserved(t *testing.T, got, before authentication034Facts, notices int) {
	t.Helper()
	if got.binding != before.binding || got.request != before.request || !got.submitted.Equal(before.submitted) || got.outcome != before.outcome || got.finished.Valid != before.finished.Valid || got.finished.Valid && !got.finished.Time.Equal(before.finished.Time) || got.pollAttempts != before.pollAttempts || got.notices != notices {
		t.Fatalf("passive observation changed submission, completion or notice facts: before=%+v after=%+v want_notices=%d", before, got, notices)
	}
}

func TestAuthentication034SignedOutMixedReasonsShareNoticeUntilConfirmed(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, firstReason := range []string{"authentication_unavailable", "authentication_required"} {
				t.Run(firstReason, func(t *testing.T) {
					ctx := context.Background()
					s, db := auth028Fixture(t, driver)
					running := authentication033Job(t, s, "running", "alice", true)
					local := gateway.ForThread(s, running.PhysicalThread())
					auth028Must(t, local.RecordObservation(ctx, running.ID, "running", time.Now().UTC()))
					before := authentication034Read(t, db, running.ID)
					account031Enqueue(t, s, "logout", "controls", "alice", gateway.JobAccountLogout)
					logout := account031Claim(t, s, gateway.JobAccountLogout)
					_, err := s.SignOut(ctx, logout.ID)
					auth028Must(t, err)
					pending := authentication033Job(t, s, "new-question", "alice", false)
					invitation := auth028Require(t, s, pending, "a")
					session, err := s.UserSession(ctx, "alice")
					auth028Must(t, err)
					invitation, err = s.LoginAttempt(ctx, authstate.Selector{TicketHash: invitation.TicketHash})
					auth028Must(t, err)
					secondReason := "authentication_required"
					if firstReason == secondReason {
						secondReason = "authentication_unavailable"
					}

					first := authentication034Require(t, s, db, running, firstReason)
					authentication034Preserved(t, first, before, 1)
					checkSameEpisode := func(reason string) {
						t.Helper()
						claim := authentication034Reclaim(t, s, db, running)
						got := authentication034Require(t, s, db, claim, reason)
						authentication034Preserved(t, got, before, 1)
						if !got.uncertain.Time.Equal(first.uncertain.Time) {
							t.Fatal("repeated authentication observation extended uncertainty")
						}
					}
					checkSameEpisode(firstReason)
					delivery, err := local.ClaimDelivery(ctx)
					auth028Must(t, err)
					if delivery == nil || delivery.JobID != running.ID || delivery.Kind != gateway.DeliveryAuthenticationNotice || delivery.Format != gateway.ReplyPlain || delivery.Text != authentication034SignedOutNotice {
						t.Fatalf("missing historical signed-out notice: %+v", delivery)
					}
					auth028Must(t, local.Delivered(ctx, delivery.ID, "340.000001"))
					// Recover a claimed observation as at process startup. The durable
					// reason still identifies the interruption after outbox delivery.
					authentication034Reclaim(t, s, db, running)
					auth028Must(t, s.Recover(ctx))
					checkSameEpisode(secondReason)
					checkSameEpisode(secondReason)
					checkSameEpisode(firstReason)
					var deliveryState, messageID string
					var deliveryAttempts int
					auth028Must(t, db.QueryRow("SELECT slack_delivery_state,slack_message_id,slack_delivery_attempts FROM slack_outgoing_message WHERE id=?", delivery.ID).Scan(&deliveryState, &messageID, &deliveryAttempts))
					if deliveryState != "delivered" || messageID != "340.000001" || deliveryAttempts != 1 {
						t.Fatal("reconciliation replaced or reopened the delivered notice")
					}
					auth028Must(t, local.RecordObservation(ctx, running.ID, "unknown", time.Now().UTC()))
					unknown := authentication034Read(t, db, running.ID)
					if unknown.reason != firstReason || !unknown.uncertain.Time.Equal(first.uncertain.Time) || unknown.notices != 1 {
						t.Fatal("unknown observation reset the authentication interruption")
					}
					// Confirming the same backend state still ends the interruption.
					auth028Must(t, local.RecordObservation(ctx, running.ID, "running", time.Now().UTC()))
					confirmed := authentication034Read(t, db, running.ID)
					if confirmed.reason != "" || confirmed.uncertain.Valid || confirmed.notices != 1 {
						t.Fatal("confirmed observation did not rearm a later notice")
					}
					claim := authentication034Reclaim(t, s, db, running)
					next := authentication034Require(t, s, db, claim, secondReason)
					authentication034Preserved(t, next, before, 2)
					claim = authentication034Reclaim(t, s, db, running)
					repeated := authentication034Require(t, s, db, claim, firstReason)
					authentication034Preserved(t, repeated, before, 2)
					if !repeated.uncertain.Time.Equal(next.uncertain.Time) {
						t.Fatal("new interruption did not retain its own uncertainty timestamp")
					}
					after, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: invitation.TicketHash})
					auth028Must(t, err)
					afterSession, err := s.UserSession(ctx, "alice")
					auth028Must(t, err)
					var attempts int
					auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&attempts))
					if attempts != 1 || after.ID != invitation.ID || after.State != "pending" || after.SessionRevision != invitation.SessionRevision || !after.ExpiresAt.Equal(invitation.ExpiresAt) || !after.UpdatedAt.Equal(invitation.UpdatedAt) || afterSession.State != "signed_out" || afterSession.Revision != session.Revision || !afterSession.UpdatedAt.Equal(session.UpdatedAt) {
						t.Fatal("passive observation created, replaced or extended a login invitation")
					}
				})
			}
		})
	}
}

func TestAuthentication034ReadyReconciliationRearmsAfterExistingInterruption(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			running := authentication033Job(t, s, "running", "alice", true)
			original := auth028Require(t, s, running, "a")
			before := authentication034Read(t, db, running.ID)
			account031Enqueue(t, s, "logout", "controls", "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			_, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			claim := authentication034Reclaim(t, s, db, running)
			interrupted := authentication034Require(t, s, db, claim, "authentication_unavailable")
			authentication034Preserved(t, interrupted, before, 1)
			if !interrupted.uncertain.Time.Equal(before.uncertain.Time) {
				t.Fatal("logout reset an existing authentication interruption")
			}
			retired, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: original.TicketHash})
			auth028Must(t, err)
			if retired.State != "failed" {
				t.Fatal("logout retained the preexisting invitation")
			}
			question := authentication033Job(t, s, "new-question", "alice", false)
			invitation := auth028Require(t, s, question, "b")
			invitation = auth028Exchange(t, s, invitation, "c")
			auth028Must(t, s.FinishLogin(ctx, invitation.ID, invitation.SessionRevision, "subject-alice", "ready-native-session", "Slack Alice"))
			completed := authentication034Read(t, db, running.ID)
			if completed.reason != "authentication_unavailable" || !completed.uncertain.Time.Equal(before.uncertain.Time) || completed.notices != 1 {
				t.Fatal("login completion changed the observation before native reconciliation")
			}
			claim = authentication034Reclaim(t, s, db, running)
			ready, err := s.RequireUserAuth(ctx, account032Request(claim, strings.Repeat("d", 64), nil))
			auth028Must(t, err)
			if ready == nil || ready.Session == nil || ready.Attempt != nil || ready.Session.State != "ready" || ready.Session.SessionValue != "ready-native-session" {
				t.Fatal("ready reconciliation did not reuse the completed sign-in")
			}
			reconciled := authentication034Read(t, db, running.ID)
			authentication034Preserved(t, reconciled, before, 1)
			if reconciled.reason != "" || reconciled.state != "querying" || reconciled.pollReady != 1 || !reconciled.next.Valid || reconciled.next.Time.After(time.Now()) || !reconciled.uncertain.Time.Equal(before.uncertain.Time) {
				t.Fatal("ready reconciliation did not clear the reason and retain uncertainty")
			}
			account031Enqueue(t, s, "logout-again", "controls", "alice", gateway.JobAccountLogout)
			logout = account031Claim(t, s, gateway.JobAccountLogout)
			signedOut, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			if signedOut.State != "signed_out" || signedOut.Revision != ready.Session.Revision+1 {
				t.Fatal("later logout did not retire the ready session")
			}
			claim = authentication034Reclaim(t, s, db, running)
			later := authentication034Require(t, s, db, claim, "authentication_required")
			authentication034Preserved(t, later, before, 2)
			claim = authentication034Reclaim(t, s, db, running)
			repeated := authentication034Require(t, s, db, claim, "authentication_unavailable")
			authentication034Preserved(t, repeated, before, 2)
			if !later.uncertain.Time.Equal(before.uncertain.Time) || !repeated.uncertain.Time.Equal(before.uncertain.Time) {
				t.Fatal("later authentication interruption extended the uncertainty budget")
			}
			var text, format string
			auth028Must(t, db.QueryRow("SELECT slack_message_text,slack_message_format FROM slack_outgoing_message WHERE job_id=? ORDER BY id DESC LIMIT 1", running.ID).Scan(&text, &format))
			if text != authentication034SignedOutNotice || format != "plain" {
				t.Fatal("later interruption did not receive a fresh signed-out notice")
			}
		})
	}
}
