package datly_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestAuthenticationRecoveryUpdatesProgressWithoutResettingUncertainty(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			job := authentication033Job(t, s, "recover-access", "alice", true)
			local := gateway.ForThread(s, job.PhysicalThread())
			auth028Must(t, local.RecordObservation(ctx, job.ID, "running", time.Now().UTC()))
			rq := authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "Session was unavailable during the last check."}
			_, err := s.RequireUserAuth(ctx, rq)
			auth028Must(t, err)
			before := authentication034Read(t, db, job.ID)
			status := progress027Message(t, local, time.Now(), "urgent", "authentication_unavailable")
			progress027Finish(t, local, status, time.Now())
			notice, err := local.ClaimDelivery(ctx)
			auth028Must(t, err)
			if notice == nil {
				t.Fatal("missing initial interruption notice")
			}
			auth028Must(t, local.Delivered(ctx, notice.ID, "350.000001"))

			for range 2 {
				claim := authentication034Reclaim(t, s, db, job)
				_, err = local.BindJob(ctx, claim.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"})
				auth028Must(t, err)
				after := authentication034Read(t, db, job.ID)
				authentication034Preserved(t, after, before, 1)
				if after.reason != "" || !after.uncertain.Valid || !after.uncertain.Time.Equal(before.uncertain.Time) {
					t.Fatal("successful authorization did not clear stale status while retaining the same deadline")
				}
				status = progress027Message(t, local, time.Now(), "urgent", "checking")
				progress027Finish(t, local, status, time.Now())
				// Access can be restored before an actual run read succeeds. This
				// remains one interruption; the delivered notice is not reopened.
				_, err = s.RequireUserAuth(ctx, rq)
				auth028Must(t, err)
				repeated := authentication034Read(t, db, job.ID)
				authentication034Preserved(t, repeated, before, 1)
				status = progress027Message(t, local, time.Now(), "urgent", "authentication_unavailable")
				progress027Finish(t, local, status, time.Now())
			}
			var state, slackID string
			var attempts int
			auth028Must(t, db.QueryRow("SELECT slack_delivery_state,slack_message_id,slack_delivery_attempts FROM slack_outgoing_message WHERE id=?", notice.ID).Scan(&state, &slackID, &attempts))
			if state != "delivered" || slackID != "350.000001" || attempts != 1 {
				t.Fatal("status reconciliation modified delivered history")
			}
			// A current confirmation ends the episode. A later outage is
			// allowed one new historical notice with its own uncertainty start.
			authentication034Reclaim(t, s, db, job)
			auth028Must(t, local.RecordObservation(ctx, job.ID, "running", time.Now().UTC()))
			_, err = s.RequireUserAuth(ctx, rq)
			auth028Must(t, err)
			if got := authentication034Read(t, db, job.ID); got.notices != 2 {
				t.Fatalf("a new confirmed interruption did not rearm its notice: %+v", got)
			}
		})
	}
}

func TestAuthenticationRecoveryStillRenewsExpiredSignInInvitation(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			job := authentication033Job(t, s, "renew-after-recovery", "alice", true)
			first := auth028Require(t, s, job, "a")
			_, err := db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().Add(-time.Minute), first.ID)
			auth028Must(t, err)
			claim := authentication034Reclaim(t, s, db, job)
			_, err = gateway.ForThread(s, job.PhysicalThread()).BindJob(ctx, claim.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"})
			auth028Must(t, err)
			second, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_required", TicketHash: strings.Repeat("b", 64), ExpiresAt: time.Now().Add(time.Minute), NoticeText: "Replacement sign-in invitation"})
			auth028Must(t, err)
			if second == nil || second.Attempt == nil || second.Attempt.ID == first.ID || authentication034Read(t, db, job.ID).notices != 2 {
				t.Fatal("episode notice deduplication suppressed an expired invitation renewal")
			}
		})
	}
}
