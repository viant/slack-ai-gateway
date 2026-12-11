package datly_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func settleAccountNoticeStatus(t *testing.T, s gateway.Store) {
	t.Helper()
	for range 8 {
		p, err := s.ClaimStatus(context.Background(), time.Now(), "urgent")
		auth028Must(t, err)
		if p == nil {
			return
		}
		progress027Finish(t, s, p, time.Now())
	}
	t.Fatal("account notice status never settled")
}

func TestAccountMismatch030DurableNoticeAndContinuation(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, test := range []struct {
			mode  gateway.StatusMode
			prior string
		}{
			{gateway.StatusMessage, "delivered"},
			{gateway.StatusHybrid, "delivered"},
			{gateway.StatusAgentSession, "delivered"},
			{gateway.StatusHybrid, "failed"},
			{gateway.StatusHybrid, "delivery_unknown"},
		} {
			t.Run(driver+"/"+string(test.mode)+"/"+test.prior, func(t *testing.T) {
				ctx := context.Background()
				s, db := auth028Fixture(t, driver)
				m := storetest.Message("first", "300.000001", "alice")
				m.Surface, m.ChannelID, m.StatusMode = gateway.SurfaceDirectMessage, "Dalice", test.mode
				_, err := s.Enqueue(ctx, m)
				auth028Must(t, err)
				first, err := s.ClaimJob(ctx)
				auth028Must(t, err)
				original := gateway.Decision{Mode: "slack_user", PrincipalID: "alice-login", OwnerID: "alice"}
				binding, err := s.BindJob(ctx, first.ID, original)
				auth028Must(t, err)
				auth028Must(t, s.BeginCreate(ctx, binding.ID))
				auth028Must(t, s.SetConversation(ctx, binding.ID, "existing-conversation"))
				auth028Must(t, s.BeginQuery(ctx, first.ID))
				settleAccountNoticeStatus(t, s)
				auth028Must(t, s.RecordObservation(ctx, first.ID, "completed", time.Now()))
				auth028Must(t, s.Complete(ctx, first.ID, first.GatewayRequestID, "answer", []gateway.ReplyPart{{Text: "answer", Format: gateway.ReplyPlain}}))
				prior, err := s.ClaimDelivery(ctx)
				auth028Must(t, err)
				if prior == nil {
					t.Fatal("missing original response")
				}
				switch test.prior {
				case "failed":
					auth028Must(t, s.FailDelivery(ctx, prior.ID))
				case "delivery_unknown":
					auth028Must(t, s.DeliveryUnknown(ctx, prior.ID))
					// Model an exhausted legacy response. New runtimes finalize it
					// locally before dispatching the independent account notice.
					_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_attempts=? WHERE id=?", gateway.MaxDeliveryAttempts, prior.ID)
					auth028Must(t, err)
				default:
					auth028Must(t, s.Delivered(ctx, prior.ID, "300.000002"))
				}
				m.EventID, m.MessageTS = "wrong-account", "300.000003"
				_, err = s.Enqueue(ctx, m)
				auth028Must(t, err)
				job, err := s.ClaimJob(ctx)
				auth028Must(t, err)
				failure := &gateway.BackendAccountMismatchError{ExpectedPrincipalID: original.PrincipalID, ActualPrincipalID: "bob-login"}
				auth028Must(t, s.Reject(ctx, job.ID, gateway.BackendAccountMismatchReason, gateway.ReplyPart{Text: failure.Notice(), Format: gateway.ReplyPlain}))
				inserted, err := s.Enqueue(ctx, m)
				auth028Must(t, err)
				if inserted {
					t.Fatal("redelivery created another rejected prompt")
				}
				// Startup recovery must retain this pending notice and terminal job.
				auth028Must(t, s.Recover(ctx))
				settleAccountNoticeStatus(t, s)
				if test.prior != "delivered" {
					legacy, err := s.ClaimDelivery(ctx)
					auth028Must(t, err)
					wantAttempts := 1
					if test.prior == "delivery_unknown" {
						wantAttempts = gateway.MaxDeliveryAttempts
					}
					if legacy == nil || legacy.ID != prior.ID || !legacy.FinalizeOnly || legacy.State != test.prior || legacy.Attempts != wantAttempts {
						t.Fatalf("legacy response was not offered for local finalization: %+v", legacy)
					}
					auth028Must(t, s.FinishDelivery(ctx, *legacy, gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeNotSent}))
					var state, outcome string
					var attempts, history int
					auth028Must(t, db.QueryRow("SELECT slack_delivery_state,slack_delivery_attempts FROM slack_outgoing_message WHERE id=?", prior.ID).Scan(&state, &attempts))
					auth028Must(t, db.QueryRow("SELECT COUNT(*),MIN(outcome) FROM slack_delivery_attempt WHERE outgoing_message_id=?", prior.ID).Scan(&history, &outcome))
					wantOutcome := "rejected"
					if test.prior == "delivery_unknown" {
						wantOutcome = "unknown"
					}
					if state != "abandoned" || attempts != wantAttempts || history != 1 || outcome != wantOutcome {
						t.Fatal("local finalization retried the response or fabricated attempt history")
					}
				}
				notice, err := s.ClaimDelivery(ctx)
				auth028Must(t, err)
				if notice == nil || notice.JobID != job.ID || notice.Kind != gateway.DeliveryAuthenticationNotice || notice.Part >= 0 || notice.Format != gateway.ReplyPlain || !strings.Contains(notice.Text, "alice-login") || !strings.Contains(notice.Text, "bob-login") {
					t.Fatal("missing independent account explanation")
				}
				metadata, err := s.GetDeliveryContext(ctx, *notice)
				auth028Must(t, err)
				if metadata.Message.AuthorID != "alice" || metadata.Message.ThreadKey != m.ThreadKey {
					t.Fatal("notice changed the original Slack destination")
				}
				auth028Must(t, s.Delivered(ctx, notice.ID, "300.000004"))
				settleAccountNoticeStatus(t, s)
				var state, outcome, reason string
				auth028Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,gateway_execution_reason FROM gateway_job WHERE id=?", job.ID).Scan(&state, &outcome, &reason))
				if state != "rejected" || outcome != "not_submitted" || reason != gateway.BackendAccountMismatchReason {
					t.Fatal("delivering a notice changed the rejected execution")
				}
				if test.mode != gateway.StatusMessage && test.prior == "delivered" {
					var status string
					auth028Must(t, db.QueryRow("SELECT slack_agent_desired_status FROM slack_agent_session_publication").Scan(&status))
					if status != "active" {
						t.Fatal("native status remained processing after the rejection notice")
					}
				}
				var attempts, messages int
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&attempts))
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&messages))
				if attempts != 0 || messages != 1 {
					t.Fatal("account explanation created a login attempt or duplicate notice")
				}
				m.EventID, m.MessageTS = "original-account-returned", "300.000005"
				_, err = s.Enqueue(ctx, m)
				auth028Must(t, err)
				next, err := s.ClaimJob(ctx)
				auth028Must(t, err)
				reused, err := s.BindJob(ctx, next.ID, original)
				auth028Must(t, err)
				if reused.ID != binding.ID || reused.ConversationID != "existing-conversation" || reused.State != "ready" {
					t.Fatal("account mismatch closed or replaced the original conversation")
				}
			})
		}
	}
}

func TestAccountMismatch030NoticeFailureRollsBackRejection(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			job := auth028Job(t, s, "atomic-notice", "alice", false)
			trigger := "CREATE TRIGGER fail_account_notice BEFORE INSERT ON slack_outgoing_message BEGIN SELECT RAISE(ABORT,'synthetic_notice_failure'); END"
			if driver == "mysql" {
				trigger = "CREATE TRIGGER fail_account_notice BEFORE INSERT ON slack_outgoing_message FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='synthetic_notice_failure'"
			}
			_, err := db.Exec(trigger)
			auth028Must(t, err)
			part := gateway.ReplyPart{Text: "synthetic account mismatch", Format: gateway.ReplyPlain}
			if err = s.Reject(ctx, job.ID, gateway.BackendAccountMismatchReason, part); err == nil {
				t.Fatal("injected outbox failure did not fail the operation")
			}
			var state string
			var count int
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state FROM gateway_job WHERE id=?", job.ID).Scan(&state))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", job.ID).Scan(&count))
			if state != "processing" || count != 0 {
				t.Fatal("failed notice committed a partial rejection")
			}
			_, err = db.Exec("DROP TRIGGER fail_account_notice")
			auth028Must(t, err)
			auth028Must(t, s.Reject(ctx, job.ID, gateway.BackendAccountMismatchReason, part))
		})
	}
}
