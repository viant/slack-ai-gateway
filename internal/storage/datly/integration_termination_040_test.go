package datly_test

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestConfiguration040RetiresUnsendableDeliveriesWithoutLosingAudit(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, tc := range []struct {
			name, kind, state string
			attempts          int
		}{
			{"pending_truncated", gateway.DeliveryResponseTruncated, "pending", 1},
			{"failed_response", gateway.DeliveryResponse, "failed", 1},
			{"exhausted_unknown_truncated", gateway.DeliveryResponseTruncated, "delivery_unknown", gateway.MaxDeliveryAttempts},
			{"pending_authentication", gateway.DeliveryAuthenticationNotice, "pending", 1},
			{"pending_failure_notice", gateway.DeliveryFailureNotice, "pending", 1},
		} {
			t.Run(driver+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				root, db := sharedFixture(t, driver)
				original := testIdentity("steward", "A")
				registerNativeIntegrations(t, root, &original)
				old := root.Scope(original.ID)
				now := time.Now().UTC()
				enqueueTerminationQuestion(t, old, "A", "retired", "100.001", gateway.StatusHybrid)
				acknowledgeTerminationStatuses(t, old, "urgent", now)
				job := startSharedSessionJob(t, old)
				storetest.Must(t, old.RecordObservation(ctx, job.ID, "completed", now))
				storetest.Must(t, old.Complete(ctx, job.ID, job.GatewayRequestID, "complete result", []gateway.ReplyPart{{Text: "response", Format: gateway.ReplyPlain}}))
				part, err := old.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if part == nil {
					t.Fatal("missing initial response")
				}
				storetest.Must(t, old.DeliveryUnknown(ctx, part.ID))
				acknowledgeTerminationStatuses(t, old, "urgent", now.Add(time.Second))
				// Preserve a real first-attempt receipt while representing either
				// queued retry or pre-040 terminal/exhausted parent metadata. Old
				// counters may exceed the history available after an upgrade.
				_, err = db.Exec(`UPDATE slack_outgoing_message SET slack_message_kind=?,slack_delivery_state=?,slack_delivery_attempts=?,slack_delivery_next_attempt_at=? WHERE id=?`, tc.kind, tc.state, tc.attempts, now.Add(time.Hour), part.ID)
				storetest.Must(t, err)
				audit := func() []storage.SlackDeliveryAttemptMetadata {
					t.Helper()
					status, err := root.Status(ctx, 20)
					storetest.Must(t, err)
					var rows []storage.SlackDeliveryAttemptMetadata
					for _, a := range status.SlackDeliveryAttempts {
						if a.OutgoingMessageID == part.ID {
							rows = append(rows, a)
						}
					}
					return rows
				}
				before := audit()
				if len(before) != 1 || before[0].Outcome != string(gateway.DeliveryOutcomeUnknown) {
					t.Fatal("fixture lost its native uncertain receipt")
				}
				changed := original
				changed.BackendAgentID = "replacement"
				registerNativeIntegrations(t, root, &changed)
				current := root.Scope(changed.ID)
				var state string
				var attempts int
				var retry sql.NullTime
				storetest.Must(t, db.QueryRow("SELECT slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at FROM slack_outgoing_message WHERE id=?", part.ID).Scan(&state, &attempts, &retry))
				if state != "abandoned" || attempts != tc.attempts || retry.Valid || !reflect.DeepEqual(audit(), before) {
					t.Fatalf("inactive delivery was not retired without rewriting its audit: state=%s attempts=%d retry=%v", state, attempts, retry)
				}
				acknowledgeTerminationStatuses(t, current, "integration_terminal", now.Add(time.Second))
				// Only an unfinished response requires a configuration notice;
				// retired authentication/failure notices remain local audit.
				if gateway.ResponseDelivery(tc.kind) {
					notice, err := current.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if notice == nil || notice.Kind != gateway.DeliveryIntegrationNotice || notice.ID == part.ID {
						t.Fatalf("replacement transport did not retain its terminal notice: %+v", notice)
					}
					storetest.Must(t, current.Delivered(ctx, notice.ID, "confirmed-notice"))
				}
				registerNativeIntegrations(t, root, &changed)
				if next, err := root.Scope(changed.ID).ClaimDelivery(ctx); err != nil || next != nil || !reflect.DeepEqual(audit(), before) {
					t.Fatalf("retired assignment restarted a publication or changed attempt history: %+v %v", next, err)
				}
				oldAt := now.Add(-14 * 24 * time.Hour)
				_, err = db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", oldAt, job.ID)
				storetest.Must(t, err)
				_, err = db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", oldAt, job.ID)
				storetest.Must(t, err)
				page, err := root.(gateway.RetentionStore).RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionContent, Name: original.Name, Cutoff: now.Add(-7 * 24 * time.Hour), Limit: 20})
				storetest.Must(t, err)
				if len(page.Candidates) != 1 || page.Candidates[0].JobID != job.ID {
					t.Fatalf("retired publication stranded content retention: %+v", page.Candidates)
				}
			})
		}
	}
}

func TestConfiguration040PreservesCompletedShortenedMultipartStatus(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			original := testIdentity("steward", "A")
			registerNativeIntegrations(t, root, &original)
			old := root.Scope(original.ID)
			now := time.Now().UTC()
			enqueueTerminationQuestion(t, old, "A", "shortened", "100.001", gateway.StatusHybrid)
			acknowledgeTerminationStatuses(t, old, "urgent", now)
			job := startSharedSessionJob(t, old)
			storetest.Must(t, old.RecordObservation(ctx, job.ID, "completed", now))
			storetest.Must(t, old.Complete(ctx, job.ID, job.GatewayRequestID, "complete result", []gateway.ReplyPart{{Text: "first response rejected because of length", Format: gateway.ReplyPlain}, {Text: "second", Format: gateway.ReplyPlain}}))
			part, err := old.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if part == nil {
				t.Fatal("missing original response")
			}
			storetest.Must(t, old.FinishDelivery(ctx, *part, gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeRejected, Code: "msg_too_long", Category: "slack_api_error", FinishedAt: now, Replacement: &gateway.DeliveryReplacement{Mode: gateway.ReplacementShorten, Parts: []gateway.ReplyPart{{Text: "shorter response", Format: gateway.ReplyPlain}}}}))
			// Advance only the persisted retry deadline; claim and receipt still
			// use the native path and its original counter/history.
			_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_next_attempt_at=? WHERE id=?", now.Add(-time.Second), part.ID)
			storetest.Must(t, err)
			retry, err := old.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if retry == nil || retry.ID != part.ID || retry.Kind != gateway.DeliveryResponseTruncated {
				t.Fatalf("native truncation lost the queued replacement: %+v", retry)
			}
			storetest.Must(t, old.Delivered(ctx, retry.ID, "confirmed-shortened"))
			acknowledgeTerminationStatuses(t, old, "urgent", now.Add(time.Second))
			var phase string
			storetest.Must(t, db.QueryRow("SELECT slack_progress_phase FROM gateway_job WHERE id=?", job.ID).Scan(&phase))
			if phase != "completed_shortened" {
				t.Fatalf("fixture did not settle shortened completion: %s", phase)
			}
			before := readTerminationRevisions(t, db, job.ID)
			changed := original
			changed.BackendAgentID = "replacement"
			for range 2 {
				registerNativeIntegrations(t, root, &changed)
				if after := readTerminationRevisions(t, db, job.ID); after != before {
					t.Fatalf("assignment closure replaced a completed shortened result: before=%+v after=%+v", before, after)
				}
				var reason string
				storetest.Must(t, db.QueryRow("SELECT slack_progress_phase,gateway_execution_reason FROM gateway_job WHERE id=?", job.ID).Scan(&phase, &reason))
				if phase != "completed_shortened" || gateway.IntegrationTermination(reason) {
					t.Fatalf("completed shortened answer was treated as unfinished: phase=%s reason=%s", phase, reason)
				}
				if next, err := root.Scope(changed.ID).ClaimDelivery(ctx); err != nil || next != nil {
					t.Fatalf("completed shortened answer produced another publication: %+v %v", next, err)
				}
			}
		})
	}
}
