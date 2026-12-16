package slack

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Both database paths use owned test fixtures. The Slack peer is local HTTP;
// publication still goes through the pinned SDK, adapter and native writer.
func TestNativeSlackDiagnostics041ReachDurableAttempt(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := intakeDurabilityFixture(t, driver)
			integration := storetest.RegisterDefault(t, root)
			store := root.Scope(integration)
			message := storetest.Message("diagnostics041-native", "410.000001", "alice")
			message.StatusMode = gateway.StatusMessage
			_, err := store.Enqueue(ctx, message)
			storetest.Must(t, err)
			job, err := store.ClaimJob(ctx)
			storetest.Must(t, err)
			if job == nil {
				t.Fatal("missing native job claim")
			}
			binding, err := store.BindJob(ctx, job.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
			storetest.Must(t, err)
			storetest.Must(t, store.BeginCreate(ctx, binding.ID))
			storetest.Must(t, store.SetConversation(ctx, binding.ID, "diagnostics041-existing"))
			storetest.Must(t, store.BeginQuery(ctx, job.ID))
			storetest.Must(t, store.RecordObservation(ctx, job.ID, "completed", time.Now().UTC()))
			storetest.Must(t, store.Complete(ctx, job.ID, job.GatewayRequestID, "preserved canonical result", []gateway.ReplyPart{{Text: "Original **reply**", Format: gateway.ReplyMarkdown}}))

			body := `{"ok":false,"error":"invalid_blocks","errors":[{"code":"invalid_field","message":"Keep this field diagnostic","pointer":"/blocks/49","related_component":"blocks"}],"response_metadata":{"messages":["Keep this useful detail; token=private-secret041"],"warnings":["synthetic_warning"]},"needed":"chat:write,files:read","provided":"app_mentions:read users:read","error_messages":["Keep top-level error detail; password=top-level-secret042"]}`
			sender, calls := diagnosticSender041(t, 200, body, "")
			worker := gateway.DeliveryWorker{Store: store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"), DisplayName: "Example Assistant", ConversationURL: func(string) string { return "https://backend.example.test/conversation/diagnostics041-existing" }}
			worked, err := worker.Step(ctx)
			var issue *gateway.DeliveryIssue
			if !worked || !errors.As(err, &issue) || issue.State != "skipped" || issue.Code != "invalid_blocks" || calls.Load() != 1 {
				t.Fatalf("native failure did not finish its one observed attempt: worked=%v err=%v", worked, err)
			}

			snapshot, err := store.Status(ctx, 20)
			storetest.Must(t, err)
			if len(snapshot.SlackDeliveryAttempts) != 1 {
				t.Fatalf("native path lost or repeated history: %d attempts", len(snapshot.SlackDeliveryAttempts))
			}
			a := snapshot.SlackDeliveryAttempts[0]
			if a.JobID != job.ID || a.AttemptNumber != 1 || a.Outcome != "rejected" || a.ErrorCode != "invalid_blocks" || a.ErrorCategory != "slack_api_error" || a.HTTPStatus != nil || a.SlackRequestID != nil || a.FinishedAt == nil || a.DurationMS == nil || a.NextAttemptAt != nil {
				t.Fatalf("native observation was altered or unavailable facts invented: %+v", a)
			}
			if a.Operation == nil || *a.Operation != "chat.postMessage" || a.Stage == nil || *a.Stage != "response" || a.ErrorOrigin == nil || *a.ErrorOrigin != "slack_api" || a.Decision == nil || *a.Decision != "plain_fallback" || a.Details == nil {
				t.Fatalf("native writer/projection lost operation, stage, origin or decision: %+v", a)
			}
			var detail gateway.DeliveryDiagnostics
			storetest.Must(t, json.Unmarshal([]byte(*a.Details), &detail))
			if !detail.Redacted || len(detail.Messages) != 1 || !strings.Contains(detail.Messages[0], "Keep this useful detail") || len(detail.Errors) != 1 || detail.Errors[0].Pointer != "/blocks/49" || detail.Errors[0].Message != "Keep this field diagnostic" || len(detail.Warnings) != 1 || detail.Warnings[0] != "synthetic_warning" || strings.Contains(*a.Details, "private-secret041") {
				t.Fatalf("structured SDK facts did not survive the entire native path safely: %+v", detail)
			}
			if detail.Needed != "chat:write,files:read" || detail.Provided != "app_mentions:read users:read" || len(detail.ErrorMessages) != 1 || detail.ErrorMessages[0] != "Keep top-level error detail; password=[REDACTED]" || strings.Contains(*a.Details, "top-level-secret042") {
				t.Fatalf("direct SDK fields were changed, lost or unredacted in durable history: %+v", detail)
			}
			if issue.Diagnostics == nil || gateway.DeliveryDiagnosticsJSON(*issue.Diagnostics) != *a.Details {
				t.Fatal("runtime diagnostic observation differs from the persisted attempt")
			}
			if detail.Shortening != nil || detail.Recovery == nil || detail.Recovery.Mode != "plain_fallback" || detail.Recovery.SourceOutgoingMessageID != a.OutgoingMessageID || detail.Recovery.ReplacementParts != 1 {
				t.Fatal("lossless fallback was mislabeled or lost typed recovery evidence")
			}
			var responses, notices int
			for _, outgoing := range snapshot.SlackOutgoingMessages {
				if outgoing.Kind == gateway.DeliveryResponse {
					responses++
					if outgoing.ID == a.OutgoingMessageID {
						if outgoing.State != "skipped" || outgoing.Attempts != 1 || outgoing.NextAttemptAt != 0 {
							t.Fatalf("rejected source/history was changed or remained retryable: %+v", outgoing)
						}
					} else if outgoing.State != "pending" || outgoing.Attempts != 0 || outgoing.NextAttemptAt != 0 {
						t.Fatalf("new plain publication consumed an attempt or changed format: %+v", outgoing)
					}
				} else if outgoing.Kind == gateway.DeliveryFailureNotice {
					notices++
					if outgoing.Attempts != 0 || outgoing.State != "pending" {
						t.Fatal("creating history sent or consumed the failure notice")
					}
				}
			}
			if responses != 2 || notices != 0 {
				t.Fatalf("native disposition duplicated or lost the response/notice: responses=%d notices=%d", responses, notices)
			}
			var source, sourceFormat, plain string
			storetest.Must(t, db.QueryRowContext(ctx, "SELECT slack_message_text,slack_message_format FROM slack_outgoing_message WHERE id=?", a.OutgoingMessageID).Scan(&source, &sourceFormat))
			storetest.Must(t, db.QueryRowContext(ctx, "SELECT slack_message_text FROM slack_outgoing_message WHERE job_id=? AND slack_message_format='plain'", job.ID).Scan(&plain))
			if source != "Original **reply**" || sourceFormat != "markdown" || plain != source {
				t.Fatal("retained source or literal plain representation changed")
			}
			var canonical string
			storetest.Must(t, db.QueryRowContext(ctx, "SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", job.ID).Scan(&canonical))
			if canonical != "preserved canonical result" {
				t.Fatal("publication diagnostics changed the canonical backend result")
			}
		})
	}
}
