package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestDelivery034DiagnosticsReachRuntimeWithoutChangingDeliveryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, category, code, state, outcome string
		status                               int
		err                                  error
	}{
		{"http", "http_error", "", "pending", "unknown", 503, &gateway.SendError{Kind: gateway.SendUnknown, Category: "http_error", HTTPStatus: 503}},
		{"slack", "slack_api_error", "internal_error", "pending", "unknown", 0, &gateway.SendError{Kind: gateway.SendUnknown, Category: "slack_api_error", Code: "internal_error"}},
		{"rejected", "slack_api_error", "invalid_blocks", "abandoned", "rejected", 0, &gateway.SendError{Kind: gateway.SendRejected, Category: "slack_api_error", Code: "invalid_blocks"}},
		{"timeout", "timeout", "", "pending", "unknown", 0, &gateway.SendError{Kind: gateway.SendUnknown, Category: "timeout"}},
		{"unclassified", "unknown", "", "pending", "unknown", 0, errors.New("private-raw-error-marker")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, store, backend := setup(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			message := storetest.Message("diagnostics", "one", "alice")
			message.Text = "private-question-marker"
			_, err := store.Enqueue(ctx, message)
			storetest.Must(t, err)
			job, err := store.ClaimJob(ctx)
			storetest.Must(t, err)
			if job == nil {
				t.Fatal("missing queued question")
			}
			storetest.Must(t, store.Complete(ctx, job.ID, "", "private-answer-marker", []gateway.ReplyPart{{Text: "private-answer-marker", Format: gateway.ReplyPlain}}))

			var attempts atomic.Int32
			r.Sender = senderFunc(func(_ context.Context, d gateway.SlackOutgoingMessage) (string, error) {
				attempts.Add(1)
				if d.Text != "private-answer-marker" {
					t.Error("sender did not receive the saved response")
				}
				time.Sleep(time.Millisecond)
				return "", tc.err
			})
			var logs bytes.Buffer
			r.Log = slog.New(slog.NewJSONHandler(logWriterFunc(func(p []byte) (int, error) {
				n, err := logs.Write(p)
				if bytes.Contains(p, []byte(`"msg":"delivery_requires_attention"`)) {
					cancel()
				}
				return n, err
			}), nil))
			storetest.Must(t, r.Run(ctx))
			if attempts.Load() != 1 || backend.queries.Load() != 0 {
				t.Fatal("diagnostics retried a delivery or re-executed its question")
			}
			status, err := store.Status(context.Background(), 10)
			storetest.Must(t, err)
			responseIndex, notices := -1, 0
			for i, part := range status.SlackOutgoingMessages {
				if part.JobID != job.ID {
					t.Fatal("diagnostics included an unrelated delivery")
				}
				switch part.Kind {
				case gateway.DeliveryResponse:
					if responseIndex >= 0 {
						t.Fatal("diagnostics duplicated the original response")
					}
					responseIndex = i
				case gateway.DeliveryFailureNotice:
					notices++
					if part.State != "pending" || part.Attempts != 0 {
						t.Fatal("runtime did not preserve the unstarted failure notice")
					}
				default:
					t.Fatalf("unexpected outgoing kind %q", part.Kind)
				}
			}
			wantNotices := 0
			if tc.state == "abandoned" {
				wantNotices = 1
			}
			if responseIndex < 0 || notices != wantNotices || len(status.SlackOutgoingMessages) != 1+wantNotices {
				t.Fatal("diagnostics lost the response or queued an unexpected notice")
			}
			delivery := status.SlackOutgoingMessages[responseIndex]
			if delivery.State != tc.state || delivery.Attempts != 1 {
				t.Fatalf("delivery state=%s attempts=%d", delivery.State, delivery.Attempts)
			}
			if len(status.SlackDeliveryAttempts) != 1 {
				t.Fatal("publication history did not retain the single observed attempt")
			}
			attempt := status.SlackDeliveryAttempts[0]
			if attempt.OutgoingMessageID != delivery.ID || attempt.JobID != job.ID || attempt.AttemptNumber != 1 ||
				attempt.Outcome != tc.outcome || attempt.ErrorCode != tc.code || attempt.ErrorCategory != tc.category ||
				attempt.FinishedAt == nil || attempt.DurationMS == nil || *attempt.DurationMS < 1 || attempt.SlackTS != "" {
				t.Fatalf("unexpected publication history: %+v", attempt)
			}
			if tc.status == 0 {
				if attempt.HTTPStatus != nil {
					t.Fatal("history invented an HTTP status")
				}
			} else if attempt.HTTPStatus == nil || *attempt.HTTPStatus != tc.status {
				t.Fatal("history lost the known HTTP status")
			}
			if tc.state == "pending" {
				if delivery.NextAttemptAt != *attempt.FinishedAt+gateway.DeliveryRetryDelay(1).Milliseconds() {
					t.Fatal("uncertain publication lost its per-part backoff")
				}
			} else if delivery.NextAttemptAt != 0 {
				t.Fatal("permanently rejected response retained a retry deadline")
			}
			var records []map[string]any
			for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
				if bytes.Contains(line, []byte(`"msg":"delivery_requires_attention"`)) {
					var record map[string]any
					storetest.Must(t, json.Unmarshal(line, &record))
					records = append(records, record)
				}
			}
			if len(records) != 1 {
				t.Fatalf("expected one diagnostic event, got %d", len(records))
			}
			record := records[0]
			if record["job_id"] != float64(job.ID) || record["delivery_id"] != float64(delivery.ID) || record["state"] != tc.state || record["category"] != tc.category || record["level"] != "WARN" {
				t.Fatalf("unexpected diagnostic metadata: %+v", record)
			}
			if duration, ok := record["duration_ms"].(float64); !ok || duration < 1 {
				t.Fatal("delivery attempt duration was not recorded")
			}
			if tc.code == "" {
				if _, exists := record["slack_code"]; exists {
					t.Fatal("invented a Slack error code")
				}
			} else if record["slack_code"] != tc.code {
				t.Fatal("lost the adapter's safe Slack error code")
			}
			if tc.status == 0 {
				if _, exists := record["http_status"]; exists {
					t.Fatal("invented an HTTP response status")
				}
			} else if record["http_status"] != float64(tc.status) {
				t.Fatal("lost the native HTTP status")
			}
			if strings.Contains(logs.String(), "private-") {
				t.Fatal("diagnostics exposed a question, answer or raw error")
			}
			metadata, err := json.Marshal(status)
			storetest.Must(t, err)
			if bytes.Contains(metadata, []byte("private-")) {
				t.Fatal("durable history exposed a question, answer or raw error")
			}
		})
	}
}
