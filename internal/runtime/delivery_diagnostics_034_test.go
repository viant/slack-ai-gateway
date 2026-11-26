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
		name, category, code, state string
		status                      int
		err                         error
	}{
		{"http", "http_error", "", "delivery_unknown", 503, &gateway.SendError{Kind: gateway.SendUnknown, Category: "http_error", HTTPStatus: 503}},
		{"slack", "slack_api_error", "internal_error", "delivery_unknown", 0, &gateway.SendError{Kind: gateway.SendUnknown, Category: "slack_api_error", Code: "internal_error"}},
		{"rejected", "slack_api_error", "invalid_blocks", "failed", 0, &gateway.SendError{Kind: gateway.SendRejected, Category: "slack_api_error", Code: "invalid_blocks"}},
		{"timeout", "timeout", "", "delivery_unknown", 0, &gateway.SendError{Kind: gateway.SendUnknown, Category: "timeout"}},
		{"unclassified", "unknown", "", "delivery_unknown", 0, errors.New("private-raw-error-marker")},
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
			if len(status.SlackOutgoingMessages) != 1 {
				t.Fatal("diagnostics changed the outbox")
			}
			delivery := status.SlackOutgoingMessages[0]
			if delivery.State != tc.state || delivery.Attempts != 1 {
				t.Fatalf("delivery state=%s attempts=%d", delivery.State, delivery.Attempts)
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
			if next, err := fixtureThread(store, "one").ClaimDelivery(context.Background()); err != nil || next != nil {
				t.Fatalf("terminal delivery was automatically retried: delivery=%+v error=%v", next, err)
			}
		})
	}
}
