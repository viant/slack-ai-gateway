package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestStatus043NativeFailureReachesExistingRuntimeProgressLog(t *testing.T) {
	r, store, backend := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	message := storetest.Message("status-043-runtime", "430.000001", "alice")
	message.Text = "privateStatusQuestion"
	_, err := store.Enqueue(ctx, message)
	storetest.Must(t, err)
	backend.query = func(ctx context.Context, _ gateway.Query) (gateway.Turn, error) {
		<-ctx.Done()
		return gateway.Turn{}, ctx.Err()
	}
	var sends atomic.Int32
	claimed := make(chan gateway.GatewayJobProgress, 8)
	r.Sender = statusRuntimeSender{senderFunc: func(context.Context, gateway.SlackOutgoingMessage) (string, error) {
		t.Error("unfinished request unexpectedly published a response")
		return "", nil
	}, status: func(_ context.Context, progress gateway.GatewayJobProgress, _ string) (string, error) {
		sends.Add(1)
		claimed <- progress
		return "", &gateway.SendError{Kind: gateway.SendRejected, TokenType: "bot", Phase: "send_message", Operation: "chat.postMessage",
			Code: "missing_scope", Category: "slack_api_error", HTTPStatus: 200, Stage: "response", ErrorOrigin: "slack_api",
			Diagnostics: &gateway.DeliveryDiagnostics{Messages: []string{"status rejected; token=privateRuntimeStatusCredential"},
				Warnings: []string{"native warning"}, Needed: "chat:write", Provided: "users:read", ErrorMessages: []string{"missing chat permission"},
				Errors: []gateway.DeliveryDiagnosticError{{Message: "missing permission", Pointer: "/status"}}}}
	}}
	var logs bytes.Buffer
	r.Log = slog.New(slog.NewJSONHandler(logWriterFunc(func(p []byte) (int, error) {
		n, err := logs.Write(p)
		if bytes.Contains(p, []byte(`"msg":"job_progress"`)) {
			cancel()
		}
		return n, err
	}), nil))
	if err := r.Run(ctx); err != nil {
		t.Fatalf("runtime failed: %v, log=%s", err, logs.String())
	}
	if sends.Load() != 1 {
		t.Fatalf("logging repeated the failed status: %d sends", sends.Load())
	}
	progress := <-claimed
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var record map[string]any
		storetest.Must(t, json.Unmarshal(line, &record))
		if record["msg"] == "job_progress" {
			records = append(records, record)
		}
	}
	if len(records) != 1 {
		t.Fatalf("expected the existing single progress event: %s", logs.String())
	}
	record := records[0]
	if record["job_id"] != float64(progress.JobID) || record["target"] != string(progress.Target) || record["revision"] != float64(progress.Revision) || record["phase"] != progress.Phase || record["state"] != "failed" || record["reason"] != "missing_scope" || record["level"] != "WARN" {
		t.Fatalf("native status correlation or policy changed: %+v", record)
	}
	if record["operation"] != "chat.postMessage" || record["slack_phase"] != "send_message" || record["outcome"] != "rejected" || record["slack_code"] != "missing_scope" || record["error_category"] != "slack_api_error" || record["http_status"] != float64(200) || record["stage"] != "response" || record["error_origin"] != "slack_api" {
		t.Fatalf("runtime discarded selected native facts: %+v", record)
	}
	encoded, ok := record["details"].(string)
	var details gateway.DeliveryDiagnostics
	if !ok || json.Unmarshal([]byte(encoded), &details) != nil || len(details.Messages) != 1 || len(details.Warnings) != 1 || len(details.Errors) != 1 || details.Errors[0].Pointer != "/status" || details.Needed != "chat:write" || details.Provided != "users:read" || len(details.ErrorMessages) != 1 || !details.Redacted {
		t.Fatalf("runtime lost selected safe response details: %+v", record)
	}
	for _, secret := range []string{"privateRuntimeStatusCredential", "privateStatusQuestion"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("runtime status log leaked %q", secret)
		}
	}
	snapshot, err := store.Status(context.Background(), 20)
	storetest.Must(t, err)
	if len(snapshot.SlackOutgoingMessages) != 0 || len(snapshot.SlackDeliveryAttempts) != 0 || len(snapshot.GatewayJobs) != 1 || snapshot.GatewayJobs[0].ProgressState != "failed" || snapshot.GatewayJobs[0].ProgressReason != "missing_scope" {
		t.Fatalf("diagnostics changed the native status or invented outbox history: %+v", snapshot)
	}
}

func TestStatus043SuccessfulRefreshesKeepExistingProgressLogFrequency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, store, backend := setup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := store.Enqueue(ctx, storetest.Message("status-043-refresh", "431.000001", "alice"))
		storetest.Must(t, err)
		backend.query = func(ctx context.Context, _ gateway.Query) (gateway.Turn, error) {
			<-ctx.Done()
			return gateway.Turn{}, ctx.Err()
		}
		r.StatusRefreshInterval = time.Second
		var sends, progressLogs atomic.Int32
		r.Sender = statusRuntimeSender{senderFunc: func(context.Context, gateway.SlackOutgoingMessage) (string, error) {
			t.Error("unfinished request unexpectedly published a response")
			return "", nil
		}, status: func(_ context.Context, progress gateway.GatewayJobProgress, _ string) (string, error) {
			sends.Add(1)
			if progress.SlackTS != "" {
				return progress.SlackTS, nil
			}
			return "431.000010", nil
		}}
		var logs bytes.Buffer
		r.Log = slog.New(slog.NewJSONHandler(logWriterFunc(func(p []byte) (int, error) {
			n, err := logs.Write(p)
			if bytes.Contains(p, []byte(`"msg":"job_progress"`)) && progressLogs.Add(1) == 4 {
				cancel()
			}
			return n, err
		}), nil))
		storetest.Must(t, r.Run(ctx))
		if sends.Load() != 4 || progressLogs.Load() != sends.Load() {
			t.Fatalf("success logging changed frequency: sends=%d progress_logs=%d", sends.Load(), progressLogs.Load())
		}
		var refreshes int
		for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
			var record map[string]any
			storetest.Must(t, json.Unmarshal(line, &record))
			if record["msg"] == "status_receipt_persistence_failed" {
				t.Fatalf("successful status created a separate diagnostic event: %+v", record)
			}
			if record["msg"] != "job_progress" {
				continue
			}
			if record["level"] != "INFO" || record["reason"] != "" || record["acknowledged"] != true {
				t.Fatalf("successful refresh changed its existing event: %+v", record)
			}
			for _, key := range []string{"details", "outcome", "operation", "slack_code", "error_category", "http_status", "retry_after_ms"} {
				if _, ok := record[key]; ok {
					t.Fatalf("successful refresh acquired error diagnostics %q: %+v", key, record)
				}
			}
			if _, firstAcknowledgement := record["ack_latency_ms"]; !firstAcknowledgement {
				refreshes++
			}
		}
		if refreshes < 2 {
			t.Fatalf("test did not exercise repeated successful refreshes: %s", logs.String())
		}
	})
}
