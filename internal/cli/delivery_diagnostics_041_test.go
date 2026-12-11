package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/viant/scy"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestStatusDeliveryDiagnostics041JSONPreservesObservedAndUnknownFields(t *testing.T) {
	path := writeConfig(t, "storage: {driver: mysql, dsn: 'test:unused@tcp(127.0.0.1:3309)/fixture'}\n")
	operation, stage, origin, decision := "chat.postMessage", "send_message", "slack_api", "retry"
	kind, format, hash, version := "response", "markdown", "observed-payload-hash", "test-build"
	limit, characters, byteCount, zero, next := 3, 12, int64(16), int64(0), int64(1234567)
	snapshot := &storage.Status{SlackDeliveryAttempts: []storage.SlackDeliveryAttemptMetadata{
		{ID: 2, Operation: &operation, Stage: &stage, ErrorOrigin: &origin, Decision: &decision, MaxAttempts: &limit,
			RetryAfterMS: &zero, NextAttemptAt: &next, PayloadKind: &kind, PayloadFormat: &format,
			PayloadCharacters: &characters, PayloadBytes: &byteCount, PayloadSHA256: &hash, ApplicationVersion: &version},
		{ID: 1}, // A legacy attempt has no invented metadata or decoded free text.
	}}
	s := &operatorStore{snapshot: snapshot}
	deps := dependencies{openMySQL: func(context.Context, string, *scy.Resource) (storage.Store, error) { return s, nil }}
	var out bytes.Buffer
	storetest.Must(t, execute(context.Background(), []string{"status", "--config", path}, &out, deps))
	var encoded struct {
		Attempts []map[string]any `json:"slack_delivery_attempts"`
	}
	storetest.Must(t, json.Unmarshal(out.Bytes(), &encoded))
	if len(encoded.Attempts) != 2 {
		t.Fatalf("missing publication history in CLI JSON: %s", out.String())
	}
	want := map[string]any{"operation": operation, "stage": stage, "error_origin": origin, "decision": decision,
		"max_attempts": float64(limit), "retry_after_ms": float64(0), "next_attempt_at_ms": float64(next),
		"payload_kind": kind, "payload_format": format, "payload_characters": float64(characters),
		"payload_bytes": float64(byteCount), "payload_sha256": hash, "slack_request_id": nil, "application_version": version}
	for key, value := range want {
		actual, ok := encoded.Attempts[0][key]
		if !ok || actual != value {
			t.Errorf("observed field %s=%v present=%v, want %v", key, actual, ok, value)
		}
		if actual, ok := encoded.Attempts[1][key]; !ok || actual != nil {
			t.Errorf("legacy field %s invented a value or omitted explicit unknown: %v present=%v", key, actual, ok)
		}
	}
}
