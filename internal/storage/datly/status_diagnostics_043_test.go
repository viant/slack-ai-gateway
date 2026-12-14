package datly_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type statusNative043Sender struct{ calls int }

func (s *statusNative043Sender) SendStatus(_ context.Context, p gateway.GatewayJobProgress, _ string) (gateway.StatusReceipt, error) {
	s.calls++
	operation := "chat.postMessage"
	if p.Target == gateway.StatusTargetAgentSession {
		operation = "agents.sessions.setStatus"
	}
	return gateway.StatusReceipt{}, &gateway.SendError{Kind: gateway.SendRejected, Operation: operation, Stage: "response", ErrorOrigin: "slack_api", Code: "missing_scope", Category: "slack_api_error",
		Diagnostics: &gateway.DeliveryDiagnostics{Needed: "chat:write", ErrorMessages: []string{"missing permission; token=privateNative043"}}}
}

// The native invocation snapshots its complete command graph. Observations must
// remain available to OnStatus without sending an opaque error wrapper through
// that DB-only contract, or changing persisted status policy/history.
func TestStatus043DiagnosticsStayOutsideNativePersistenceCommand(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			root, db := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			for n, mode := range []gateway.StatusMode{gateway.StatusMessage, gateway.StatusAgentSession} {
				t.Run(string(mode), func(t *testing.T) {
					message := storetest.Message(fmt.Sprintf("native-status043-%d", n), fmt.Sprintf("430.%06d", n), "alice")
					message.StatusMode = mode
					_, err := root.Scope(id).Enqueue(t.Context(), message)
					storetest.Must(t, err)
					store := gateway.ForThread(root.Scope(id), message.PhysicalThread())
					sender := &statusNative043Sender{}
					var logs bytes.Buffer
					callbacks := 0
					log := slog.New(slog.NewJSONHandler(&logs, nil))
					worker := gateway.StatusWorker{Store: store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"), OnStatus: func(p gateway.GatewayJobProgress, result gateway.StatusResult, now time.Time) {
						callbacks++
						if result.Failure == nil || result.Failure.Code != "missing_scope" || result.Outcome != gateway.DeliveryOutcomeRejected || result.Failure.Diagnostics.Needed != "chat:write" {
							t.Fatalf("native persistence discarded the observer's result: %+v", result)
						}
						log.Warn("job_progress", gateway.StatusLogAttrs(p, result, now)...)
					}}
					worked, err := worker.Step(t.Context(), "urgent")
					storetest.Must(t, err)
					if !worked || sender.calls != 1 || callbacks != 1 || strings.Contains(logs.String(), "privateNative043") || !strings.Contains(logs.String(), "[REDACTED]") {
						t.Fatalf("native status/logging path changed: worked=%v calls=%d callbacks=%d logs=%s", worked, sender.calls, callbacks, logs.String())
					}
					worked, err = worker.Step(t.Context(), "urgent")
					storetest.Must(t, err)
					if worked || sender.calls != 1 {
						t.Fatal("diagnostics reactivated a permanently failed status")
					}
					var state, reason string
					query := "SELECT slack_progress_state,slack_progress_reason FROM gateway_job WHERE slack_thread_root_message_id=?"
					if mode == gateway.StatusAgentSession {
						query = "SELECT slack_publication_state,slack_publication_reason FROM slack_agent_session_publication WHERE slack_thread_root_message_id=?"
					}
					storetest.Must(t, db.QueryRow(query, message.RootTS).Scan(&state, &reason))
					if state != "failed" || reason != "missing_scope" {
						t.Fatalf("persisted status disposition changed: %s/%s", state, reason)
					}
				})
			}
			var outgoing, attempts int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message").Scan(&outgoing))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt").Scan(&attempts))
			if outgoing != 0 || attempts != 0 {
				t.Fatal("status diagnostics created outbox/history rows")
			}
		})
	}
}
