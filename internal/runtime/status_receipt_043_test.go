package runtime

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

type status043ReceiptSender struct {
	calls atomic.Int32
	sent  chan gateway.GatewayJobProgress
	err   error
}

func (s *status043ReceiptSender) SendStatus(_ context.Context, progress gateway.GatewayJobProgress, _ string) (gateway.StatusReceipt, error) {
	s.calls.Add(1)
	s.sent <- progress
	if s.err != nil {
		return gateway.StatusReceipt{}, s.err
	}
	if progress.Target == gateway.StatusTargetAgentSession {
		return gateway.StatusReceipt{Acknowledged: true, AgentStatus: progress.SessionState, SessionStatus: progress.SessionState}, nil
	}
	if progress.SlackTS != "" {
		return gateway.StatusReceipt{SlackTS: progress.SlackTS}, nil
	}
	return gateway.StatusReceipt{SlackTS: "430.000002"}, nil
}

func TestActorStatus043LogsKnownObservationWhenNativeReceiptCannotCommit(t *testing.T) {
	for _, operation := range []struct {
		name, method, phase string
		mode                gateway.StatusMode
		update              bool
	}{
		{"post", "chat.postMessage", "send_message", gateway.StatusMessage, false},
		{"update", "chat.update", "update_message", gateway.StatusMessage, true},
		{"session", "agents.sessions.setStatus", "set_session_status", gateway.StatusAgentSession, false},
	} {
		for _, rejected := range []bool{false, true} {
			name := operation.name + "/acknowledged"
			if rejected {
				name = operation.name + "/rejected"
			}
			t.Run(name, func(t *testing.T) {
				f := newActorOutboundFixture(t, 1, 0)
				identity := f.identities[0]
				message := storetest.Message("status-043-receipt", "430.000001", "alice")
				message.AppID, message.StatusMode = identity.AppID, operation.mode
				bound := gateway.ForThread(f.scopes[identity.ID], message.PhysicalThread())
				_, err := bound.Enqueue(f.ctx, message)
				storetest.Must(t, err)
				job, err := bound.ClaimJob(f.ctx)
				storetest.Must(t, err)
				if job == nil {
					t.Fatal("missing native status fixture")
				}
				if operation.update {
					now := time.Now()
					initial, err := bound.ClaimStatus(f.ctx, now, "urgent")
					storetest.Must(t, err)
					if initial == nil || initial.Target != gateway.StatusTargetMessage {
						t.Fatalf("missing native initial message: %+v", initial)
					}
					storetest.Must(t, bound.FinishStatus(f.ctx, *initial, gateway.StatusResult{State: "ready", SlackTS: "430.000010", NextRefreshAt: now.Add(time.Hour)}, now))
					storetest.Must(t, bound.RecordObservation(f.ctx, job.ID, "running", now))
				}
				before, err := f.scopes[identity.ID].Status(f.ctx, 20)
				storetest.Must(t, err)
				want := &gateway.StorageError{Operation: "finish_status", TransactionState: "rolled_back", CompletionObserved: true, Cause: errors.New("password=privateStatusDatabaseError")}
				control := f.control(identity, message.RootTS)
				control.hold, control.commitError = 2, want
				sender := &status043ReceiptSender{sent: make(chan gateway.GatewayJobProgress, 1)}
				code := "missing_scope"
				if rejected {
					kind := gateway.SendRejected
					if operation.mode == gateway.StatusAgentSession {
						kind, code = gateway.SendCredentials, "token_revoked"
					}
					sender.err = &gateway.SendError{Kind: kind, TokenType: "bot", Phase: operation.phase,
						Operation: operation.method, Stage: "response", ErrorOrigin: "slack_api", Code: code, Category: "slack_api_error", HTTPStatus: 200,
						Diagnostics: &gateway.DeliveryDiagnostics{Messages: []string{"status rejected; token=privateStatusCredential"}, Errors: []gateway.DeliveryDiagnosticError{{Message: "invalid status", Pointer: "/status"}}}}
				}
				var logs bytes.Buffer
				var completed atomic.Int32
				worker := &gateway.StatusWorker{Sender: sender, Policy: storetest.Policy(identity.AppID, "T", "shared", "C"),
					Log: slog.New(slog.NewJSONHandler(&logs, nil)), OnStatus: func(gateway.GatewayJobProgress, gateway.StatusResult, time.Time) { completed.Add(1) }}
				r := f.registration(identity, nil)
				r.prepareOutbound = func(ctx context.Context, _ gateway.PhysicalThreadKey, local gateway.Store) (*gateway.PreparedOutbound, error) {
					return worker.Prepare(ctx, local, "urgent")
				}
				reported := make(chan error, 1)
				r.report = func(_ context.Context, err error) bool {
					if err == nil {
						return false
					}
					reported <- err
					return true
				}
				f.scheduler.register(r)
				claimed := actorAwait(t, sender.sent)
				actorAwait(t, control.entered)
				control.release()
				if err := actorAwait(t, reported); !errors.Is(err, want) || errors.Is(err, gateway.ErrSlackAuth) {
					t.Fatalf("native receipt storage error lost priority: %v", err)
				}
				r.workers.Wait()
				var entry map[string]any
				if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
					t.Fatalf("expected one observation from the asynchronous scheduler: %v, log=%s", err, logs.String())
				}
				outcome := "delivered"
				if rejected {
					outcome = "rejected"
				}
				if entry["msg"] != "status_receipt_persistence_failed" || entry["job_id"] != float64(job.ID) || entry["job_integration_id"] != float64(identity.ID) || entry["target"] != string(claimed.Target) || entry["revision"] != float64(claimed.Revision) || entry["operation"] != operation.method || entry["outcome"] != outcome || entry["acknowledged"] != !rejected {
					t.Fatalf("scheduler lost or miscorrelated the known status observation: %+v, claimed=%+v", entry, claimed)
				}
				if entry["storage_operation"] != "finish_status" || entry["transaction_state"] != "rolled_back" || entry["completion_observed"] != true {
					t.Fatalf("native storage completion facts disappeared: %+v", entry)
				}
				if !rejected && claimed.Target == gateway.StatusTargetMessage {
					messageTS := "430.000002"
					if operation.update {
						messageTS = claimed.SlackTS
					}
					if entry["slack_message_id"] != messageTS {
						t.Fatalf("known message acknowledgement disappeared: %+v", entry)
					}
				}
				if !rejected && claimed.Target == gateway.StatusTargetAgentSession && (entry["agent_status"] != claimed.SessionState || entry["session_status"] != claimed.SessionState) {
					t.Fatalf("known session acknowledgement disappeared: %+v", entry)
				}
				if rejected {
					if entry["slack_code"] != code || entry["error_category"] != "slack_api_error" || entry["stage"] != "response" || entry["error_origin"] != "slack_api" || entry["http_status"] != float64(200) || entry["slack_phase"] != operation.phase {
						t.Fatalf("known Slack rejection disappeared behind the receipt error: %+v", entry)
					}
					var details gateway.DeliveryDiagnostics
					encoded, ok := entry["details"].(string)
					if !ok || json.Unmarshal([]byte(encoded), &details) != nil || len(details.Errors) != 1 || details.Errors[0].Pointer != "/status" || !details.Redacted {
						t.Fatalf("selected, sanitized native details were lost: %+v", entry)
					}
				}
				for _, secret := range []string{"privateStatusDatabaseError", "privateStatusCredential"} {
					if strings.Contains(logs.String(), secret) {
						t.Fatalf("status persistence log leaked %q", secret)
					}
				}
				if sender.calls.Load() != 1 || completed.Load() != 0 {
					t.Fatalf("diagnostic logging repeated Slack or reported an uncommitted status as completed: sends=%d completed=%d", sender.calls.Load(), completed.Load())
				}
				after, err := f.scopes[identity.ID].Status(context.Background(), 20)
				storetest.Must(t, err)
				if len(after.SlackOutgoingMessages) != 0 || len(after.SlackDeliveryAttempts) != 0 {
					t.Fatalf("status diagnostics invented outbox history: %+v", after)
				}
				if claimed.Target == gateway.StatusTargetAgentSession {
					if len(after.SlackAgentSessionPublications) != 1 || len(before.SlackAgentSessionPublications) != 1 {
						t.Fatalf("native session publication disappeared: %+v", after.SlackAgentSessionPublications)
					}
					previous, current := before.SlackAgentSessionPublications[0], after.SlackAgentSessionPublications[0]
					if current.State != "sending" || current.Revision != claimed.Revision || current.SentRevision != previous.SentRevision || current.AgentStatus != previous.AgentStatus || current.LastSentAt != previous.LastSentAt || current.Attempts != previous.Attempts+1 {
						t.Fatalf("failed receipt invented a durable session outcome: before=%+v after=%+v", previous, current)
					}
				} else {
					if len(after.GatewayJobs) != 1 || len(before.GatewayJobs) != 1 {
						t.Fatalf("native job disappeared: %+v", after.GatewayJobs)
					}
					previous, current := before.GatewayJobs[0], after.GatewayJobs[0]
					if current.ProgressState != "sending" || current.Revision != claimed.Revision || current.SentRevision != previous.SentRevision || current.SlackTS != previous.SlackTS || current.LastSentAt != previous.LastSentAt || current.ProgressAttempts != previous.ProgressAttempts+1 {
						t.Fatalf("failed receipt invented a durable message outcome: before=%+v after=%+v", previous, current)
					}
				}
			})
		}
	}
}
