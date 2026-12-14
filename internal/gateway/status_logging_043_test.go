package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type status043Store struct {
	Store
	progress GatewayJobProgress
	result   StatusResult
	claimed  bool
	finish   error
}

func (s *status043Store) ClaimStatus(context.Context, time.Time, string) (*GatewayJobProgress, error) {
	if s.claimed {
		return nil, nil
	}
	s.claimed = true
	p := s.progress
	return &p, nil
}
func (s *status043Store) GetStatusContext(context.Context, GatewayJobProgress) (*DeliveryContext, error) {
	return &DeliveryContext{}, nil
}
func (s *status043Store) FinishStatus(_ context.Context, _ GatewayJobProgress, result StatusResult, _ time.Time) error {
	s.result = result
	return s.finish
}

type status043Sender func(context.Context, GatewayJobProgress, string) (StatusReceipt, error)

func (f status043Sender) SendStatus(ctx context.Context, s GatewayJobProgress, text string) (StatusReceipt, error) {
	return f(ctx, s, text)
}

func status043Progress() GatewayJobProgress {
	return GatewayJobProgress{JobID: 43, IntegrationID: 7, Revision: 9, Mode: StatusHybrid, Target: StatusTargetMessage,
		ThreadKey: ThreadKey{WorkspaceID: "T", ChannelID: "D", RootTS: "43.000001"}, SlackTS: "43.000002", Phase: "running", CreatedAt: time.Unix(100, 0)}
}

func status043Entry(t *testing.T, attrs []any) (map[string]any, string) {
	t.Helper()
	var output bytes.Buffer
	slog.New(slog.NewJSONHandler(&output, nil)).Warn("job_progress", attrs...)
	var entry map[string]any
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	return entry, output.String()
}

func TestStatus043PolicyFailureKeepsNativeFactsWithoutChangingDisposition(t *testing.T) {
	now := time.Unix(500, 0)
	for _, tc := range []struct {
		name, state, reason string
		cause               error
	}{
		{"denied", "failed", "policy_denied", ErrDenied},
		{"unavailable", "ready", "policy_unavailable", ErrMetadataUnavailable},
		{"credentials", "ready", "policy_unavailable", ErrSlackAuth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := WithSlackDiagnostics(tc.cause, &SendError{TokenType: "bot", Phase: "metadata", Operation: "users.info", Stage: "response", ErrorOrigin: "slack_api",
				Code: "missing_scope", Category: "slack_api_error", Diagnostics: &DeliveryDiagnostics{Needed: "users:read", Messages: []string{"token=privateStatus043"}}})
			s := &status043Store{progress: status043Progress()}
			called := 0
			w := StatusWorker{Store: s, Now: func() time.Time { return now }, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error { return failure }),
				Sender: status043Sender(func(context.Context, GatewayJobProgress, string) (StatusReceipt, error) {
					t.Fatal("failed policy reached status sender")
					return StatusReceipt{}, nil
				}), OnStatus: func(p GatewayJobProgress, result StatusResult, at time.Time) {
					called++
					entry, encoded := status043Entry(t, StatusLogAttrs(p, result, at))
					if entry["phase"] != "running" || entry["slack_phase"] != "metadata" || entry["operation"] != "users.info" || entry["outcome"] != "not_sent" || entry["slack_code"] != "missing_scope" || strings.Contains(encoded, "privateStatus043") {
						t.Fatalf("metadata operation lost or described as a status write: %s", encoded)
					}
				}}
			worked, err := w.Step(context.Background(), "urgent")
			if !worked || called != 1 || s.result.State != tc.state || s.result.Reason != tc.reason || s.result.Outcome != DeliveryOutcomeNotSent {
				t.Fatalf("policy changed: result=%+v calls=%d err=%v", s.result, called, err)
			}
			if tc.cause == ErrDenied {
				if err != nil {
					t.Fatal("policy denial became a fatal runtime error")
				}
			} else if !errors.Is(err, tc.cause) || !s.result.RetryAt.Equal(now.Add(StatusRetry)) {
				t.Fatal("policy error or retry time changed")
			}
		})
	}
}

func TestStatus043FinalFailureRetainsRateLimitButDoesNotReactivateStatus(t *testing.T) {
	now := time.Unix(500, 0)
	p := status043Progress()
	p.Terminal, p.Phase = true, "completed"
	s := &status043Store{progress: p}
	w := StatusWorker{Store: s, Now: func() time.Time { return now }, Sender: status043Sender(func(context.Context, GatewayJobProgress, string) (StatusReceipt, error) {
		return StatusReceipt{}, &SendError{Kind: SendRateLimited, Operation: "chat.update", Stage: "response", ErrorOrigin: "transport", Category: "rate_limited", HTTPStatus: 429, RetryAfter: 37 * time.Second}
	}), Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error { return nil })}
	prepared, err := w.Prepare(context.Background(), s, "urgent")
	if err != nil || prepared == nil {
		t.Fatal(err)
	}
	result := prepared.Send(context.Background())
	if err := commitOutbound(context.Background(), s, result); err != nil {
		t.Fatal(err)
	}
	if s.result.State != "failed" || s.result.Reason != DeliveryStatusFinalPrefix+"rate_limited" || !s.result.RetryAt.IsZero() || !s.result.NextRefreshAt.IsZero() || !result.NotBefore.Equal(now.Add(37*time.Second)) {
		t.Fatalf("final status or shared cooldown changed: %+v", s.result)
	}
	entry, _ := status043Entry(t, StatusLogAttrs(p, s.result, now))
	if entry["retry_after_ms"] != float64(37000) || entry["http_status"] != float64(429) || entry["outcome"] != "rejected" || entry["operation"] != "chat.update" {
		t.Fatalf("final status dropped its observed rate limit: %+v", entry)
	}
}

func TestStatus043CanceledBeforeSendRemainsNotSent(t *testing.T) {
	s := &status043Store{progress: status043Progress()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := StatusWorker{Store: s, Sender: status043Sender(func(context.Context, GatewayJobProgress, string) (StatusReceipt, error) {
		t.Fatal("canceled status reached Slack")
		return StatusReceipt{}, nil
	})}
	worked, err := w.Step(ctx, "urgent")
	if !worked || !errors.Is(err, context.Canceled) || s.result.State != "ready" || s.result.Reason != "send_not_started" || s.result.Outcome != DeliveryOutcomeNotSent || s.result.Failure.Stage != "context" || s.result.Failure.Category != "canceled" || s.result.Failure.ErrorOrigin != "local" {
		t.Fatalf("known local cancellation changed: %+v err=%v", s.result, err)
	}
}

func TestStatus043KnownSessionACKSurvivesSynchronousReceiptFailure(t *testing.T) {
	p := status043Progress()
	p.Target, p.Terminal, p.SessionState = StatusTargetAgentSession, true, "active"
	want := &StorageError{Operation: "finish_status", TransactionState: "rolled_back", Cause: errors.New("token=privateDatabase043")}
	s := &status043Store{progress: p, finish: want}
	var output bytes.Buffer
	calls, notifications := 0, 0
	w := StatusWorker{Store: s, Log: slog.New(slog.NewJSONHandler(&output, nil)), Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error { return nil }),
		Sender: status043Sender(func(context.Context, GatewayJobProgress, string) (StatusReceipt, error) {
			calls++
			return StatusReceipt{Acknowledged: true, AgentStatus: "active", SessionStatus: "active"}, nil
		}), OnStatus: func(GatewayJobProgress, StatusResult, time.Time) { notifications++ }}
	worked, err := w.Step(context.Background(), "urgent")
	if !worked || !errors.Is(err, want) || calls != 1 || notifications != 0 {
		t.Fatalf("failed receipt changed send/error/callback: calls=%d notifications=%d err=%v", calls, notifications, err)
	}
	var entry map[string]any
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["msg"] != "status_receipt_persistence_failed" || entry["job_id"] != float64(p.JobID) || entry["target"] != "agent_session" || entry["revision"] != float64(p.Revision) || entry["outcome"] != "delivered" || entry["acknowledged"] != true || entry["operation"] != "agents.sessions.setStatus" || entry["transaction_state"] != "rolled_back" || strings.Contains(output.String(), "privateDatabase043") {
		t.Fatalf("known session observation lost: %s", output.String())
	}
}

func TestStatus043UnclassifiedFailureDoesNotLogRawErrorOrInventHTTP(t *testing.T) {
	s := &status043Store{progress: status043Progress()}
	w := StatusWorker{Store: s, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error { return nil }),
		Sender: status043Sender(func(context.Context, GatewayJobProgress, string) (StatusReceipt, error) {
			return StatusReceipt{}, errors.New("PRIVATE upstream body https://user:password@example.test")
		})}
	if _, err := w.Step(context.Background(), "urgent"); err != nil {
		t.Fatal(err)
	}
	entry, encoded := status043Entry(t, StatusLogAttrs(s.progress, s.result, time.Now()))
	if strings.Contains(encoded, "PRIVATE") || strings.Contains(encoded, "password") || entry["http_status"] != nil || entry["error_origin"] != "" || entry["operation"] != "chat.update" || entry["outcome"] != "unknown" {
		t.Fatalf("unclassified error became invented or unsafe diagnostics: %s", encoded)
	}
}
