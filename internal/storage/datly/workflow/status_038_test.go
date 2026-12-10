package workflow

import (
	"context"
	"testing"
	"time"

	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/xdatly/handler"
)

func completedDelivery038Job(now time.Time) *jr.GatewayJob {
	return &jr.GatewayJob{
		Id: 7, GatewayExecutionState: "completed", GatewayExecutionOutcome: "completed",
		GatewayExecutionResultText: statusPointer("Complete backend answer"),
		BackendSubmissionStartedAt: statusPointer(now.Add(-3 * time.Hour)), BackendObservedState: "completed",
		SlackProgressMode: "message", SlackProgressState: "ready", SlackProgressPhase: "delivering",
		SlackProgressMessageId: "7.001", SlackProgressRevision: 1054, SlackProgressSentRevision: 1054,
		SlackProgressAttempts: 1050, SlackProgressLastSentAt: statusPointer(now.Add(-10 * time.Second)),
		SlackProgressRefreshAt: statusPointer(now.Add(-time.Second)), SlackProgressNextAttemptAt: statusPointer(now.Add(-time.Second)),
		SlackOutgoingMessages: []*jr.SlackOutgoingMessage{{Id: 49, SlackMessageKind: gateway.DeliveryResponse, SlackDeliveryState: "pending"}},
	}
}

func TestCompletedDeliveryPausesMessageStatusWithoutAcknowledgingIt(t *testing.T) {
	now := time.Unix(100, 123456789)
	for _, kind := range []string{"urgent", "heartbeat", "backend_recovering", "backend_blocked"} {
		for _, mode := range []gateway.StatusMode{gateway.StatusMessage, gateway.StatusHybrid, gateway.StatusAgentSession} {
			for _, dirty := range []bool{false, true} {
				name := kind + "/" + string(mode) + "/acknowledged"
				if dirty {
					name = kind + "/" + string(mode) + "/unacknowledged"
				}
				t.Run(name, func(t *testing.T) {
					job := completedDelivery038Job(now)
					job.SlackProgressMode = string(mode)
					if dirty {
						job.SlackProgressRevision++
						job.SlackProgressPhase = "backend_recovering"
					}
					var written []*jw.GatewayJob
					x := status027Execution(t, job, &written)
					claimed, err := x.claimMessageStatus(context.Background(), now, kind)
					if err != nil || claimed != nil {
						t.Fatalf("completed answer prepared another Slack status write: %+v, %v", claimed, err)
					}
					if len(written) != 1 {
						t.Fatalf("expected one durable pause, got %d", len(written))
					}
					patch := written[0]
					if patch.Id != job.Id || patch.SlackProgressState != "settled" || patch.SlackProgressPhase != "delivering" || patch.SlackProgressReason != "completed_delivery_status_paused" {
						t.Fatalf("wrong pause: %+v", patch)
					}
					if !patch.Has.SlackProgressRefreshAt || patch.SlackProgressRefreshAt != nil || !patch.Has.SlackProgressNextAttemptAt || patch.SlackProgressNextAttemptAt != nil {
						t.Fatal("paused status retained scheduled work")
					}
					if !patch.GatewayStatusUpdatedAt.Equal(timestamp(now)) {
						t.Fatal("pause time was not persisted")
					}
					if patch.Has.SlackProgressAttempts || patch.Has.SlackProgressRevision || patch.Has.SlackProgressSentRevision || patch.Has.SlackProgressLastSentAt || patch.Has.SlackProgressMessageId {
						t.Fatal("pause fabricated a Slack attempt or acknowledgement")
					}
					if patch.Has.GatewayExecutionState || patch.Has.GatewayExecutionOutcome || patch.Has.GatewayExecutionResultText || patch.Has.SlackOutgoingMessages || patch.Has.BackendPollAttempts || patch.Has.BackendNextPollAt {
						t.Fatal("status pause changed execution or response delivery facts")
					}
				})
			}
		}
	}
}

func TestCompletedDeliveryPauseDoesNotPreventClaimingRunningStatus(t *testing.T) {
	now := time.Unix(100, 0)
	completed := completedDelivery038Job(now)
	running := status027Job(now)
	running.Id = 8
	running.BackendObservationUncertainSince = nil
	running.SlackProgressPhase = "running"
	running.SlackProgressRefreshAt = statusPointer(now.Add(-time.Second))
	var written []*jw.GatewayJob
	x := &execution{invoke: statusInvoker(func(_ context.Context, request handler.ComponentRequest) (any, error) {
		if request.Target.Method == "PATCH" {
			written = request.Input.(*jw.Input).GatewayJobs
			return &jw.Output{}, nil
		}
		return &jr.Output{Data: []*jr.GatewayJob{completed, running}}, nil
	})}
	claimed, err := x.claimMessageStatus(context.Background(), now, "heartbeat")
	if err != nil || claimed == nil || claimed.JobID != 8 || claimed.Phase != "running" || claimed.Terminal {
		t.Fatalf("pause interfered with a running request: %+v, %v", claimed, err)
	}
	if len(written) != 2 || written[0].Id != 7 || written[0].SlackProgressState != "settled" || written[1].Id != 8 || written[1].SlackProgressState != "sending" {
		t.Fatalf("pause and next status claim were not persisted together: %+v", written)
	}
}
