package gateway_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type unavailableSlackPolicy struct{ retryAfter time.Duration }

func (p unavailableSlackPolicy) Authorize(context.Context, gateway.Message, *gateway.ConversationBinding) (gateway.Decision, error) {
	failure := gateway.NewSlackFailure("bot", "metadata", gateway.ErrMetadataUnavailable)
	failure.Operation, failure.Category = "conversations.info", "timeout"
	if p.retryAfter > 0 {
		failure.Category, failure.HTTPStatus, failure.RetryAfter = "http_error", 429, p.retryAfter
	}
	return gateway.Decision{}, failure
}

func TestSlackAuthorizationRetryPreservesPromptAndRunningTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s, reopen := database(t)
		backend := &reconcilingBackend{fakeAgently: fakeAgently{state: "running"}, readState: "completed"}
		accept(t, s, storetest.Message("prompt", "thread", "alice"))
		w := gateway.Worker{Store: s, Policy: unavailableSlackPolicy{retryAfter: time.Minute}, Clients: backend, AgentID: "steward"}
		work(t, w)
		status, err := s.Status(ctx, 10)
		storetest.Must(t, err)
		initial := status.GatewayJobs[0]
		if initial.State != "pending" || initial.NextAttemptAt != time.Now().Add(time.Minute).UnixMilli() ||
			initial.BackendSubmissionStartedAt != 0 || len(status.ConversationBindings) != 0 || len(status.SlackOutgoingMessages) != 0 {
			t.Fatalf("unexpected job before authorization: %+v", status)
		}
		s = reopen()
		w.Store, w.Policy = s, policy()
		time.Sleep(59 * time.Second)
		if worked, err := w.Step(ctx); worked || err != nil {
			t.Fatalf("retry before Slack deadline: worked=%t err=%v", worked, err)
		}
		time.Sleep(time.Second)
		work(t, w)
		time.Sleep(3 * time.Second)
		w.Policy = unavailableSlackPolicy{}
		work(t, w)
		status, err = s.Status(ctx, 10)
		storetest.Must(t, err)
		job := status.GatewayJobs[0]
		if job.State != "querying" || job.GatewayRequestID != initial.GatewayRequestID || job.BackendSubmissionStartedAt == 0 ||
			job.ObservedState != "running" || job.ObservationUncertain || job.PollAttempts != 1 || backend.readCalls != 0 ||
			len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "ready" || len(status.SlackOutgoingMessages) != 0 {
			t.Fatalf("timeout interrupted observation: %+v", status)
		}
		accept(t, s, storetest.Message("follow-up", "thread", "alice"))
		w.Policy = policy()
		if worked, err := w.Step(ctx); worked || err != nil {
			t.Fatalf("poll delay or prompt order lost: worked=%t err=%v", worked, err)
		}
		time.Sleep(gateway.StatusRetry)
		work(t, w)
		created, queries := backend.snapshot()
		if len(created) != 1 || len(queries) != 1 || backend.readCalls != 1 {
			t.Fatalf("unexpected backend calls: created=%d queries=%d reads=%d", len(created), len(queries), backend.readCalls)
		}
		response, err := s.ClaimDelivery(ctx)
		storetest.Must(t, err)
		if response == nil || response.JobID != initial.ID || response.Text != "read answer" {
			t.Fatalf("original result missing after recovery: %+v", response)
		}
	})
}

func TestSlackAuthorizationRetryHonorsRateLimitDuringBackendUncertainty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s, _ := database(t)
		backend := &reconcilingBackend{fakeAgently: fakeAgently{state: "unknown"}, readState: "unknown"}
		accept(t, s, storetest.Message("prompt", "thread", "alice"))
		w := gateway.Worker{Store: s, Policy: policy(), Clients: backend, Timing: gateway.QueryTiming{MaxWait: 20 * time.Second}}
		work(t, w)
		time.Sleep(3 * time.Second)
		w.Policy = unavailableSlackPolicy{retryAfter: time.Minute}
		work(t, w)
		w.Policy = policy()
		time.Sleep(59 * time.Second)
		if worked, err := w.Step(ctx); worked || err != nil {
			t.Fatalf("checked Slack before Retry-After: worked=%t err=%v", worked, err)
		}
		time.Sleep(time.Second)
		work(t, w)
		status, err := s.Status(ctx, 10)
		storetest.Must(t, err)
		if backend.readCalls != 1 || status.GatewayJobs[0].Reason != gateway.ConversationClosureReason("reconciliation_deadline") {
			t.Fatalf("lost original uncertainty deadline or final check: %+v", status)
		}
	})
}

func TestSlackAuthorizationRetryPreservesElicitationAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s, _, w, backend, interaction := waitingElicitation(t)
		service := gateway.ElicitationService{Store: s, Policy: policy(), Clients: backend}
		hash := gateway.ElicitationSchemaHash(backend.request.Schema)
		answer := json.RawMessage(`{"confirm":false,"count":0}`)
		storetest.Must(t, service.SubmitElicitation(ctx, interaction, hash, answer))
		storetest.Must(t, service.ActivateElicitation(ctx, interaction))
		w.Policy = unavailableSlackPolicy{}
		for range gateway.MaxElicitationAttempts + 1 {
			worked, err := w.StepControl(ctx)
			storetest.Must(t, err)
			if !worked || len(backend.responses) != 0 {
				t.Fatal("expected a deferred authorization check without a response")
			}
			if worked, err := w.StepControl(ctx); worked || err != nil {
				t.Fatalf("response immediately retried: worked=%t err=%v", worked, err)
			}
			time.Sleep(gateway.StatusRetry)
		}
		w.Policy = policy()
		worked, err := w.StepControl(ctx)
		storetest.Must(t, err)
		if !worked || len(backend.responses) != 1 || string(backend.responses[0]) != string(answer) {
			t.Fatalf("answer lost after Slack recovery: %v", backend.responses)
		}
		work(t, w)
		claimElicitationResult(t, s)
	})
}
