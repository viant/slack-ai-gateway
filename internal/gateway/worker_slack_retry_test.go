package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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

type promptSlackState struct {
	blocked bool
	epoch   uint64
}

func (s *promptSlackState) Blocked() bool { return s.blocked }
func (s *promptSlackState) Epoch() uint64 { return s.epoch }

func TestSlackUnavailableUnsentPromptRequiresManualResend(t *testing.T) {
	for _, mode := range []gateway.StatusMode{gateway.StatusMessage, gateway.StatusAgentSession, gateway.StatusHybrid} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := t.Context()
			s, reopen := database(t)
			in := intake(s)
			in.StatusMode = mode
			m := storetest.Message("prompt", "thread", "alice")
			_, err := in.Accept(ctx, m)
			storetest.Must(t, err)
			sender := &statusSlack{}
			progress := &gateway.StatusWorker{Store: s, Policy: policy(), Sender: sender}
			statusStep(t, progress, "urgent", true)
			if mode == gateway.StatusHybrid {
				statusStep(t, progress, "urgent", true)
			}
			backend := &fakeAgently{}
			w := gateway.Worker{Store: s, Policy: unavailableSlackPolicy{retryAfter: time.Hour}, Clients: backend}
			work(t, w)
			status, err := s.Status(ctx, 10)
			storetest.Must(t, err)
			j := status.GatewayJobs[0]
			if j.State != "completed" || j.Outcome != "not_submitted" || j.Reason != gateway.SlackUnavailableReason || j.NextAttemptAt != 0 ||
				j.BackendSubmissionStartedAt != 0 || len(status.ConversationBindings) != 0 || len(status.SlackOutgoingMessages) != 1 {
				t.Fatalf("failed Slack check did not end just this prompt: %+v", status)
			}
			s = reopen()
			w.Store, w.Policy, progress.Store = s, policy(), s
			if !accept(t, s, m).Duplicate {
				t.Fatal("repeat of the same Slack event accepted as a new request")
			}
			if worked, err := w.Step(ctx); worked || err != nil {
				t.Fatalf("prompt was replayed on recovery: worked=%t err=%v", worked, err)
			}
			sender.calls = nil
			statusStep(t, progress, "urgent", true)
			if mode == gateway.StatusHybrid {
				statusStep(t, progress, "urgent", true)
			}
			statusStep(t, progress, "urgent", false)
			for _, call := range sender.calls {
				if !call.Status.Terminal || call.Status.Phase != "not_submitted" && call.Status.SessionState != "active" {
					t.Fatalf("unfinished progress with pending resend notice: %+v", call)
				}
			}
			slack := &fakeSlack{}
			delivery := &gateway.DeliveryWorker{Store: s, Policy: policy(), Sender: slack}
			worked, err := delivery.Step(ctx)
			storetest.Must(t, err)
			posts := slack.snapshot()
			if !worked || len(posts) != 1 || posts[0].JobID != j.ID || posts[0].ThreadKey != m.ThreadKey ||
				!strings.Contains(posts[0].Text, "Slack") || !strings.Contains(posts[0].Text, "was not submitted") || !strings.Contains(posts[0].Text, "send it again") {
				t.Fatalf("missing manual resend notice: %+v", posts)
			}
			resent := storetest.Message("resent", m.RootTS, m.AuthorID)
			accept(t, s, resent)
			work(t, w)
			created, queries := backend.snapshot()
			if len(created) != 1 || len(queries) != 1 || queries[0].Query.Text != resent.Text || queries[0].Query.MessageID == j.GatewayRequestID {
				t.Fatalf("manual resend did not start exactly one new request: %+v", queries)
			}
		})
	}
}

func TestSlackUnavailableIntakeProtectsDMAndAccountCommand(t *testing.T) {
	for _, text := range []string{"hello", "!account logout"} {
		t.Run(text, func(t *testing.T) {
			ctx := t.Context()
			s, reopen := database(t)
			dir := &multiDirectory{im: true, peer: "alice"}
			p := dmPolicy(t, dir, "workspace_members_and_guests")
			state := &promptSlackState{blocked: true, epoch: 1}
			m := dmMessage("prompt", "thread")
			m.Text = text
			in := gateway.Intake{Store: s, Route: p.Route, StatusMode: gateway.StatusHybrid, Slack: state}
			result, err := in.Accept(ctx, m)
			storetest.Must(t, err)
			if !result.Accepted || len(dir.channels) != 0 {
				t.Fatal("local intake did not durably acknowledge the message")
			}
			state.blocked = false
			s = reopen()
			w := gateway.Worker{Store: s, Policy: p, Slack: state}
			if worked, err := w.StepControl(ctx); err != nil || worked {
				t.Fatalf("delayed account command: worked=%v err=%v", worked, err)
			}
			if worked, err := w.Step(ctx); err != nil || worked {
				t.Fatalf("delayed question: worked=%v err=%v", worked, err)
			}
			statusStep(t, &gateway.StatusWorker{Store: s, Policy: p, Sender: &statusSlack{}}, "urgent", false)
			sender := &fakeSlack{}
			dir.peer = "bob"
			worked, err := (&gateway.DeliveryWorker{Store: s, Policy: p, Sender: sender}).Step(ctx)
			var issue *gateway.DeliveryIssue
			if !worked || !errors.As(err, &issue) || issue.Reason != "policy_denied" || len(sender.snapshot()) != 0 {
				t.Fatalf("notice bypassed the original author's DM checks: worked=%v err=%v", worked, err)
			}
		})
	}
}

func TestSlackUnavailableDuringPreparationPreservesConversation(t *testing.T) {
	for _, interruptedAt := range []string{"download", "upload", "after_begin_query"} {
		t.Run(interruptedAt, func(t *testing.T) {
			ctx := t.Context()
			s, _ := database(t)
			m := fileMessage("prompt", "thread")
			accept(t, s, m)
			accept(t, s, storetest.Message("queued", m.RootTS, m.AuthorID))
			state := &promptSlackState{}
			interrupt := func() {
				state.epoch++
				state.blocked = true
				storetest.Must(t, s.FailUnstarted(ctx, gateway.SlackUnavailableReason))
				status, err := s.Status(ctx, 10)
				storetest.Must(t, err)
				if len(status.SlackOutgoingMessages) != 1 || len(status.GatewayJobs) != 2 {
					t.Fatalf("sweep did not isolate the waiting question: %+v", status)
				}
				state.blocked = false
			}
			backend := &fileBackend{}
			backend.upload = func(context.Context, string, gateway.FileContent) (gateway.FileReference, error) {
				if interruptedAt == "upload" {
					interrupt()
				}
				return gateway.FileReference{ID: "file", URI: "/file", Name: "cat.jpeg"}, nil
			}
			w := gateway.Worker{Store: s, Slack: state, Policy: policy(), Clients: backend, Files: fileDownloadFunc(func(_ context.Context, f gateway.SlackFile) (gateway.FileContent, error) {
				if interruptedAt == "download" {
					interrupt()
				}
				return gateway.FileContent{Name: f.Name, Data: []byte("image")}, nil
			})}
			if interruptedAt == "after_begin_query" {
				w.Execute = func(run func() error) {
					interrupt()
					storetest.Must(t, run())
				}
			}
			work(t, w)
			storetest.Must(t, s.FailUnstarted(ctx, gateway.SlackUnavailableReason))
			created, queries := backend.snapshot()
			status, err := s.Status(ctx, 10)
			storetest.Must(t, err)
			if len(created) != 1 || len(queries) != 0 || len(status.ConversationBindings) != 1 || status.ConversationBindings[0].State != "ready" ||
				len(status.SlackOutgoingMessages) != 2 || interruptedAt == "download" && backend.uploads != 0 {
				t.Fatalf("outage lost receipt, repeated a notice or dispatched work: %+v", status)
			}
			for _, job := range status.GatewayJobs {
				if job.State != "completed" || job.Outcome != "not_submitted" || job.Reason != gateway.SlackUnavailableReason || job.BackendSubmissionStartedAt != 0 {
					t.Fatalf("unexpected submission marker: %+v", job)
				}
			}
			w.Execute = nil
			accept(t, s, storetest.Message("manual", m.RootTS, m.AuthorID))
			work(t, w)
			created, queries = backend.snapshot()
			if len(created) != 1 || len(queries) != 1 || queries[0].Query.ConversationID != status.ConversationBindings[0].ConversationID {
				t.Fatal("manual resend lost the confirmed conversation")
			}
		})
	}
}

func TestSlackUnavailableClaimsOnlyExpiredUncertainty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s, _ := database(t)
		state := &promptSlackState{blocked: true, epoch: 1}
		backend := &reconcilingBackend{fakeAgently: fakeAgently{state: "unknown"}, readState: "completed"}
		w := gateway.Worker{Store: s, Policy: policy(), Slack: state, Clients: backend, Timing: gateway.QueryTiming{MaxWait: 20 * time.Second}}
		accept(t, s, storetest.Message("prompt", "thread", "alice"))
		if worked, err := w.Step(ctx); worked || err != nil {
			t.Fatalf("blocked worker claimed pending prompt: worked=%v err=%v", worked, err)
		}
		state.blocked = false
		work(t, w)
		time.Sleep(3 * time.Second)
		state.blocked = true
		state.epoch++
		if worked, err := w.Step(ctx); worked || err != nil {
			t.Fatalf("blocked worker claimed before deadline: worked=%v err=%v", worked, err)
		}
		time.Sleep(17 * time.Second)
		work(t, w)
		status, err := s.Status(ctx, 10)
		storetest.Must(t, err)
		if backend.readCalls != 0 || status.GatewayJobs[0].Reason != gateway.ConversationClosureReason("reconciliation_deadline") {
			t.Fatalf("blocked worker bypassed Slack or prolonged uncertainty: %+v", status)
		}
	})
}

func TestSlackAuthorizationRetryPreservesRunningTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s, reopen := database(t)
		backend := &reconcilingBackend{fakeAgently: fakeAgently{state: "running"}, readState: "completed"}
		accept(t, s, storetest.Message("prompt", "thread", "alice"))
		w := gateway.Worker{Store: s, Policy: policy(), Clients: backend, AgentID: "steward"}
		work(t, w)
		status, err := s.Status(ctx, 10)
		storetest.Must(t, err)
		initial := status.GatewayJobs[0]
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
		s = reopen()
		w.Store, w.Policy = s, policy()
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
