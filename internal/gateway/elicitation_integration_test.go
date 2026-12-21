package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type elicitationBackend struct {
	fakeAgently
	request                 gateway.Elicitation
	pending                 bool
	responses               []json.RawMessage
	resolveErr              error
	acceptBeforeError       bool
	onResolve               func()
	continuationNeedsReplay bool
	laggingWaiting          bool
	resolveStarted          chan struct{}
	releaseResolve          <-chan struct{}
}

type elicitationClient struct {
	gateway.AgentlyClient
	backend *elicitationBackend
}

func (b *elicitationBackend) ForIdentity(ctx context.Context, id gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	c, err := b.fakeAgently.ForIdentity(ctx, id)
	return &elicitationClient{AgentlyClient: c, backend: b}, err
}
func (c *elicitationClient) Query(ctx context.Context, q gateway.Query, observe func(gateway.Turn) error) (gateway.Turn, error) {
	if _, err := c.AgentlyClient.Query(ctx, q, nil); err != nil {
		return gateway.Turn{}, err
	}
	turn := c.turn(q.MessageID)
	if observe != nil {
		if err := observe(turn); err != nil {
			return gateway.Turn{}, err
		}
	}
	return turn, nil
}
func (c *elicitationClient) ReadTurn(_ context.Context, _, request string, _ func(gateway.Turn) error) (gateway.Turn, error) {
	return c.turn(request), nil
}
func (c *elicitationClient) turn(id string) gateway.Turn {
	t := gateway.Turn{ID: id, State: "completed", Content: "original task result", ConversationURL: "https://agent.example/prefix/conversation/conversation-1"}
	if c.backend.laggingWaiting {
		t.State = "waiting_for_user"
		return t
	}
	if c.backend.pending {
		request := c.backend.request
		t.State = "waiting_for_user"
		t.Elicitation = &request
	}
	if c.backend.continuationNeedsReplay {
		t.State = "waiting_for_user"
	}
	return t
}
func (c *elicitationClient) ListPendingElicitations(context.Context, string) ([]gateway.Elicitation, error) {
	if c.backend.pending {
		return []gateway.Elicitation{c.backend.request}, nil
	}
	return nil, nil
}
func (c *elicitationClient) ResolveElicitation(_ context.Context, _, id string, response json.RawMessage) error {
	if id != c.backend.request.ID {
		return gateway.ErrElicitationResolved
	}
	c.backend.responses = append(c.backend.responses, append(json.RawMessage(nil), response...))
	if c.backend.resolveStarted != nil {
		c.backend.resolveStarted <- struct{}{}
		<-c.backend.releaseResolve
	}
	if c.backend.resolveErr == nil || c.backend.acceptBeforeError {
		c.backend.pending = false
	}
	if c.backend.resolveErr == nil {
		c.backend.continuationNeedsReplay = false
	}
	if c.backend.onResolve != nil {
		c.backend.onResolve()
	}
	return c.backend.resolveErr
}

func waitingElicitation(t *testing.T) (storage.Store, func() storage.Store, gateway.Worker, *elicitationBackend, gateway.ElicitationInteraction) {
	t.Helper()
	s, reopen := database(t)
	b := &elicitationBackend{pending: true, request: gateway.Elicitation{ID: "native-form", Message: "Please confirm.", Schema: json.RawMessage(`{"type":"object","properties":{"confirm":{"type":"boolean"},"count":{"type":"integer"}},"required":["confirm"]}`)}}
	m := storetest.Message("elicitation", "elicitation-thread", "alice")
	accept(t, s, m)
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Timing: gateway.QueryTiming{PollInitial: time.Nanosecond, PollMax: time.Nanosecond, UserInputPoll: time.Nanosecond}}
	work(t, w)
	d, err := s.ClaimDelivery(context.Background())
	storetest.Must(t, err)
	if d == nil || d.Kind != gateway.DeliveryElicitationNotice || !strings.Contains(d.Text, "Open full form") {
		t.Fatalf("missing pending form invitation: %+v", d)
	}
	storetest.Must(t, s.Delivered(context.Background(), d.ID, "form-notice"))
	ref, _ := json.Marshal(gateway.ElicitationKey{JobID: d.JobID, NativeID: b.request.ID})
	i := gateway.ElicitationInteraction{AppID: m.AppID, WorkspaceID: m.WorkspaceID, UserID: m.AuthorID, ChannelID: m.ChannelID, MessageTS: "form-notice", Reference: string(ref), ViewID: "view", ViewHash: "view-hash"}
	return s, reopen, w, b, i
}

func claimElicitationResult(t *testing.T, s gateway.Store) {
	t.Helper()
	ctx := t.Context()
	link, err := s.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if link == nil || link.Kind != gateway.DeliveryResponse || link.RootTS != "elicitation-thread" ||
		!strings.Contains(link.Text, "/conversation/conversation-1") {
		t.Fatalf("missing original conversation link: %+v", link)
	}
	storetest.Must(t, s.Delivered(ctx, link.ID, "result-link"))
	result, err := s.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if result == nil || result.Kind != gateway.DeliveryResponse || result.JobID != link.JobID ||
		result.RootTS != link.RootTS || !strings.Contains(result.Text, "original task result") {
		t.Fatalf("missing result in the original Slack thread: %+v", result)
	}
	storetest.Must(t, s.Delivered(ctx, result.ID, "result-response"))
}

func TestElicitationWaitSurvivesRestartAndWebAnswerReturnsOriginalResult(t *testing.T) {
	ctx := context.Background()
	s, reopen, w, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	view, err := service.OpenElicitation(ctx, i)
	storetest.Must(t, err)
	if view.Request.ID != b.request.ID || view.URL == "" {
		t.Fatalf("form detached from original task: %+v", view)
	}
	work(t, w) // Same pending native form must not generate another invitation.
	if next, err := s.ClaimDelivery(ctx); err != nil || next != nil {
		t.Fatalf("duplicate invitation: %+v %v", next, err)
	}
	s = reopen()
	w.Store = s
	b.pending = false // The original user completes the native web form.
	work(t, w)
	claimElicitationResult(t, s)
	created, queries := b.snapshot()
	if len(created) != 1 || len(queries) != 1 || len(b.responses) != 0 {
		t.Fatal("web completion recreated or replayed the original request")
	}
}

func TestElicitationSlackAnswerIsDurableAndResumesWithoutQueryReplay(t *testing.T) {
	ctx := context.Background()
	s, reopen, w, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	view, err := service.OpenElicitation(ctx, i)
	storetest.Must(t, err)
	answer := json.RawMessage(`{"confirm":false,"count":0}`)
	i.SchemaHash = view.SchemaHash
	storetest.Must(t, service.SubmitElicitation(ctx, i, view.SchemaHash, answer))
	if len(b.responses) != 0 {
		t.Fatal("submission ACK performed backend HTTP")
	}
	s = reopen()
	w.Store = s
	service.Store = s // Persisted exact answer must survive before dispatch.
	storetest.Must(t, service.ActivateElicitation(ctx, i))
	worked, err := w.StepControl(ctx)
	storetest.Must(t, err)
	if !worked || len(b.responses) != 1 || string(b.responses[0]) != string(answer) {
		t.Fatalf("lost false/zero or exact answer: %v", b.responses)
	}
	work(t, w)
	claimElicitationResult(t, s)
	_, queries := b.snapshot()
	if len(queries) != 1 {
		t.Fatal("resuming elicitation resent the prompt")
	}
	if err := service.SubmitElicitation(ctx, i, view.SchemaHash, answer); !errors.Is(err, gateway.ErrElicitationResolved) && !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("completed form accepted another submission: %v", err)
	}
}

func TestElicitationUncertainAcceptedAnswerReconcilesWithoutAnotherMutation(t *testing.T) {
	ctx := context.Background()
	s, reopen, w, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	view, err := service.OpenElicitation(ctx, i)
	storetest.Must(t, err)
	storetest.Must(t, service.SubmitElicitation(ctx, i, view.SchemaHash, json.RawMessage(`{"confirm":false}`)))
	storetest.Must(t, service.ActivateElicitation(ctx, i))
	b.resolveErr = context.DeadlineExceeded
	b.acceptBeforeError = true
	worked, err := w.StepControl(ctx)
	storetest.Must(t, err)
	if !worked {
		t.Fatal("missing response work")
	}
	s = reopen()
	w.Store = s
	service.Store = s
	work(t, w)
	if len(b.responses) != 1 {
		t.Fatal("uncertain accepted answer was mutated again")
	}
	_, queries := b.snapshot()
	if len(queries) != 1 {
		t.Fatal("uncertain answer replayed original query")
	}
}

func TestElicitationInteractionRejectsForeignAuthorAndStaleSchema(t *testing.T) {
	ctx := context.Background()
	s, _, _, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	foreign := i
	foreign.UserID = "bob"
	if _, err := service.OpenElicitation(ctx, foreign); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("another shared-account user could open form: %v", err)
	}
	if err := service.SubmitElicitation(ctx, foreign, gateway.ElicitationSchemaHash(b.request.Schema), json.RawMessage(`{}`)); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("another shared-account user could submit: %v", err)
	}
	foreignMessage := i
	foreignMessage.MessageTS = "other-message"
	if _, err := service.OpenElicitation(ctx, foreignMessage); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("another Slack message could open the form: %v", err)
	}
	job, err := s.ClaimJob(ctx)
	storetest.Must(t, err)
	if job == nil || job.State != "processing" {
		t.Fatal("fixture did not start observing the existing task")
	}
	stale := i
	stale.SchemaHash = "old-hash"
	if _, err := service.SnapshotElicitation(ctx, stale); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("old indexes could be decoded against new schema: %v", err)
	}
	authoredSchema := string(b.request.Schema)
	// The pending projection can reorder object keys while keeping the same form.
	b.request.Schema = json.RawMessage(`{"type":"object","properties":{"count":{"type":"integer"},"confirm":{"type":"boolean"}},"required":["confirm"]}`)
	view, err := service.OpenElicitation(ctx, i)
	storetest.Must(t, err)
	if string(view.Request.Schema) != authoredSchema {
		t.Fatal("pending lookup lost the authored form field order")
	}
	b.request.Schema = json.RawMessage(`{"type":"object","properties":{"different":{"type":"string"}}}`)
	if _, err := service.OpenElicitation(ctx, i); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("changed native schema not detected: %v", err)
	}
	if view.SchemaHash == "" || len(b.responses) != 0 {
		t.Fatal("authorization test dispatched an answer")
	}
}

func TestElicitationAcceptedReceiptRetriesExactAnswerToStartContinuation(t *testing.T) {
	ctx := context.Background()
	s, reopen, w, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	hash := gateway.ElicitationSchemaHash(b.request.Schema)
	answer := json.RawMessage(`{"confirm":false,"count":0}`)
	storetest.Must(t, service.SubmitElicitation(ctx, i, hash, answer))
	storetest.Must(t, service.ActivateElicitation(ctx, i))
	interrupted, cancel := context.WithCancel(ctx)
	b.resolveErr = context.Canceled
	b.acceptBeforeError = true
	b.continuationNeedsReplay = true
	b.onResolve = cancel
	worked, err := w.StepControl(interrupted)
	if !worked || !errors.Is(err, context.Canceled) {
		t.Fatalf("missing interrupted dispatch: %v %v", worked, err)
	}
	s = reopen()
	w.Store = s
	b.resolveErr = nil
	b.onResolve = nil
	worked, err = w.StepControl(ctx)
	storetest.Must(t, err)
	if !worked || len(b.responses) != 2 || string(b.responses[0]) != string(answer) || string(b.responses[1]) != string(answer) {
		t.Fatalf("committed receipt never retried its exact answer: %v", b.responses)
	}
	work(t, w)
	claimElicitationResult(t, s)
	_, queries := b.snapshot()
	if len(queries) != 1 {
		t.Fatal("receipt retry created another query")
	}
}

func TestElicitationResolvedFormWithLaggingWaitingStatusKeepsThreadOpen(t *testing.T) {
	ctx := context.Background()
	s, _, w, b, _ := waitingElicitation(t)
	b.pending = false
	b.laggingWaiting = true
	work(t, w)
	if d, err := s.ClaimDelivery(ctx); err != nil || d != nil {
		t.Fatalf("continuation race closed thread: %+v %v", d, err)
	}
	b.laggingWaiting = false
	work(t, w)
	d, err := s.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if d == nil || d.Kind != gateway.DeliveryResponse {
		t.Fatalf("lagging waiting status prevented final result: %+v", d)
	}
}

type elicitationAccountPolicy struct {
	gateway.AccessPolicy
	account gateway.AccountPolicy
}

func (p elicitationAccountPolicy) AuthorizeAccount(ctx context.Context, m gateway.Message) error {
	return p.account.AuthorizeAccount(ctx, m)
}

func TestElicitationHTTPDoesNotHoldAccountControlLane(t *testing.T) {
	ctx := context.Background()
	s, _, w, b, i := waitingElicitation(t)
	service := &gateway.ElicitationService{Store: s, Policy: policy(), Clients: b}
	storetest.Must(t, service.SubmitElicitation(ctx, i, gateway.ElicitationSchemaHash(b.request.Schema), json.RawMessage(`{"confirm":true}`)))
	storetest.Must(t, service.ActivateElicitation(ctx, i))
	started, release := make(chan struct{}, 1), make(chan struct{})
	b.resolveStarted, b.releaseResolve = started, release
	tasks := make(chan func() error, 1)
	w.Execute = func(task func() error) { tasks <- task }
	p := dmPolicy(t, &multiDirectory{im: true, peer: "alice"}, "workspace_members_and_guests")
	w.Policy = elicitationAccountPolicy{AccessPolicy: policy(), account: p}
	worked, err := w.StepControl(ctx)
	storetest.Must(t, err)
	if !worked {
		t.Fatal("response was not claimed")
	}
	done := make(chan error, 1)
	go func() { done <- (<-tasks)() }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("response dispatch did not start")
	}
	defer func() { close(release); storetest.Must(t, <-done) }()
	account := dmMessage("account-during-elicitation", "control-thread")
	account.Text = "!account status"
	_, err = (gateway.Intake{Store: s, Route: p.Route}).Accept(ctx, account)
	storetest.Must(t, err)
	worked, err = w.StepControl(ctx)
	storetest.Must(t, err)
	if !worked {
		t.Fatal("slow elicitation blocked account command")
	}
	d, err := s.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if d == nil || d.RootTS != "control-thread" || !strings.Contains(d.Text, "shared account") {
		t.Fatalf("account response waited behind HTTP: %+v", d)
	}
}
