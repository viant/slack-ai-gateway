package gateway

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

type queryLifetimeStore struct {
	*epochWorkerStore
	active  atomic.Int32
	retired bool
	cancel  context.CancelCauseFunc
}

func (s *queryLifetimeStore) InThread(ctx context.Context, fn func(Store) error) error {
	return s.epochWorkerStore.InThread(ctx, func(Store) error { return fn(s) })
}

func (s *queryLifetimeStore) AcquireContext(ctx context.Context) (context.Context, func(), error) {
	if !s.insideOwner {
		return nil, nil, errors.New("context acquired outside the claim owner")
	}
	if s.retired {
		return nil, nil, ErrThreadRetiring
	}
	ctx, s.cancel = context.WithCancelCause(ctx)
	s.active.Add(1)
	return ctx, func() { s.active.Add(-1) }, nil
}

func (s *queryLifetimeStore) RetireContext(context.Context) error {
	s.retired = true
	if s.cancel != nil {
		s.cancel(ErrThreadRetiring)
	}
	return nil
}
func (s *queryLifetimeStore) DrainContext(context.Context) error { return nil }

func TestQueryContextLeaseSurvivesAsyncDispatchAndDiscardsLateResult(t *testing.T) {
	base := newEpochWorkerStore()
	base.binding.ConversationID, base.binding.State = "conversation", "ready"
	s := &queryLifetimeStore{epochWorkerStore: base}
	client := &epochWorkerClient{}
	backend := &epochWorkerBackend{store: base, state: BackendReady, client: client}
	var continuation func() error
	w := Worker{Store: s, Clients: backend, Backend: backend, Policy: epochWorkerPolicy{}, AgentID: "agent", Execute: func(task func() error) { continuation = task }}
	worked, err := w.Step(context.Background())
	if err != nil || !worked || continuation == nil || s.active.Load() != 1 {
		t.Fatalf("query lease did not survive dispatch: worked=%v active=%d err=%v", worked, s.active.Load(), err)
	}
	if err := s.RetireContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := continuation(); !errors.Is(err, ErrThreadRetiring) {
		t.Fatalf("late result was not retired: %v", err)
	}
	if s.active.Load() != 0 || s.completed != 0 || s.reviewed != "" {
		t.Fatal("retired result completed or closed the removed conversation")
	}
}

func TestQueuedUnboundPromptInClosedContextDoesNotAuthenticateOrExecute(t *testing.T) {
	base := newEpochWorkerStore()
	base.job.ContextClosed = true
	s := &queryLifetimeStore{epochWorkerStore: base}
	w := Worker{Store: s}
	worked, err := w.Step(context.Background())
	if err != nil || !worked || s.rejected != "conversation_closed" || s.active.Load() != 0 {
		t.Fatalf("queued unbound prompt was not finished locally: worked=%v rejection=%s active=%d err=%v", worked, s.rejected, s.active.Load(), err)
	}
}

func TestPreparedContextKeepsLeaseThroughDetachedReceipt(t *testing.T) {
	base := newEpochWorkerStore()
	s := &queryLifetimeStore{epochWorkerStore: base}
	p := &PreparedOutbound{ContextOwned: true, send: func(ctx context.Context) OutboundResult {
		return OutboundResult{commit: func(saved context.Context, _ Store) error {
			if saved.Err() != nil {
				return saved.Err()
			}
			return nil
		}}
	}}
	if err := s.InThread(context.Background(), func(local Store) error { return p.AcquireContext(context.Background(), local) }); err != nil {
		t.Fatal(err)
	}
	if s.active.Load() != 1 {
		t.Fatal("prepared send did not retain context")
	}
	result := p.Send(context.Background())
	if err := s.RetireContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(context.Cause(p.Context(context.Background())), ErrThreadRetiring) {
		t.Fatal("prepared context was not canceled")
	}
	if s.active.Load() != 1 {
		t.Fatal("retirement released a receipt before commit")
	}
	if err := result.Commit(context.WithoutCancel(p.Context(context.Background())), s); err != nil {
		t.Fatal(err)
	}
	p.Release()
	if s.active.Load() != 0 {
		t.Fatal("receipt completion retained a removed context")
	}
	technical := &PreparedOutbound{send: p.send}
	if err := technical.AcquireContext(context.Background(), s); err != nil {
		t.Fatalf("technical reply was blocked: %v", err)
	}
}

func TestRetirementDoesNotHideUncertainStorageCompletion(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(ErrThreadRetiring)
	failed := &StorageError{Operation: "complete", Cause: ErrThreadRetiring}
	if IsExpectedThreadRetirement(failed) || contextRetirementResult(ctx, failed) != failed {
		t.Fatal("retirement hid an uncertain storage completion")
	}
	if !IsExpectedThreadRetirement(contextRetirementResult(ctx, context.Canceled)) {
		t.Fatal("native context cancellation lost its expected retirement classification")
	}
}
