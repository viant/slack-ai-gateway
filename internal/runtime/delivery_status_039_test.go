package runtime

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Inject only a context-lease rejection. Claims and detached receipts still run
// through the real native store and physical-thread owner used by the scheduler.
type delivery039LeaseStore struct {
	gateway.Store
	leases *atomic.Int32
}

func (s *delivery039LeaseStore) RetainThread() func() { return gateway.RetainThread(s.Store) }
func (s *delivery039LeaseStore) TryInThread(ctx context.Context, run func(gateway.Store) error, complete func(error)) bool {
	return s.Store.(gateway.AsyncThreadStore).TryInThread(ctx, func(local gateway.Store) error {
		return run(&delivery039LeaseStore{Store: local, leases: s.leases})
	}, complete)
}
func (s *delivery039LeaseStore) AcquireContext(context.Context) (context.Context, func(), error) {
	s.leases.Add(1)
	return nil, nil, gateway.ErrThreadRetiring
}
func (s *delivery039LeaseStore) RetireContext(ctx context.Context) error {
	return s.Store.(gateway.ThreadContextLifetime).RetireContext(ctx)
}
func (s *delivery039LeaseStore) DrainContext(ctx context.Context) error {
	return s.Store.(gateway.ThreadContextLifetime).DrainContext(ctx)
}

type delivery039Policy struct {
	gateway.DeliveryPolicy
	calls atomic.Int32
}

func (p *delivery039Policy) AuthorizeDelivery(context.Context, gateway.DeliveryContext, bool) error {
	p.calls.Add(1)
	return nil
}

type delivery039Sender struct{ calls atomic.Int32 }

func (s *delivery039Sender) SendStatus(context.Context, gateway.GatewayJobProgress, string) (gateway.StatusReceipt, error) {
	s.calls.Add(1)
	return gateway.StatusReceipt{}, errors.New("a rejected context lease must not reach Slack")
}

func delivery039Metadata(t *testing.T, root storage.Store, id int64) storage.GatewayJobMetadata {
	t.Helper()
	view, err := root.Status(context.Background(), 100)
	storetest.Must(t, err)
	for _, job := range view.GatewayJobs {
		if job.ID == id {
			return job
		}
	}
	t.Fatalf("missing final-status job %d", id)
	return storage.GatewayJobMetadata{}
}

func TestDeliveryStatus039RuntimeCommitsContextLeaseFailureWithoutRetry(t *testing.T) {
	f := newActorOutboundFixture(t, 1, 0)
	ctx := context.Background()
	identity := f.identities[0]
	message := storetest.Message("delivery-status-039", "390.000001", "alice")
	message.AppID, message.StatusMode = identity.AppID, gateway.StatusMessage
	store := gateway.ForThread(f.scopes[identity.ID], message.PhysicalThread())
	_, err := store.Enqueue(ctx, message)
	storetest.Must(t, err)
	job, err := store.ClaimJob(ctx)
	storetest.Must(t, err)
	if job == nil {
		t.Fatal("missing native final-status fixture")
	}
	binding, err := store.BindJob(ctx, job.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
	storetest.Must(t, err)
	storetest.Must(t, store.BeginCreate(ctx, binding.ID))
	storetest.Must(t, store.SetConversation(ctx, binding.ID, "delivery-status-039-conversation"))
	storetest.Must(t, store.BeginQuery(ctx, job.ID))
	now := time.Now().UTC().Truncate(time.Millisecond)
	storetest.Must(t, store.RecordObservation(ctx, job.ID, "running", now))
	initial, err := store.ClaimStatus(ctx, now, "urgent")
	storetest.Must(t, err)
	if initial == nil || !initial.ContextOwned {
		t.Fatalf("fixture lacks a context-owned progress message: %+v", initial)
	}
	storetest.Must(t, store.FinishStatus(ctx, *initial, gateway.StatusResult{State: "ready", SlackTS: "390.000010", NextRefreshAt: now.Add(time.Hour)}, now))
	storetest.Must(t, store.Complete(ctx, job.ID, job.GatewayRequestID, "preserved answer", gateway.RenderText("preserved answer")))
	part, err := store.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if part == nil {
		t.Fatal("missing response to mark unconfirmed")
	}
	storetest.Must(t, store.DeliveryUnknown(ctx, part.ID))
	// Seed an exhausted publication using native claims/receipts. Recovery in
	// 040 must discover its local finalization without changing status facts;
	// this registration intentionally exercises only the status worker.
	for range 2 {
		storetest.Must(t, store.(storage.Store).ResolveDelivery(ctx, part.ID, "retry", "", true))
		part, err = store.ClaimDelivery(ctx)
		storetest.Must(t, err)
		if part == nil || part.FinalizeOnly {
			t.Fatal("fixture could not start its remaining publication attempt")
		}
		storetest.Must(t, store.DeliveryUnknown(ctx, part.ID))
	}
	before := delivery039Metadata(t, f.root, job.ID)
	view, err := f.root.Status(ctx, 100)
	storetest.Must(t, err)
	outgoing := view.SlackOutgoingMessages
	var leases atomic.Int32
	policy, sender := &delivery039Policy{}, &delivery039Sender{}
	reported := make(chan error, 4)
	register := func() *scheduledRuntime {
		r := f.registration(identity, policy)
		status := &gateway.StatusWorker{Sender: sender, Policy: policy}
		r.threadStore = func(key gateway.PhysicalThreadKey) gateway.Store {
			return &delivery039LeaseStore{Store: gateway.ForThread(f.scopes[identity.ID], key), leases: &leases}
		}
		r.prepareOutbound = func(ctx context.Context, _ gateway.PhysicalThreadKey, local gateway.Store) (*gateway.PreparedOutbound, error) {
			return status.Prepare(ctx, local, "urgent")
		}
		r.report = func(_ context.Context, err error) bool {
			if err == nil {
				return false
			}
			reported <- err
			return !gateway.IsExpectedThreadRetirement(err)
		}
		f.scheduler.register(r)
		return r
	}
	r := register()
	if err := actorAwait(t, reported); !errors.Is(err, gateway.ErrThreadRetiring) || !gateway.IsExpectedThreadRetirement(err) {
		t.Fatalf("known lease rejection lost its expected retirement cause: %v", err)
	}
	if !r.enabled.Load() {
		t.Fatal("expected retirement disabled the integration")
	}
	f.scheduler.unregister(r.id)
	r.workers.Wait()
	consumed := delivery039Metadata(t, f.root, job.ID)
	if consumed.ProgressState != "failed" || consumed.Phase != "delivery_uncertain" || !strings.HasPrefix(consumed.ProgressReason, gateway.DeliveryStatusFinalPrefix) {
		t.Fatalf("runtime did not persist the consumed final attempt: %+v", consumed)
	}
	if consumed.ProgressAttempts != before.ProgressAttempts+1 || consumed.Revision <= before.Revision || consumed.SentRevision != before.SentRevision || consumed.LastSentAt != before.LastSentAt {
		t.Fatalf("known non-submission invented an acknowledgement or lost its attempt: before=%+v after=%+v", before, consumed)
	}
	if consumed.ProgressNextAttemptAt != 0 || consumed.RefreshAt != 0 {
		t.Fatalf("consumed final attempt retained scheduled retries: %+v", consumed)
	}
	assertStatusQuiet := func() {
		t.Helper()
		for _, advance := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour} {
			_, err := f.root.WorkCandidates(ctx, now.Add(advance))
			storetest.Must(t, err)
			// 040 may discover the response's independent local finalization;
			// discovery must not reactivate this consumed status publication.
		}
		if got := delivery039Metadata(t, f.root, job.ID); !reflect.DeepEqual(got, consumed) {
			t.Fatalf("unchanged delivery mutated its consumed final status: before=%+v after=%+v", consumed, got)
		}
	}
	assertStatusQuiet()
	f.registrations = nil // Both scheduler registration and its flights have joined.
	storetest.Must(t, f.scheduler.close())
	// Offline validation reopens the native runtime on the same durable file.
	// Recovery must precede physical-thread ownership activation on that runtime.
	storetest.Must(t, f.root.CheckSchema(ctx))
	storetest.Must(t, f.root.Recover(ctx))
	f.root.StartThreadOwnership()
	f.scopes[identity.ID] = f.root.Scope(identity.ID)
	f.scheduler = newWorkScheduler(f.root)
	restarted := register()
	assertStatusQuiet()
	f.scheduler.unregister(restarted.id)
	restarted.workers.Wait()
	assertStatusQuiet()
	if leases.Load() != 1 || policy.calls.Load() != 0 || sender.calls.Load() != 0 {
		t.Fatalf("lease rejection was retried or reached HTTP: leases=%d policy=%d Slack=%d", leases.Load(), policy.calls.Load(), sender.calls.Load())
	}
	view, err = f.root.Status(ctx, 100)
	storetest.Must(t, err)
	if !reflect.DeepEqual(view.SlackOutgoingMessages, outgoing) {
		t.Fatal("failed final status changed response delivery facts")
	}
	select {
	case err := <-reported:
		t.Fatalf("unchanged final status was dispatched again: %v", err)
	default:
	}
}
