package runtime_test

import (
	"context"
	"log/slog"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type slackOutage struct {
	offline atomic.Bool
	epoch   atomic.Uint64
	changes chan struct{}
}

func (s *slackOutage) Epoch() uint64            { return s.epoch.Load() }
func (s *slackOutage) Blocked() bool            { return s.offline.Load() }
func (s *slackOutage) Changes() <-chan struct{} { return s.changes }
func (s *slackOutage) RunRecovery(ctx context.Context, _ *slog.Logger) error {
	<-ctx.Done()
	return ctx.Err()
}

func (s *slackOutage) set(offline bool) {
	if !s.offline.Swap(offline) && offline {
		s.epoch.Add(1)
	}
	select {
	case s.changes <- struct{}{}:
	default:
	}
}

type delayedCleanup struct {
	nativeRuntimeStore
	started, release chan struct{}
	calls            atomic.Int32
}

func (s *delayedCleanup) FailUnstarted(ctx context.Context, reason string) error {
	if s.calls.Add(1) == 1 {
		close(s.started)
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Store.FailUnstarted(ctx, reason)
}

func TestSlackAdmissionRecoveryCannotOvertakePendingPrompts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, store, backend := setup(t)
		_, err := store.Enqueue(ctx, storetest.Message("queued", "first", "alice"))
		storetest.Must(t, err)
		cleanup := &delayedCleanup{nativeRuntimeStore: nativeRuntimeStore{store}, started: make(chan struct{}), release: make(chan struct{})}
		outage := &slackOutage{changes: make(chan struct{}, 1)}
		// The two transitions coalesce before the runtime has observed either.
		outage.set(true)
		outage.set(false)
		r.Slack, r.Store = outage, cleanup
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		await(t, cleanup.started)
		time.Sleep(10 * time.Second)
		if backend.queries.Load() != 0 || r.Delivered() != 0 {
			t.Fatal("admitted work before the pending prompt disposition")
		}
		close(cleanup.release)
		time.Sleep(10 * time.Second)
		cancel()
		storetest.Must(t, finished(t, done))
		if cleanup.calls.Load() != 1 || backend.queries.Load() != 0 || r.Delivered() != 1 {
			t.Fatalf("sweeps=%d submissions=%d replies=%d", cleanup.calls.Load(), backend.queries.Load(), r.Delivered())
		}
	})
}

func TestSlackAdmissionResumesOnlySubmittedWork(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				root := recovery021Store(t, driver)
				store := root.Scope(storetest.RegisterDefault(t, root))
				r, seed := runtimeForStore(store)
				var original gateway.Query
				seed.query = func(_ context.Context, q gateway.Query) (gateway.Turn, error) {
					original = q
					return gateway.Turn{ID: q.MessageID, State: "running"}, nil
				}
				_, err := store.Enqueue(ctx, storetest.Message("submitted", "first", "alice"))
				storetest.Must(t, err)
				w := gateway.Worker{Store: store, Policy: r.Policy, Clients: seed, AgentID: r.AgentID}
				_, err = w.Step(ctx)
				storetest.Must(t, err)
				// This prompt is queued behind the running request and is invisible
				// to ordinary query claims. It still needs a durable disposition.
				_, err = store.Enqueue(ctx, storetest.Message("queued", "first", "alice"))
				storetest.Must(t, err)
				outage := &slackOutage{changes: make(chan struct{}, 1)}
				resumed := &recovery021Backend{attached: make(chan [2]string, 2)}
				r.Clients, r.Slack = resumed, outage
				sinks := make(chan gateway.EventSink, 1)
				r.Source = sourceFunc(func(ctx context.Context, sink gateway.EventSink, ready func()) error {
					ready()
					sinks <- sink
					<-ctx.Done()
					return nil
				})
				var notices atomic.Int32
				r.Sender = senderFunc(func(_ context.Context, d gateway.SlackOutgoingMessage) (string, error) {
					if d.Text == gateway.BackendNotice(gateway.SlackUnavailableReason) {
						notices.Add(1)
					}
					return "2.000002", nil
				})
				done := make(chan error, 1)
				go func() { done <- r.Run(ctx) }()
				sink := recovery021Receive(t, sinks, time.Minute)
				synctest.Wait()
				outage.set(true)
				synctest.Wait()
				m := storetest.Message("during", "second", "alice")
				for _, duplicate := range []bool{false, true} {
					result, err := sink.Accept(ctx, m)
					storetest.Must(t, err)
					if !result.Accepted || result.Duplicate != duplicate {
						t.Fatalf("unexpected intake disposition: %+v", result)
					}
				}
				snapshot := func() *storage.Status {
					t.Helper()
					synctest.Wait()
					status, err := store.Status(ctx, 10)
					storetest.Must(t, err)
					return status
				}
				before := snapshot()
				if len(before.GatewayJobs) != 3 || len(before.SlackOutgoingMessages) != 2 {
					t.Fatalf("expected two immediate resend notices: %+v", before)
				}
				for _, j := range before.GatewayJobs {
					if j.GatewayRequestID == original.MessageID {
						if j.State != "querying" || j.ObservationUncertain {
							t.Fatalf("unexpected observation: %+v", j)
						}
					} else if j.State != "completed" || j.Reason != gateway.SlackUnavailableReason ||
						j.Outcome != "not_submitted" || j.BackendSubmissionStartedAt != 0 || j.NextAttemptAt != 0 {
						t.Fatalf("prompt was not settled immediately: %+v", j)
					}
				}
				revision := store.WorkRevision(store.IntegrationID())
				time.Sleep(2 * time.Minute)
				after := snapshot()
				if !reflect.DeepEqual(before, after) || revision != store.WorkRevision(store.IntegrationID()) || r.Delivered() != 0 {
					t.Fatalf("work changed while blocked: before=%+v after=%+v", before, after)
				}
				outage.set(false)
				if got := recovery021Receive(t, resumed.attached, 5*time.Second); got != [2]string{original.ConversationID, original.MessageID} {
					t.Fatalf("different execution after recovery: %v", got)
				}
				time.Sleep(15 * time.Second)
				if r.Delivered() != 3 || notices.Load() != 2 || resumed.queries.Load() != 0 || resumed.creates.Load() != 0 || resumed.reads.Load() != 1 {
					t.Fatalf("unexpected work after recovery: notices=%d reads=%d queries=%d delivered=%d", notices.Load(), resumed.reads.Load(), resumed.queries.Load(), r.Delivered())
				}
				_, err = sink.Accept(ctx, storetest.Message("manual", "first", "alice"))
				storetest.Must(t, err)
				time.Sleep(10 * time.Second)
				cancel()
				storetest.Must(t, finished(t, done))
				if resumed.queries.Load() != 1 || resumed.creates.Load() != 0 || r.Delivered() != 4 {
					t.Fatal("manual resend did not reuse the original thread")
				}
			})
		})
	}
}

func TestSlackAdmissionPreservesExistingReconciliationDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, store, seed := setup(t)
		seed.query = func(_ context.Context, q gateway.Query) (gateway.Turn, error) {
			return gateway.Turn{ID: q.MessageID, State: "unknown"}, nil
		}
		_, err := store.Enqueue(ctx, storetest.Message("uncertain", "first", "alice"))
		storetest.Must(t, err)
		w := gateway.Worker{Store: store, Policy: r.Policy, Clients: seed, AgentID: r.AgentID}
		_, err = w.Step(ctx)
		storetest.Must(t, err)
		time.Sleep(gateway.ReconciliationMaxWait - 12*time.Second)
		outage := &slackOutage{changes: make(chan struct{}, 1)}
		outage.set(true)
		r.Slack = outage
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		time.Sleep(11 * time.Second)
		status, err := store.Status(ctx, 10)
		storetest.Must(t, err)
		j := status.GatewayJobs[0]
		if j.State != "querying" || !j.ObservationUncertain || j.PollAttempts != 1 {
			t.Fatalf("early final check: %+v", j)
		}
		time.Sleep(2 * time.Second)
		status, err = store.Status(ctx, 10)
		storetest.Must(t, err)
		if j := status.GatewayJobs[0]; j.Reason != gateway.ConversationClosureReason("reconciliation_deadline") || r.Delivered() != 0 {
			t.Fatalf("missed existing backend deadline: %+v", j)
		}
		cancel()
		storetest.Must(t, finished(t, done))
	})
}
