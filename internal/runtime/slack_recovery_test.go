package runtime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type interruptedDirectory struct {
	gateway.SlackDirectory
	offline atomic.Bool
}

func (d *interruptedDirectory) Channel(ctx context.Context, workspace, id string, fresh bool) (gateway.ChannelInfo, error) {
	if d.offline.Load() {
		failure := gateway.NewSlackFailure("bot", "metadata", gateway.ErrMetadataUnavailable)
		failure.Operation, failure.Stage, failure.ErrorOrigin, failure.Category = "conversations.info", "call", "transport", "timeout"
		return gateway.ChannelInfo{}, failure
	}
	return d.SlackDirectory.Channel(ctx, workspace, id, fresh)
}

func TestRuntimeResumesObservationAndIntakeAfterSlackTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, store, seed := setup(t)
		var original gateway.Query
		seed.query = func(_ context.Context, q gateway.Query) (gateway.Turn, error) {
			original = q
			return gateway.Turn{ID: q.MessageID, State: "running"}, nil
		}
		_, err := store.Enqueue(ctx, storetest.Message("submitted", "first", "alice"))
		storetest.Must(t, err)
		worker := gateway.Worker{Store: store, Policy: r.Policy, Clients: seed, AgentID: r.AgentID}
		_, err = worker.Step(ctx)
		storetest.Must(t, err)

		// Both the poll and progress update must recheck the same channel.
		policy := r.Policy.(gateway.ConfiguredPolicy)
		directory := &interruptedDirectory{SlackDirectory: policy.Directory}
		directory.offline.Store(true)
		policy.Directory = gateway.NewCachedDirectory(directory)
		r.Policy = policy
		resumed := &recovery021Backend{attached: make(chan [2]string, 2)}
		r.Clients = resumed
		connected := make(chan gateway.EventSink, 1)
		r.Source = sourceFunc(func(ctx context.Context, sink gateway.EventSink, ready func()) error {
			select {
			case <-time.After(45 * time.Second):
				ready()
				connected <- sink
			case <-ctx.Done():
				return nil
			}
			<-ctx.Done()
			return nil
		})
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		sink := recovery021Receive(t, connected, time.Minute)
		time.Sleep(5 * time.Second)
		snapshot, err := store.Status(ctx, 10)
		storetest.Must(t, err)
		job := snapshot.GatewayJobs[0]
		if job.State != "querying" || job.ProgressReason != "policy_unavailable" || job.NextAttemptAt <= time.Now().UnixMilli() ||
			resumed.reads.Load() != 0 || r.Delivered() != 0 {
			t.Fatalf("poll and progress should be deferred: %+v", job)
		}
		select {
		case err := <-done:
			t.Fatalf("transient metadata error stopped the integration: %v", err)
		default:
		}
		directory.offline.Store(false)
		accepted, err := sink.Accept(ctx, storetest.Message("later", "second", "alice"))
		storetest.Must(t, err)
		if !accepted.Accepted {
			t.Fatal("new event was not accepted")
		}
		attached := recovery021Receive(t, resumed.attached, time.Minute)
		if attached != [2]string{original.ConversationID, original.MessageID} {
			t.Fatal("polling resumed with different identifiers")
		}
		time.Sleep(10 * time.Second)
		cancel()
		storetest.Must(t, finished(t, done))
		if r.Delivered() != 2 || resumed.reads.Load() != 1 || resumed.queries.Load() != 1 || resumed.creates.Load() != 1 {
			t.Fatalf("unexpected recovery: replies=%d reads=%d queries=%d creates=%d", r.Delivered(), resumed.reads.Load(), resumed.queries.Load(), resumed.creates.Load())
		}
	})
}
