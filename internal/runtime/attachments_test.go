package runtime_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type runtimeFileSource struct {
	sourceFunc
	downloads atomic.Int32
}

func (s *runtimeFileSource) DownloadFile(_ context.Context, file gateway.SlackFile) (gateway.FileContent, error) {
	s.downloads.Add(1)
	return gateway.FileContent{Name: file.Name, MIMEType: file.MIMEType, Data: []byte("original-file")}, nil
}

type runtimeFileBackend struct {
	*backend
	uploads atomic.Int32
}

func (b *runtimeFileBackend) ForIdentity(context.Context, gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	return b, nil
}

func (b *runtimeFileBackend) UploadFile(_ context.Context, conversation string, file gateway.FileContent) (gateway.FileReference, error) {
	b.uploads.Add(1)
	return gateway.FileReference{ID: "uploaded", URI: "/v1/files/uploaded?conversationId=" + conversation,
		Name: file.Name, MIMEType: file.MIMEType, SizeBytes: int64(len(file.Data))}, nil
}

func TestRuntimeUsesFilesFromOriginalSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _, inner := setup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		sinks := make(chan gateway.EventSink, 1)
		source := &runtimeFileSource{sourceFunc: func(ctx context.Context, sink gateway.EventSink, ready func()) error {
			ready()
			sinks <- sink
			<-ctx.Done()
			return nil
		}}
		b := &runtimeFileBackend{backend: inner}
		r.Source, r.Clients = source, b
		queries := make(chan gateway.Query, 2)
		inner.query = func(_ context.Context, query gateway.Query) (gateway.Turn, error) {
			queries <- query
			return gateway.Turn{ID: query.MessageID, State: "completed", Content: "The image shows a cat."}, nil
		}
		deliveries := make(chan gateway.SlackOutgoingMessage, 2)
		r.Sender = senderFunc(func(_ context.Context, d gateway.SlackOutgoingMessage) (string, error) {
			deliveries <- d
			return "delivered", nil
		})
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		var sink gateway.EventSink
		select {
		case sink = <-sinks:
		case err := <-done:
			t.Fatalf("startup failed: %v", err)
		case <-ctx.Done():
			t.Fatal("no source")
		}
		m := storetest.Message("file-runtime", "file-thread", "alice")
		m.Text = "What is in this image?"
		m.Files = []gateway.SlackFile{{ID: "F-image", Name: "cat.jpeg", MIMEType: "image/jpeg"}}
		result, err := sink.Accept(ctx, m)
		storetest.Must(t, err)
		if !result.Accepted {
			t.Fatal("file message not accepted")
		}
		select {
		case q := <-queries:
			if len(q.Attachments) != 1 || q.Attachments[0].ID != "uploaded" || q.Text != m.Text {
				t.Fatalf("Query lost attachments: %+v", q)
			}
		case err := <-done:
			t.Fatalf("file workflow stopped runtime: %v", err)
		case <-ctx.Done():
			t.Fatal("no file Query")
		}
		select {
		case d := <-deliveries:
			if d.RootTS != m.RootTS || !strings.Contains(d.Text, "cat") || strings.Contains(d.Text, "not read") {
				t.Fatalf("invalid delivery: %+v", d)
			}
		case err := <-done:
			t.Fatalf("delivery stopped runtime: %v", err)
		case <-ctx.Done():
			t.Fatal("no file response")
		}
		cancel()
		storetest.Must(t, finished(t, done))
		if source.downloads.Load() != 1 || b.uploads.Load() != 1 || inner.queries.Load() != 1 {
			t.Fatal("file preparation or Query repeated")
		}
	})
}
