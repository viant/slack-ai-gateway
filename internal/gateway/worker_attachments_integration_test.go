package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type fileDownloadFunc func(context.Context, gateway.SlackFile) (gateway.FileContent, error)

func (f fileDownloadFunc) DownloadFile(ctx context.Context, file gateway.SlackFile) (gateway.FileContent, error) {
	return f(ctx, file)
}

type fileBackend struct {
	fakeAgently
	uploads int
	upload  func(context.Context, string, gateway.FileContent) (gateway.FileReference, error)
}

type fileClient struct {
	gateway.AgentlyClient
	backend *fileBackend
}

func (f *fileBackend) ForIdentity(ctx context.Context, id gateway.ExecutionIdentity) (gateway.AgentlyClient, error) {
	c, err := f.fakeAgently.ForIdentity(ctx, id)
	return &fileClient{AgentlyClient: c, backend: f}, err
}

func (c *fileClient) UploadFile(ctx context.Context, conversation string, file gateway.FileContent) (gateway.FileReference, error) {
	c.backend.uploads++
	if c.backend.upload != nil {
		return c.backend.upload(ctx, conversation, file)
	}
	id := fmt.Sprintf("native-%d", c.backend.uploads)
	return gateway.FileReference{ID: id, URI: "/v1/files/" + id + "?conversationId=" + conversation,
		Name: file.Name, MIMEType: file.MIMEType, SizeBytes: int64(len(file.Data))}, nil
}

func fileMessage(event, thread string) gateway.Message {
	m := storetest.Message(event, thread, "alice")
	m.Text = "Describe the attached files."
	m.Files = []gateway.SlackFile{{ID: "F-image", Name: "cat.jpeg", MIMEType: "image/jpeg"}}
	return m
}

func TestFileWorkerFileOnlyStartsConversationAndContinuesAfterRestart(t *testing.T) {
	ctx := context.Background()
	s, reopen := database(t)
	m := fileMessage("file-only", "file-only-thread")
	m.Text = "  "
	accept(t, s, m)
	s = reopen() // The file-only job must survive ACK and recovery.
	b := &fileBackend{}
	downloads := 0
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(_ context.Context, file gateway.SlackFile) (gateway.FileContent, error) {
		downloads++
		return gateway.FileContent{Name: file.Name, MIMEType: file.MIMEType, Data: []byte("image")}, nil
	})}
	work(t, w)
	created, queries := b.snapshot()
	if len(created) != 1 || len(queries) != 1 || downloads != 1 || b.uploads != 1 {
		t.Fatalf("file-only prompt was not submitted once: created=%d queries=%d downloads=%d uploads=%d", len(created), len(queries), downloads, b.uploads)
	}
	first := queries[0].Query
	if first.Text != "" || len(first.Attachments) != 1 || first.Attachments[0].ID != "native-1" {
		t.Fatalf("file-only prompt gained instructions or lost its receipt: %+v", first)
	}
	d, err := s.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if d == nil || !strings.Contains(d.Text, "TEST RESPONSE") {
		t.Fatalf("file-only response missing: %+v", d)
	}
	storetest.Must(t, s.Delivered(ctx, d.ID, "file-only-response"))
	s = reopen()
	w.Store = s
	if !accept(t, s, m).Duplicate {
		t.Fatal("file-only event was not deduplicated after restart")
	}
	if worked, err := w.Step(ctx); err != nil || worked {
		t.Fatal("file-only prompt replayed after restart", err)
	}
	followup := storetest.Message("file-only-followup", m.RootTS, "alice")
	followup.Text = "Describe the image I just sent."
	accept(t, s, followup)
	work(t, w)
	created, queries = b.snapshot()
	if len(created) != 1 || len(queries) != 2 || b.uploads != 1 || downloads != 1 {
		t.Fatal("follow-up recreated the conversation or repeated the upload")
	}
	if q := queries[1].Query; q.ConversationID != first.ConversationID || q.Text != followup.Text || len(q.Attachments) != 0 {
		t.Fatalf("follow-up did not continue the file-only conversation: %+v", q)
	}
}

func TestFileWorkerPersistsIntakeAndSubmitsAllReferencesOnce(t *testing.T) {
	s, reopen := database(t)
	m := fileMessage("files", "thread-files")
	m.Files = append(m.Files, gateway.SlackFile{ID: "F-report", Name: "report.pdf", MIMEType: "application/pdf"})
	accept(t, s, m)
	s = reopen() // ACK already happened; metadata must survive before any download.
	b := &fileBackend{}
	var downloaded []string
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(_ context.Context, file gateway.SlackFile) (gateway.FileContent, error) {
		downloaded = append(downloaded, file.ID)
		return gateway.FileContent{Name: file.Name, MIMEType: file.MIMEType, Data: []byte(file.ID)}, nil
	})}
	work(t, w)
	created, queries := b.snapshot()
	if len(created) != 1 || len(queries) != 1 || len(downloaded) != 2 || b.uploads != 2 || len(queries[0].Query.Attachments) != 2 {
		t.Fatalf("files missing or duplicated: created=%d queries=%d downloads=%v uploads=%d", len(created), len(queries), downloaded, b.uploads)
	}
	for i, ref := range queries[0].Query.Attachments {
		if ref.ID != fmt.Sprintf("native-%d", i+1) || !strings.Contains(ref.URI, "conversationId="+queries[0].Query.ConversationID) {
			t.Fatal("file receipt detached from original conversation")
		}
	}
	d, err := s.ClaimDelivery(context.Background())
	storetest.Must(t, err)
	if d == nil || strings.Contains(d.Text, "Attachments were not read") || !strings.Contains(d.Text, "TEST RESPONSE") {
		t.Fatalf("file response missing or misleading: %+v", d)
	}
	s = reopen()
	w.Store = s
	if worked, err := w.Step(context.Background()); err != nil || worked {
		t.Fatal("completed prompt replayed after restart", err)
	}
	_, queries = b.snapshot()
	if len(queries) != 1 || b.uploads != 2 {
		t.Fatal("restart repeated upload or Query")
	}
}

func TestFileWorkerReusesReceiptSavedBeforeShutdown(t *testing.T) {
	ctx := context.Background()
	s, reopen := database(t)
	m := fileMessage("saved-upload", "saved-thread")
	accept(t, s, m)
	j, err := s.ClaimJob(ctx)
	storetest.Must(t, err)
	d, err := policy().Authorize(ctx, m, nil)
	storetest.Must(t, err)
	binding, err := s.BindJob(ctx, j.ID, d)
	storetest.Must(t, err)
	storetest.Must(t, s.BeginCreate(ctx, binding.ID))
	storetest.Must(t, s.SetConversation(ctx, binding.ID, "saved-conversation"))
	files := s.(gateway.AttachmentStore)
	claim := gateway.AttachmentClaim{JobID: j.ID, ClaimCount: j.ClaimCount, GatewayRequestID: j.GatewayRequestID,
		ConversationBindingID: binding.ID, ConversationID: "saved-conversation"}
	storetest.Must(t, files.BeginAttachmentUpload(ctx, claim, 0))
	storetest.Must(t, files.SaveAttachmentUpload(ctx, claim, 0, gateway.FileReference{ID: "saved-native", URI: "/v1/files/saved-native?conversationId=saved-conversation", Name: "cat.jpeg", MIMEType: "image/jpeg", SizeBytes: 5}))
	s = reopen()
	b := &fileBackend{}
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(context.Context, gateway.SlackFile) (gateway.FileContent, error) {
		t.Fatal("confirmed file was downloaded again")
		return gateway.FileContent{}, nil
	})}
	work(t, w)
	created, queries := b.snapshot()
	if len(created) != 0 || b.uploads != 0 || len(queries) != 1 || queries[0].Query.MessageID != j.GatewayRequestID || queries[0].Query.Attachments[0].ID != "saved-native" {
		t.Fatal("saved receipt/correlation was not reused")
	}
}

func TestFileWorkerUncertainUploadDoesNotReplayOrBlockThread(t *testing.T) {
	s, reopen := database(t)
	m := fileMessage("uncertain-upload", "uncertain-thread")
	accept(t, s, m)
	ctx, cancel := context.WithCancel(context.Background())
	b := &fileBackend{upload: func(context.Context, string, gateway.FileContent) (gateway.FileReference, error) {
		cancel()
		return gateway.FileReference{}, context.Canceled
	}}
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(context.Context, gateway.SlackFile) (gateway.FileContent, error) {
		return gateway.FileContent{Name: "cat.jpeg", MIMEType: "image/jpeg", Data: []byte("image")}, nil
	})}
	worked, err := w.Step(ctx)
	if !worked || !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected interrupted upload: %v %v", worked, err)
	}
	s = reopen()
	w.Store = s
	if worked, err := w.Step(context.Background()); worked || err != nil {
		t.Fatal("uncertain upload was requeued", err)
	}
	d, err := s.ClaimDelivery(context.Background())
	storetest.Must(t, err)
	if d == nil || d.Text != gateway.AttachmentNotice("attachment_upload_uncertain") {
		t.Fatalf("uncertainty not explained: %+v", d)
	}
	binding, err := s.GetBinding(context.Background(), m.ThreadKey)
	storetest.Must(t, err)
	if binding == nil || binding.State != "ready" {
		t.Fatal("upload closed the thread")
	}
	b.upload = nil
	followup := storetest.Message("after-upload-failure", m.RootTS, "alice")
	accept(t, s, followup)
	work(t, w)
	_, queries := b.snapshot()
	if b.uploads != 1 || len(queries) != 1 || queries[0].Query.Text != followup.Text {
		t.Fatal("file failure blocked or replayed the thread")
	}
}

func TestFileWorkerPartialUploadNeverSubmitsBareText(t *testing.T) {
	s, _ := database(t)
	m := fileMessage("partial", "partial-thread")
	m.Files = append(m.Files, gateway.SlackFile{ID: "F-missing", Name: "private.pdf"})
	accept(t, s, m)
	b := &fileBackend{}
	w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(_ context.Context, f gateway.SlackFile) (gateway.FileContent, error) {
		if f.ID == "F-missing" {
			return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_download_failed"}
		}
		return gateway.FileContent{Name: f.Name, MIMEType: f.MIMEType, Data: []byte("image")}, nil
	})}
	work(t, w)
	_, queries := b.snapshot()
	if b.uploads != 1 || len(queries) != 0 {
		t.Fatal("partial attachment list reached Query")
	}
	d, err := s.ClaimDelivery(context.Background())
	storetest.Must(t, err)
	if d == nil || d.Text != gateway.AttachmentNotice("attachment_download_failed") {
		t.Fatal("file failure was silent")
	}
}

func TestFileWorkerReadinessCleanupWinsLateUpload(t *testing.T) {
	for _, when := range []string{"download", "upload_error", "upload_success"} {
		t.Run(when, func(t *testing.T) {
			s, _ := database(t)
			m := fileMessage("outage-"+when, "outage-thread")
			accept(t, s, m)
			b := &fileBackend{upload: func(ctx context.Context, _ string, file gateway.FileContent) (gateway.FileReference, error) {
				storetest.Must(t, s.FailUnstarted(ctx, "backend_unavailable"))
				if when == "upload_error" {
					return gateway.FileReference{}, gateway.ErrBackendUnavailable
				}
				return gateway.FileReference{ID: "late-file", URI: "native://late", Name: file.Name}, nil
			}}
			w := gateway.Worker{Store: s, Policy: policy(), Clients: b, AgentID: "steward", Files: fileDownloadFunc(func(ctx context.Context, f gateway.SlackFile) (gateway.FileContent, error) {
				if when == "download" {
					storetest.Must(t, s.FailUnstarted(ctx, "backend_unavailable"))
				}
				return gateway.FileContent{Name: f.Name, Data: []byte("image")}, nil
			})}
			work(t, w)
			_, queries := b.snapshot()
			if len(queries) != 0 {
				t.Fatal("an outage-ended question was submitted")
			}
			d, err := s.ClaimDelivery(context.Background())
			storetest.Must(t, err)
			if d == nil || d.Text != gateway.BackendNotice("backend_unavailable") {
				t.Fatalf("original outage notice replaced: %+v", d)
			}
			storetest.Must(t, s.Delivered(context.Background(), d.ID, "sent"))
			if d, err := s.ClaimDelivery(context.Background()); err != nil || d != nil {
				t.Fatal("late upload created a duplicate notice", err)
			}
		})
	}
}
