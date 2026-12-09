package gateway

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type attachmentWorkerStore struct {
	Store
	steps    []string
	rejected string
	saveErr  error
}

func (s *attachmentWorkerStore) BeginAttachmentUpload(_ context.Context, _ AttachmentClaim, _ int) error {
	s.steps = append(s.steps, "begin")
	return nil
}
func (s *attachmentWorkerStore) SaveAttachmentUpload(_ context.Context, _ AttachmentClaim, _ int, _ FileReference) error {
	s.steps = append(s.steps, "save")
	return s.saveErr
}
func (s *attachmentWorkerStore) RejectAttachments(_ context.Context, _ AttachmentClaim, reason string) error {
	s.steps = append(s.steps, "reject")
	s.rejected = reason
	return nil
}

type attachmentDownloadFunc func(context.Context, SlackFile) (FileContent, error)

func (f attachmentDownloadFunc) DownloadFile(ctx context.Context, file SlackFile) (FileContent, error) {
	return f(ctx, file)
}

type attachmentUploadClient struct {
	AgentlyClient
	upload func(context.Context, string, FileContent) (FileReference, error)
}

func (c attachmentUploadClient) UploadFile(ctx context.Context, id string, file FileContent) (FileReference, error) {
	return c.upload(ctx, id, file)
}

func attachmentWorkerJob() (*GatewayJob, *ConversationBinding) {
	return &GatewayJob{ID: 1, ClaimCount: 2, GatewayRequestID: "original-request", ConversationBindingID: 3,
			Attachments: []JobAttachment{{Index: 0, SlackFile: SlackFile{ID: "F-one", Name: "image.jpeg"}, State: "pending"}}},
		&ConversationBinding{ID: 3, ConversationID: "original-conversation"}
}

func TestPrepareAttachmentsRecordsReceiptBeforeQuery(t *testing.T) {
	s := &attachmentWorkerStore{}
	j, b := attachmentWorkerJob()
	w := Worker{Store: s, Files: attachmentDownloadFunc(func(_ context.Context, file SlackFile) (FileContent, error) {
		if file.ID != "F-one" {
			t.Fatal("wrong Slack file")
		}
		s.steps = append(s.steps, "download")
		return FileContent{Name: "image.jpeg", MIMEType: "image/jpeg", Data: []byte("original-image")}, nil
	})}
	c := attachmentUploadClient{upload: func(_ context.Context, conversation string, file FileContent) (FileReference, error) {
		if conversation != b.ConversationID || string(file.Data) != "original-image" {
			t.Fatal("file or bound conversation changed")
		}
		s.steps = append(s.steps, "upload")
		return FileReference{ID: "native-file", URI: "/v1/files/native-file?conversationId=original-conversation"}, nil
	}}
	refs, handled, err := w.prepareAttachments(context.Background(), j, b, c)
	if err != nil || handled || len(refs) != 1 || refs[0].Name != "image.jpeg" || refs[0].MIMEType != "image/jpeg" || refs[0].SizeBytes != 14 {
		t.Fatalf("unexpected prepared files: %+v handled=%v err=%v", refs, handled, err)
	}
	if !reflect.DeepEqual(s.steps, []string{"download", "begin", "upload", "save"}) || j.Attachments[0].State != "uploaded" {
		t.Fatalf("upload ordering or durable receipt changed: %v", s.steps)
	}
	// Only references are retained; repeating preparation after a confirmed receipt
	// neither downloads nor uploads the same file again.
	s.steps = nil
	refs, handled, err = w.prepareAttachments(context.Background(), j, b, c)
	if err != nil || handled || len(refs) != 1 || len(s.steps) != 0 {
		t.Fatalf("confirmed upload was repeated: %v %+v %v", s.steps, refs, err)
	}
}

func TestPrepareAttachmentsNeverReturnsPartialFilesOnFailure(t *testing.T) {
	for _, failure := range []string{"download", "upload", "missing_receipt", "save"} {
		t.Run(failure, func(t *testing.T) {
			s := &attachmentWorkerStore{}
			j, b := attachmentWorkerJob()
			j.Attachments = append([]JobAttachment{{Index: 0, SlackFile: SlackFile{ID: "F-ready"}, State: "uploaded", BackendFileID: "ready", BackendURI: "native://ready"}}, j.Attachments...)
			j.Attachments[1].Index = 1
			w := Worker{Store: s, Files: attachmentDownloadFunc(func(context.Context, SlackFile) (FileContent, error) {
				if failure == "download" {
					return FileContent{}, &AttachmentError{Reason: "attachment_download_failed"}
				}
				return FileContent{Name: "image.jpeg", Data: []byte("image")}, nil
			})}
			c := attachmentUploadClient{upload: func(context.Context, string, FileContent) (FileReference, error) {
				if failure == "upload" {
					return FileReference{}, errors.New("private transport detail")
				}
				if failure == "missing_receipt" {
					return FileReference{}, nil
				}
				return FileReference{ID: "native", URI: "native://file"}, nil
			}}
			if failure == "save" {
				s.saveErr = errors.New("database unavailable")
			}
			refs, handled, err := w.prepareAttachments(context.Background(), j, b, c)
			if len(refs) != 0 {
				t.Fatal("partial files escaped into Query")
			}
			if failure == "save" {
				if err == nil || handled || j.Attachments[1].State != "uploading" {
					t.Fatal("lost receipt persistence was hidden")
				}
			} else if err != nil || !handled || s.rejected == "" {
				t.Fatalf("missing actionable unsubmitted outcome: handled=%v rejected=%s err=%v", handled, s.rejected, err)
			}
		})
	}
}

func TestPrepareAttachmentCancellationLeavesUncertainUploadForRecovery(t *testing.T) {
	s := &attachmentWorkerStore{}
	j, b := attachmentWorkerJob()
	ctx, cancel := context.WithCancel(context.Background())
	w := Worker{Store: s, Files: attachmentDownloadFunc(func(context.Context, SlackFile) (FileContent, error) { return FileContent{Data: []byte("image")}, nil })}
	c := attachmentUploadClient{upload: func(context.Context, string, FileContent) (FileReference, error) {
		cancel()
		return FileReference{}, context.Canceled
	}}
	refs, handled, err := w.prepareAttachments(ctx, j, b, c)
	if !errors.Is(err, context.Canceled) || handled || len(refs) != 0 || j.Attachments[0].State != "uploading" || s.rejected != "" {
		t.Fatal("interrupted POST was made safe to replay")
	}
}

func TestAttachmentPreparationRejectsLostAndUncertainMetadata(t *testing.T) {
	for _, state := range []string{"uploading", "uncertain", "uploaded", "unrecognized"} {
		j, _ := attachmentWorkerJob()
		j.Attachments[0].State = state
		if attachmentPreparationReason(j) == "" {
			t.Fatalf("unsafe %s attachment accepted", state)
		}
	}
	if got := attachmentPreparationReason(&GatewayJob{Message: Message{HasAttachments: true}}); got != "attachment_metadata_missing" {
		t.Fatal(got)
	}
	if got := attachmentPreparationReason(&GatewayJob{}); got != "" {
		t.Fatal("plain text now requires files")
	}
}
