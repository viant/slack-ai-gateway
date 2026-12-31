package gateway

import (
	"context"
	"errors"
	"strings"
	"time"
)

func attachedBinding(j *GatewayJob, b *ConversationBinding) *ConversationBinding {
	if b != nil && j.ConversationBindingID == b.ID {
		return b
	}
	return nil
}

func attachmentClaim(j *GatewayJob, b *ConversationBinding) AttachmentClaim {
	c := AttachmentClaim{JobID: j.ID, ClaimCount: j.ClaimCount, GatewayRequestID: j.GatewayRequestID,
		ConversationBindingID: j.ConversationBindingID}
	if b != nil {
		c.ConversationBindingID, c.ConversationID = b.ID, b.ConversationID
	}
	return c
}

func attachmentPreparationReason(j *GatewayJob) string {
	if j.HasAttachments && len(j.Attachments) == 0 {
		return "attachment_metadata_missing"
	}
	for i, a := range j.Attachments {
		if a.Index != i || strings.TrimSpace(a.SlackFile.ID) == "" {
			return "attachment_metadata_missing"
		}
		switch a.State {
		case "pending":
		case "uploaded":
			if strings.TrimSpace(a.BackendFileID) == "" || strings.TrimSpace(a.BackendURI) == "" || a.SizeBytes == nil {
				return "attachment_upload_uncertain"
			}
		case "uploading", "uncertain":
			return "attachment_upload_uncertain"
		default:
			if AttachmentNotice(a.Reason) != "" {
				return a.Reason
			}
			return "attachment_upload_failed"
		}
		if a.SizeBytes != nil && (*a.SizeBytes < 0 || *a.SizeBytes > MaxAttachmentBytes) {
			return "attachment_too_large"
		}
	}
	return ""
}

func (w Worker) rejectAttachments(ctx context.Context, j *GatewayJob, b *ConversationBinding, reason string) error {
	return InThread(ctx, w.Store, func(local Store) error {
		files, ok := local.(AttachmentStore)
		if !ok {
			return ErrConflict
		}
		return files.RejectAttachments(ctx, attachmentClaim(j, b), reason)
	})
}

// Downloads are safe to repeat. Every non-idempotent upload is durably marked
// first; a missing receipt must be settled as uncertain, never blindly retried.
func (w Worker) prepareAttachments(ctx context.Context, j *GatewayJob, b *ConversationBinding, client AgentlyClient) ([]FileReference, bool, error) {
	if len(j.Attachments) == 0 {
		return nil, false, nil
	}
	uploader, ok := client.(FileUploader)
	if !ok || w.Files == nil {
		return nil, true, w.rejectAttachments(ctx, j, b, "attachment_backend_unsupported")
	}
	claim := attachmentClaim(j, b)
	refs := make([]FileReference, 0, len(j.Attachments))
	for i := range j.Attachments {
		a := &j.Attachments[i]
		if a.State == "uploaded" {
			ref := FileReference{ID: a.BackendFileID, URI: a.BackendURI, Name: a.Name, MIMEType: a.MIMEType}
			if a.SizeBytes != nil {
				ref.SizeBytes = *a.SizeBytes
			}
			refs = append(refs, ref)
			continue
		}
		if w.slackInterrupted() {
			return nil, true, w.slackUnavailable(ctx, j, nil)
		}
		content, err := w.Files.DownloadFile(ctx, a.SlackFile)
		if err != nil {
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			if w.slackInterrupted() || IsTransientSlack(err) {
				return nil, true, errors.Join(w.slackUnavailable(ctx, j, err), slackAttachmentAuth(err))
			}
			reason := "attachment_download_failed"
			var failure *AttachmentError
			if errors.As(err, &failure) && AttachmentNotice(failure.Reason) != "" {
				reason = failure.Reason
			}
			return nil, true, errors.Join(w.rejectAttachments(ctx, j, b, reason), slackAttachmentAuth(err))
		}
		if int64(len(content.Data)) > MaxAttachmentBytes {
			return nil, true, w.rejectAttachments(ctx, j, b, "attachment_too_large")
		}
		err = w.withReady(ctx, func(local Store) error {
			files, ok := local.(AttachmentStore)
			if !ok {
				return ErrConflict
			}
			return files.BeginAttachmentUpload(ctx, claim, a.Index)
		})
		if err != nil {
			if errors.Is(err, ErrBackendUnavailable) {
				return nil, true, w.deferUnavailable(ctx, j)
			}
			if errors.Is(err, ErrConflict) {
				return nil, true, w.rejectAttachments(ctx, j, b, "attachment_upload_failed")
			}
			return nil, false, err
		}
		a.State = "uploading"
		uploadCtx, cancel := context.WithTimeout(ctx, w.Timing.defaults().Timeout)
		ref, err := uploader.UploadFile(uploadCtx, b.ConversationID, content)
		cancel()
		if err != nil || strings.TrimSpace(ref.ID) == "" || strings.TrimSpace(ref.URI) == "" {
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			return nil, true, w.rejectAttachments(ctx, j, b, "attachment_upload_uncertain")
		}
		if ref.Name == "" {
			ref.Name = content.Name
		}
		if ref.MIMEType == "" {
			ref.MIMEType = content.MIMEType
		}
		if strings.TrimSpace(ref.Name) == "" {
			return nil, true, w.rejectAttachments(ctx, j, b, "attachment_upload_uncertain")
		}
		ref.SizeBytes = int64(len(content.Data))
		content.Data = nil
		persist, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		err = InThread(persist, w.Store, func(local Store) error {
			files, ok := local.(AttachmentStore)
			if !ok {
				return ErrConflict
			}
			return files.SaveAttachmentUpload(persist, claim, a.Index, ref)
		})
		stop()
		if err != nil {
			if errors.Is(err, ErrConflict) {
				// Readiness cleanup may have already ended this exact question.
				// Its original notice wins; a stale receipt never starts Query.
				return nil, true, w.rejectAttachments(ctx, j, b, "attachment_upload_uncertain")
			}
			return nil, false, err // Recovery sees uploading without a confirmed receipt.
		}
		a.State, a.BackendFileID, a.BackendURI = "uploaded", ref.ID, ref.URI
		a.Name, a.MIMEType, a.SizeBytes = ref.Name, ref.MIMEType, &ref.SizeBytes
		refs = append(refs, ref)
	}
	return refs, false, nil
}

func slackAttachmentAuth(err error) error {
	if errors.Is(err, ErrSlackAuth) {
		return err
	}
	return nil
}
