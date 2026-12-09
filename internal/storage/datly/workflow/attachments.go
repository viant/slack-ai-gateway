package workflow

import (
	"context"
	"sort"
	"strings"
	"time"

	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// Attachment changes share the job's native transaction and physical thread
// owner. A durable upload marker is separate from the backend Query marker.
func (x *execution) attachments(ctx context.Context, in *Input) error {
	c := in.AttachmentClaim
	j, err := x.job(ctx, c.JobID, true)
	if err != nil {
		return err
	}
	if j.ConversationBinding != nil && j.ConversationBinding.RetentionDeleteStartedAt != nil {
		return gateway.ErrThreadRetiring
	}
	// A manager can terminalize an unsubmitted processing job while the
	// external upload is in flight. Preserve that already committed disposition
	// without replacing its notice or reviving the question.
	if in.Action == "reject_attachments" && gateway.AttachmentNotice(in.Text) != "" && finishedJob(j) && attachmentClaimIdentityMatches(j, c) {
		return nil
	}
	if !attachmentClaimMatches(j, c) {
		return gateway.ErrConflict
	}
	if in.Action == "reject_attachments" {
		return x.rejectAttachmentJob(ctx, j, in.Text)
	}
	b := j.ConversationBinding
	if b == nil || b.GatewayBindingState != "ready" || b.ClosedAt != nil || c.ConversationID == "" {
		return gateway.ErrConflict
	}
	var file *jr.GatewayJobAttachment
	for _, a := range j.GatewayJobAttachments {
		if a != nil && a.AttachmentIndex == in.AttachmentIndex {
			if file != nil {
				return gateway.ErrConflict
			}
			file = a
		}
	}
	if file == nil || file.JobId != j.Id {
		return gateway.ErrConflict
	}
	patch := &jw.GatewayJobAttachment{}
	patch.SetId(file.Id)
	patch.SetUpdatedAt(timestamp(time.Now()))
	switch in.Action {
	case "begin_attachment_upload":
		if file.UploadState != "pending" || strings.TrimSpace(file.SlackFileId) == "" ||
			file.BackendFileId != nil || file.BackendFileUri != nil {
			return gateway.ErrConflict
		}
		patch.SetUploadState("uploading")
	case "save_attachment_upload":
		r := in.AttachmentReference
		if file.UploadState != "uploading" || strings.TrimSpace(r.ID) == "" || strings.TrimSpace(r.URI) == "" ||
			strings.TrimSpace(r.Name) == "" || r.SizeBytes < 0 || r.SizeBytes > gateway.MaxAttachmentBytes {
			return gateway.ErrConflict
		}
		patch.SetUploadState("uploaded")
		patch.SetUploadReason("")
		patch.SetBackendFileId(&r.ID)
		patch.SetBackendFileUri(&r.URI)
		// Reconstruct the exact confirmed native reference after a restart,
		// including any name or media type normalized by the upload producer.
		patch.SetFileName(r.Name)
		patch.SetMimeType(r.MIMEType)
		patch.SetSizeBytes(&r.SizeBytes)
	default:
		return gateway.ErrConflict
	}
	row := jobUpdate(j)
	row.SetGatewayJobAttachments([]*jw.GatewayJobAttachment{patch})
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}

func attachmentClaimMatches(j *jr.GatewayJob, c gateway.AttachmentClaim) bool {
	return j.GatewayExecutionState == "processing" && attachmentClaimIdentityMatches(j, c)
}
func attachmentClaimIdentityMatches(j *jr.GatewayJob, c gateway.AttachmentClaim) bool {
	if accountJob(j) || j.BackendSubmissionStartedAt != nil ||
		c.JobID != int64(j.Id) || c.ClaimCount <= 0 || c.ClaimCount != j.GatewayExecutionClaimCount ||
		c.GatewayRequestID == "" || c.GatewayRequestID != j.GatewayRequestId ||
		c.ConversationBindingID != int64(deref(j.ConversationBindingId)) {
		return false
	}
	b := j.ConversationBinding
	if c.ConversationBindingID == 0 {
		return b == nil && c.ConversationID == ""
	}
	return b != nil && int64(b.Id) == c.ConversationBindingID && b.IntegrationId == j.IntegrationId &&
		b.SlackChannelId == j.SlackChannelId && b.SlackThreadRootMessageId == j.SlackThreadRootMessageId &&
		b.ClosedAt == nil && c.ConversationID == deref(b.BackendConversationId)
}

// The terminal disposition is per question; file failures never close a ready
// conversation or reject later questions queued in the same Slack thread.
func (x *execution) rejectAttachmentJob(ctx context.Context, j *jr.GatewayJob, reason string) error {
	text := gateway.AttachmentNotice(reason)
	if text == "" || accountJob(j) || j.BackendSubmissionStartedAt != nil || finishedJob(j) {
		return gateway.ErrConflict
	}
	now := timestamp(time.Now())
	row := jobUpdate(j)
	row.SetGatewayExecutionState("completed")
	row.SetGatewayExecutionOutcome("not_submitted")
	row.SetGatewayExecutionReason(reason)
	row.SetGatewayExecutionFinishedAt(&now)
	row.SetGatewayExecutionResultText(&text)
	row.SetBackendPollReady(0)
	row.SetBackendNextPollAt(nil)
	index := 0
	for _, outgoing := range j.SlackOutgoingMessages {
		if outgoing.SlackMessageIndex >= index {
			index = outgoing.SlackMessageIndex + 1
		}
	}
	row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: index, SlackMessageKind: gateway.DeliveryResponse, SlackMessageText: &text, SlackMessageFormat: string(gateway.ReplyPlain), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
	var changes []*jw.GatewayJobAttachment
	for _, a := range j.GatewayJobAttachments {
		if a == nil || a.UploadState == "uploaded" {
			continue
		}
		p := &jw.GatewayJobAttachment{}
		p.SetId(a.Id)
		state := "failed"
		if a.UploadState == "uncertain" || (a.UploadState == "uploading" && reason == "attachment_upload_uncertain") {
			state = "uncertain"
		}
		p.SetUploadState(state)
		p.SetUploadReason(reason)
		p.SetUpdatedAt(now)
		changes = append(changes, p)
	}
	if len(changes) != 0 {
		row.SetGatewayJobAttachments(changes)
	}
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}

// Query dispatch requires actual native receipts for the whole original set.
// In particular, an old has_attachments bit cannot turn into a text-only query.
func attachmentQueryReady(j *jr.GatewayJob) bool {
	if j.PromptHasAttachments != 0 && len(j.GatewayJobAttachments) == 0 {
		return false
	}
	files := append([]*jr.GatewayJobAttachment(nil), j.GatewayJobAttachments...)
	sort.Slice(files, func(i, k int) bool {
		return files[i] != nil && (files[k] == nil || files[i].AttachmentIndex < files[k].AttachmentIndex)
	})
	for i, a := range files {
		if a == nil || a.JobId != j.Id || a.AttachmentIndex != i || strings.TrimSpace(a.SlackFileId) == "" ||
			a.UploadState != "uploaded" || strings.TrimSpace(deref(a.BackendFileId)) == "" ||
			strings.TrimSpace(deref(a.BackendFileUri)) == "" || a.SizeBytes == nil || *a.SizeBytes < 0 || *a.SizeBytes > gateway.MaxAttachmentBytes {
			return false
		}
	}
	return true
}
