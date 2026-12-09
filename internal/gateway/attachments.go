package gateway

import (
	"context"

	"github.com/viant/agently-core/protocol/tool/service/scratchpad"
)

// MaxAttachmentBytes follows the native upload service's byte limit.
const MaxAttachmentBytes = scratchpad.MaxArtifactBytes

// SlackFile is the durable projection of an actual files[] entry, not a link unfurl.
// Private download URLs are resolved afresh by the Slack adapter and never stored.
type SlackFile struct {
	ID        string
	Name      string
	MIMEType  string
	SizeBytes *int64
}

type FileContent struct {
	Name     string
	MIMEType string
	Data     []byte
}

// FileReference is a confirmed native upload receipt, usable by the same bound account.
type FileReference struct {
	ID        string
	URI       string
	Name      string
	MIMEType  string
	SizeBytes int64
}

type JobAttachment struct {
	ID    int64
	Index int
	SlackFile
	State         string
	Reason        string
	BackendFileID string
	BackendURI    string
}

// FileDownloader uses the bot installation that accepted the original message.
type FileDownloader interface {
	DownloadFile(context.Context, SlackFile) (FileContent, error)
}

// FileUploader is implemented by backends with native attachment support.
type FileUploader interface {
	UploadFile(context.Context, string, FileContent) (FileReference, error)
}

// AttachmentClaim fences late upload responses against recovery, binding changes
// and another claim. It never claims that a backend Query was dispatched.
type AttachmentClaim struct {
	JobID                 int64
	ClaimCount            int
	GatewayRequestID      string
	ConversationBindingID int64
	ConversationID        string
}

type AttachmentStore interface {
	BeginAttachmentUpload(context.Context, AttachmentClaim, int) error
	SaveAttachmentUpload(context.Context, AttachmentClaim, int, FileReference) error
	RejectAttachments(context.Context, AttachmentClaim, string) error
}

// AttachmentError carries only a fixed, non-sensitive reason from an adapter.
type AttachmentError struct{ Reason string }

func (e *AttachmentError) Error() string { return "file preparation failed" }

func AttachmentNotice(reason string) string {
	var detail string
	switch reason {
	case "attachment_too_large":
		detail = "Each file must be 64 MiB or smaller. Send a smaller file with your question."
	case "attachment_unsupported":
		detail = "This file cannot be read here. Upload the original file directly to Slack with your question."
	case "attachment_metadata_missing":
		detail = "The original file details are unavailable. Send your question and files again."
	case "attachment_upload_uncertain":
		detail = "The file upload could not be confirmed. Send your question and files again."
	case "attachment_backend_unsupported":
		detail = "This integration does not support file uploads."
	case "attachment_download_failed":
		detail = "The file could not be read from Slack. Check access to it and send your question and files again."
	case "attachment_upload_failed":
		detail = "The file could not be uploaded. Send your question and files again."
	default:
		return ""
	}
	return "Your question was not submitted. " + detail
}
