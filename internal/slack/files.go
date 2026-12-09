package slack

import (
	"context"
	"errors"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const fileDownloadTimeout = 120 * time.Second

var errFileTooLarge = errors.New("file exceeds attachment limit")

var _ gateway.FileDownloader = (*Source)(nil)

// DownloadFile resolves private URLs only while preparing an already accepted
// job. The native SDK owns authentication, Slack URL checks and file download.
func (s *Source) DownloadFile(ctx context.Context, file gateway.SlackFile) (gateway.FileContent, error) {
	if file.ID == "" {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_metadata_missing"}
	}
	if s.files == nil {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_download_failed"}
	}
	ctx, cancel := context.WithTimeout(ctx, fileDownloadTimeout)
	defer cancel()
	current, _, _, err := s.files.GetFileInfoContext(ctx, file.ID, 1, 1)
	if err != nil {
		return gateway.FileContent{}, fileDownloadFailure(err)
	}
	if current == nil || current.ID != file.ID {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_download_failed"}
	}
	if current.IsExternal || current.Mode == "external" || current.Filetype == "remote" {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_unsupported"}
	}
	if int64(current.Size) > gateway.MaxAttachmentBytes {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_too_large"}
	}
	if current.Size < 0 {
		return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_download_failed"}
	}
	downloadURL := current.URLPrivateDownload
	if downloadURL == "" {
		downloadURL = current.URLPrivate
	}
	var content limitedFileBuffer
	if err = s.files.GetFileContext(ctx, downloadURL, &content); err != nil {
		if errors.Is(err, errFileTooLarge) {
			return gateway.FileContent{}, &gateway.AttachmentError{Reason: "attachment_too_large"}
		}
		return gateway.FileContent{}, fileDownloadFailure(err)
	}
	name, mimeType := current.Name, current.Mimetype
	if name == "" {
		name = file.Name
	}
	if mimeType == "" {
		mimeType = file.MIMEType
	}
	return gateway.FileContent{Name: name, MIMEType: mimeType, Data: content.data}, nil
}

func fileDownloadFailure(err error) error {
	if classifySendError(err).Kind == gateway.SendCredentials {
		return operationFailure(err, "bot", "file_download", gateway.ErrSlackAuth)
	}
	// Upstream errors may contain private URLs, bodies or the installation token.
	return &gateway.AttachmentError{Reason: "attachment_download_failed"}
}

type limitedFileBuffer struct{ data []byte }

func (b *limitedFileBuffer) Write(p []byte) (int, error) {
	remaining := int(gateway.MaxAttachmentBytes) + 1 - len(b.data)
	n := min(len(p), remaining)
	b.data = append(b.data, p[:n]...)
	if int64(len(b.data)) > gateway.MaxAttachmentBytes {
		return n, errFileTooLarge
	}
	return n, nil
}
