package agently

import (
	"context"
	"net/url"
	"strings"

	"github.com/viant/agently-core/sdk"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var _ gateway.FileUploader = (*Client)(nil)

// UploadFile admits bytes through Core's authenticated file service. It never
// invokes an agent or retries the upload after an uncertain response.
func (c *Client) UploadFile(ctx context.Context, conversationID string, file gateway.FileContent) (gateway.FileReference, error) {
	if !validID(conversationID) {
		return gateway.FileReference{}, gateway.ErrBackendProtocol
	}
	// Reuse the same subject, agent and conversation ownership preflight as Query.
	if _, err := c.conversationThread(ctx, conversationID); err != nil {
		return gateway.FileReference{}, err
	}
	client, err := sdk.NewHTTP(c.factory.base, sdk.WithHTTPClient(c.httpClient(false)), sdk.WithTokenProvider(c.token))
	if err != nil {
		return gateway.FileReference{}, gateway.ErrBackendProtocol
	}
	out, err := client.UploadFile(ctx, &sdk.UploadFileInput{
		ConversationID: conversationID, Name: file.Name, ContentType: file.MIMEType, Data: file.Data,
	})
	if err != nil {
		return gateway.FileReference{}, observationError(err)
	}
	if out == nil || !validID(out.ID) || strings.TrimSpace(out.URI) == "" || strings.ContainsAny(out.URI, "\r\n\t ") || out.Size < 0 {
		return gateway.FileReference{}, gateway.ErrBackendProtocol
	}
	if _, err := url.Parse(out.URI); err != nil {
		return gateway.FileReference{}, gateway.ErrBackendProtocol
	}
	name, mimeType := out.Name, out.MimeType
	if strings.TrimSpace(name) == "" {
		name = file.Name
	}
	if strings.TrimSpace(mimeType) == "" {
		mimeType = file.MIMEType
	}
	return gateway.FileReference{ID: out.ID, URI: out.URI, Name: name, MIMEType: mimeType, SizeBytes: out.Size}, nil
}
