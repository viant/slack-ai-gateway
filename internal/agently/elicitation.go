package agently

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/viant/agently-core/sdk"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var _ gateway.ElicitationClient = (*Client)(nil)

func (c *Client) elicitationClient(ctx context.Context, conversationID string) (*sdk.HTTPClient, error) {
	if !validID(conversationID) {
		return nil, gateway.ErrBackendProtocol
	}
	if _, err := c.conversationThread(ctx, conversationID); err != nil {
		return nil, err
	}
	client, err := sdk.NewHTTP(c.factory.base, sdk.WithHTTPClient(c.httpClient(false)), sdk.WithTokenProvider(c.token))
	if err != nil {
		return nil, gateway.ErrBackendProtocol
	}
	return client, nil
}

// ListPendingElicitations uses the native pending projection after the same
// identity and conversation ownership preflight as Query and file uploads.
func (c *Client) ListPendingElicitations(ctx context.Context, conversationID string) ([]gateway.Elicitation, error) {
	client, err := c.elicitationClient(ctx, conversationID)
	if err != nil {
		return nil, err
	}
	rows, err := client.ListPendingElicitations(ctx, &sdk.ListPendingElicitationsInput{ConversationID: conversationID})
	if err != nil {
		return nil, observationError(err)
	}
	var result []gateway.Elicitation
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if row == nil || row.Status != string(sdk.ElicitationStatusPending) {
			continue
		}
		if row.ConversationID != conversationID || strings.TrimSpace(row.ElicitationID) == "" || seen[row.ElicitationID] {
			return nil, gateway.ErrBackendProtocol
		}
		seen[row.ElicitationID] = true
		native := sdk.ElicitationState{ElicitationID: row.ElicitationID, Status: sdk.ElicitationStatus(row.Status), Message: row.Content}
		if row.Elicitation != nil {
			raw, err := json.Marshal(row.Elicitation)
			if err != nil || json.Unmarshal(raw, &native) != nil || native.ElicitationID != row.ElicitationID {
				return nil, gateway.ErrBackendProtocol
			}
		}
		result = append(result, projectElicitation(&native, c.factory.ConversationURL(conversationID)))
	}
	return result, nil
}

// ResolveElicitation submits one already-persisted answer. The native receipt
// owns identical-answer replay and conflicts; this adapter never retries POST.
func (c *Client) ResolveElicitation(ctx context.Context, conversationID, elicitationID string, response json.RawMessage) error {
	if strings.TrimSpace(elicitationID) == "" {
		return gateway.ErrBackendProtocol
	}
	var payload map[string]interface{}
	decoder := json.NewDecoder(bytes.NewReader(response))
	decoder.UseNumber()
	if !json.Valid(response) || decoder.Decode(&payload) != nil || payload == nil {
		return gateway.ErrElicitationInvalid
	}
	client, err := c.elicitationClient(ctx, conversationID)
	if err != nil {
		return err
	}
	err = client.ResolveElicitation(ctx, &sdk.ResolveElicitationInput{
		ConversationID: conversationID, ElicitationID: elicitationID, Action: "accept", Payload: payload,
	})
	var api *APIError
	if errors.As(err, &api) {
		switch api.Status {
		case http.StatusNotFound, http.StatusConflict:
			return gateway.ErrElicitationResolved
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			return gateway.ErrElicitationInvalid
		}
	}
	if err != nil {
		return observationError(err)
	}
	return nil
}

func projectElicitation(native *sdk.ElicitationState, conversationURL string) gateway.Elicitation {
	result := gateway.Elicitation{ID: native.ElicitationID, Status: string(native.Status), Message: native.Message,
		Schema: append(json.RawMessage(nil), native.RequestedSchema...), Mode: native.Mode, URL: native.URL,
		ConversationURL: conversationURL}
	// Core owns expiry. A missing or unrecognized display deadline must not
	// prevent opening its full form or introduce a separate gateway deadline.
	if deadline, err := time.Parse(time.RFC3339Nano, native.Deadline); err == nil {
		result.Deadline = &deadline
	}
	return result
}
