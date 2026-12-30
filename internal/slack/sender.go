package slack

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type postAPI interface {
	PostMessageContext(context.Context, string, ...sdk.MsgOption) (string, string, error)
}

type updateAPI interface {
	UpdateMessageContext(context.Context, string, string, ...sdk.MsgOption) (string, string, string, error)
}

type Sender struct {
	api   postAPI
	route gateway.Route
}

var _ gateway.StatusSender = (*Sender)(nil)

type sessionAPI interface {
	SetAgentSessionStatusContext(context.Context, sdk.AgentSessionSetStatusParameters) (*sdk.AgentSessionSetStatusResponse, error)
}

func (s *Sender) SendStatus(ctx context.Context, status gateway.GatewayJobProgress, text string) (gateway.StatusReceipt, error) {
	if status.Target != gateway.StatusTargetAgentSession {
		ts, err := s.sendMessageStatus(ctx, status, text)
		return gateway.StatusReceipt{SlackTS: ts}, err
	}
	if !s.route.Allows(gateway.Message{AppID: s.route.AppID, ThreadKey: status.ThreadKey, Surface: status.Surface}) || status.RootTS == "" {
		return gateway.StatusReceipt{}, localSendValidation("set_session_status", "invalid_destination")
	}
	api, ok := s.api.(sessionAPI)
	if !ok {
		return gateway.StatusReceipt{}, localSendValidation("set_session_status", "operation_unavailable")
	}
	if err := ctx.Err(); err != nil {
		return gateway.StatusReceipt{}, unsentContextError(err, "set_session_status")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	response, err := api.SetAgentSessionStatusContext(ctx, sdk.AgentSessionSetStatusParameters{Status: status.SessionState, ChannelID: status.ChannelID, ThreadTS: status.RootTS, InitiatorUserID: status.InitiatorUserID})
	if err != nil {
		return gateway.StatusReceipt{}, classifyOperationError(err, "bot", "set_session_status")
	}
	if response == nil {
		return gateway.StatusReceipt{}, &gateway.SendError{Kind: gateway.SendUnknown, Category: "unknown"}
	}
	warning := ""
	for _, w := range response.ResponseMetadata.Warnings {
		if w == "missing_agent_session_stopped_event_subscription" {
			warning = w
		}
	}
	return gateway.StatusReceipt{Acknowledged: true, AgentStatus: response.AgentStatus, SessionStatus: response.Status, Warning: warning}, nil
}

func (s *Sender) sendMessageStatus(ctx context.Context, status gateway.GatewayJobProgress, text string) (string, error) {
	if status.SlackTS == "" {
		return s.Send(ctx, gateway.SlackOutgoingMessage{ThreadKey: status.ThreadKey, Surface: status.Surface, Text: text, Format: gateway.ReplyPlain})
	}
	if !s.route.Allows(gateway.Message{AppID: s.route.AppID, ThreadKey: status.ThreadKey, Surface: status.Surface}) {
		return "", localSendValidation("update_message", "route_denied")
	}
	if status.RootTS == "" {
		return "", localSendValidation("update_message", "missing_thread_ts")
	}
	if text == "" {
		return "", localSendValidation("update_message", "empty_text")
	}
	api, ok := s.api.(updateAPI)
	if !ok {
		return "", localSendValidation("update_message", "operation_unavailable")
	}
	if err := ctx.Err(); err != nil {
		return "", unsentContextError(err, "update_message")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	channel, ts, _, err := api.UpdateMessageContext(ctx, status.ChannelID, status.SlackTS,
		sdk.MsgOptionText(text, false), sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false),
		sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl())
	if err != nil {
		return "", classifyOperationError(err, "bot", "update_message")
	}
	if channel != status.ChannelID {
		return "", receiptSendError("update_message", "destination_mismatch", status.ChannelID, status.RootTS, status.SlackTS, channel, ts)
	}
	if ts == "" {
		return "", receiptSendError("update_message", "missing_message_id", status.ChannelID, status.RootTS, status.SlackTS, channel, ts)
	}
	if ts != status.SlackTS {
		return "", receiptSendError("update_message", "destination_mismatch", status.ChannelID, status.RootTS, status.SlackTS, channel, ts)
	}
	return ts, nil
}

func (s *Sender) Send(ctx context.Context, d gateway.SlackOutgoingMessage) (string, error) {
	if !s.route.Allows(gateway.Message{AppID: s.route.AppID, ThreadKey: d.ThreadKey, Surface: d.Surface}) {
		return "", localSendValidation("send_message", "route_denied")
	}
	if d.RootTS == "" {
		return "", localSendValidation("send_message", "missing_thread_ts")
	}
	if d.Text == "" {
		return "", localSendValidation("send_message", "empty_text")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	options := []sdk.MsgOption{sdk.MsgOptionTS(d.RootTS), sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl()}
	switch d.Format {
	case gateway.ReplyMarkdown:
		// The block carries unchanged standard Markdown. Escaped text remains useful
		// in notifications/screen readers, without expanding Slack mentions.
		// Reuse the plain renderer so entities stay intact. Slack truncates text
		// above 40,000 characters; the complete answer stays in the Markdown block.
		plain := gateway.RenderText(d.Text)
		var fallback strings.Builder
		for _, part := range plain[:min(len(plain), 10)] {
			fallback.WriteString(part.Text)
		}
		options = append(options, sdk.MsgOptionText(fallback.String(), false), sdk.MsgOptionBlocks(sdk.NewMarkdownBlock("", d.Text)))
	case gateway.ReplyPlain:
		if gateway.ResponseDelivery(d.Kind) {
			// Bare text can be silently truncated after Slack expands emoji to
			// colon aliases. Native plain_text sections preserve literal Unicode.
			// Omit top-level text so Slack builds complete accessibility text.
			var blocks []sdk.Block
			for _, part := range gateway.SplitRenderedText(d.Text, 3000) {
				blocks = append(blocks, sdk.NewSectionBlock(sdk.NewTextBlockObject(sdk.PlainTextType, part.Text, false, false), nil, nil))
			}
			options = append(options, sdk.MsgOptionBlocks(blocks...))
		} else {
			options = append(options, sdk.MsgOptionText(d.Text, false))
		}
	default:
		return "", localSendValidation("send_message", "unsupported_format")
	}
	if len(d.Blocks) != 0 {
		var blocks sdk.Blocks
		if d.Kind != gateway.DeliveryElicitationNotice || d.Format != gateway.ReplyPlain ||
			json.Unmarshal([]byte(d.Blocks), &blocks) != nil || len(blocks.BlockSet) == 0 || len(blocks.BlockSet) > 50 {
			return "", localSendValidation("send_message", "invalid_blocks")
		}
		options = append(options, sdk.MsgOptionBlocks(blocks.BlockSet...))
	}
	if err := ctx.Err(); err != nil {
		return "", unsentContextError(err, "send_message")
	}
	channel, ts, err := s.api.PostMessageContext(ctx, d.ChannelID, options...)
	if err != nil {
		return "", classifyOperationError(err, "bot", "send_message")
	}
	if channel != d.ChannelID {
		return "", receiptSendError("send_message", "destination_mismatch", d.ChannelID, d.RootTS, "", channel, ts)
	}
	if ts == "" {
		return "", receiptSendError("send_message", "missing_message_id", d.ChannelID, d.RootTS, "", channel, ts)
	}
	return ts, nil
}

func classifyOperationError(err error, tokenType, phase string) *gateway.SendError {
	classified := classifySendError(err)
	classified.TokenType, classified.Phase = tokenType, phase
	classified.Operation = slackOperation(phase)
	return classified
}

func operationFailure(err error, tokenType, phase string, cause error) *gateway.SlackFailure {
	classified := classifyOperationError(err, tokenType, phase)
	diagnostic := gateway.NewSlackFailure(tokenType, phase, cause)
	diagnostic.Code, diagnostic.Category, diagnostic.HTTPStatus = classified.Code, classified.Category, classified.HTTPStatus
	diagnostic.RetryAfter = classified.RetryAfter
	diagnostic.Operation, diagnostic.Stage, diagnostic.ErrorOrigin = classified.Operation, classified.Stage, classified.ErrorOrigin
	diagnostic.Diagnostics = gateway.SafeDeliveryDiagnostics(classified.Diagnostics)
	return diagnostic
}

func classifySendError(err error) *gateway.SendError {
	classified := &gateway.SendError{Kind: gateway.SendUnknown, Category: "unknown", Stage: "call"}
	defer func() { classified.Diagnostics = gateway.SafeDeliveryDiagnostics(classified.Diagnostics) }()
	var limit *sdk.RateLimitedError
	if errors.As(err, &limit) {
		classified.Stage, classified.ErrorOrigin = "response", "transport"
		classified.HTTPStatus = 429
		classified.Category = "invalid_retry_after"
		if limit.RetryAfter > 0 {
			classified.Kind = gateway.SendRateLimited
			classified.Category = "rate_limited"
			classified.RetryAfter = limit.RetryAfter
		} else {
			// The SDK exposes the parsed duration here, not the original header.
			classified.Diagnostics = &gateway.DeliveryDiagnostics{RetryAfter: &gateway.DeliveryRetryDiagnostics{Value: limit.RetryAfter.String(), Function: "time.Duration"}}
		}
		return classified
	}
	var response sdk.SlackErrorResponse
	if errors.As(err, &response) {
		classified.Stage, classified.ErrorOrigin = "response", "slack_api"
		classified.Category = "slack_api_error"
		classified.Code = safeSlackErrorCode(response.Err)
		classified.Diagnostics = slackResponseDiagnostics(response)
		switch response.Err {
		case "invalid_auth", "not_authed", "token_revoked", "account_inactive", "token_expired":
			classified.Kind = gateway.SendCredentials
		case "channel_not_found", "not_in_channel", "is_archived", "missing_scope", "no_permission", "restricted_action", "ekm_access_denied", "msg_too_long", "msg_blocks_too_long", "no_text", "invalid_arguments", "invalid_blocks", "invalid_blocks_format", "message_not_found", "cant_update_message", "edit_window_closed", "feature_disabled":
			classified.Kind = gateway.SendRejected
		}
		return classified
	}
	var status sdk.StatusCodeError
	if errors.As(err, &status) {
		classified.Stage, classified.ErrorOrigin = "response", "transport"
		classified.Category = "http_error"
		classified.HTTPStatus = status.Code
		return classified
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		classified.Category = "timeout"
		classified.ErrorOrigin = "transport"
		classified.Diagnostics = &gateway.DeliveryDiagnostics{Transport: nativeTransportDiagnostics(err, "context_deadline")}
	case errors.Is(err, context.Canceled):
		classified.Category = "canceled"
		classified.ErrorOrigin = "transport"
		classified.Diagnostics = &gateway.DeliveryDiagnostics{Transport: nativeTransportDiagnostics(err, "context_canceled")}
	default:
		var network net.Error
		var syntax *json.SyntaxError
		var unmarshal *json.UnmarshalTypeError
		var number *strconv.NumError
		switch {
		case errors.As(err, &network):
			classified.ErrorOrigin = "transport"
			classified.Diagnostics = &gateway.DeliveryDiagnostics{Transport: nativeTransportDiagnostics(err, "network")}
			classified.Category = "network_error"
			if network.Timeout() {
				classified.Category = "timeout"
			}
		case errors.As(err, &syntax):
			classified.Category = "invalid_json"
			classified.Stage, classified.ErrorOrigin = "decode", "transport"
			classified.Diagnostics = &gateway.DeliveryDiagnostics{JSON: &gateway.DeliveryJSONDiagnostics{Type: "syntax_error", Offset: syntax.Offset}}
		case errors.As(err, &unmarshal):
			classified.Category = "invalid_json"
			classified.Stage, classified.ErrorOrigin = "decode", "transport"
			detail := &gateway.DeliveryJSONDiagnostics{Offset: unmarshal.Offset, Struct: unmarshal.Struct, Field: unmarshal.Field, Value: unmarshal.Value}
			if unmarshal.Type != nil {
				detail.Type = unmarshal.Type.String()
			}
			classified.Diagnostics = &gateway.DeliveryDiagnostics{JSON: detail}
		case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
			classified.Category = "invalid_json"
			classified.Stage, classified.ErrorOrigin = "decode", "transport"
			kind := "unexpected_eof"
			if errors.Is(err, io.EOF) {
				kind = "eof"
			}
			classified.Diagnostics = &gateway.DeliveryDiagnostics{JSON: &gateway.DeliveryJSONDiagnostics{Type: kind}}
		case errors.As(err, &number):
			// The pinned SDK exposes ParseInt errors from a 429 Retry-After.
			classified.Category = "invalid_retry_after"
			classified.HTTPStatus = 429
			classified.Stage, classified.ErrorOrigin = "decode", "transport"
			classified.Diagnostics = &gateway.DeliveryDiagnostics{RetryAfter: &gateway.DeliveryRetryDiagnostics{Value: number.Num, Function: number.Func}}
		}
	}
	// Diagnostics never change whether an ambiguous write can be retried.
	return classified
}

func safeSlackErrorCode(code string) string {
	if len(code) == 0 || len(code) > 255 {
		return ""
	}
	for i := range code {
		if c := code[i]; c != '_' && (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return ""
		}
	}
	return code
}
