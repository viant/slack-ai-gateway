package slack

import (
	"context"
	"errors"
	"net"
	"net/url"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// Only the caller's known operation identifies a method. Generic metadata and
// download failures can belong to several methods and must not guess from URLs.
func slackOperation(phase string) string {
	switch phase {
	case "send_message":
		return "chat.postMessage"
	case "update_message":
		return "chat.update"
	case "set_session_status":
		return "agents.sessions.setStatus"
	case "preflight":
		return "auth.test"
	}
	return ""
}

func localSendValidation(phase, code string) *gateway.SendError {
	return &gateway.SendError{TokenType: "bot", Phase: phase, Operation: slackOperation(phase),
		Kind: gateway.SendRejected, Code: code, Category: "local_validation", Stage: "validation", ErrorOrigin: "local", NotSent: true}
}

func unsentContextError(err error, phase string) *gateway.SendError {
	result := classifyOperationError(err, "bot", phase)
	result.NotSent, result.Stage, result.ErrorOrigin = true, "context", "local"
	return result
}

func receiptSendError(phase, category, expectedChannel, expectedThread, expectedMessage, channel, ts string) *gateway.SendError {
	return &gateway.SendError{TokenType: "bot", Phase: phase, Operation: slackOperation(phase),
		Kind: gateway.SendUnknown, Category: category, Stage: "receipt", ErrorOrigin: "local",
		Diagnostics: gateway.SafeDeliveryDiagnostics(&gateway.DeliveryDiagnostics{
			Receipt: &gateway.DeliveryReceiptDiagnostics{ExpectedChannelID: expectedChannel, ExpectedThreadTS: expectedThread,
				ExpectedMessageTS: expectedMessage, ChannelID: channel, MessageTS: ts},
		})}
}

func slackResponseDiagnostics(response sdk.SlackErrorResponse) *gateway.DeliveryDiagnostics {
	result := &gateway.DeliveryDiagnostics{
		Messages: response.ResponseMetadata.Messages, Warnings: response.ResponseMetadata.Warnings,
		Needed: response.Needed, Provided: response.Provided, ErrorMessages: response.ErrorMessages,
	}
	for _, native := range response.Errors {
		if e := native.AppsManifestCreateResponseError; e != nil {
			result.Errors = append(result.Errors, gateway.DeliveryDiagnosticError{Code: e.Code, Message: e.Message, Pointer: e.Pointer, RelatedComponent: e.RelatedComponent})
		}
		if e := native.ConversationsInviteResponseError; e != nil {
			ok := e.Ok
			result.Errors = append(result.Errors, gateway.DeliveryDiagnosticError{Error: e.Error, User: e.User, OK: &ok})
		}
		if native.Message != nil {
			result.Errors = append(result.Errors, gateway.DeliveryDiagnosticError{Message: *native.Message})
		}
	}
	return result
}

// Read only structural properties: never copy addresses, names, URL, Err or the
// error chain. The shared gateway sanitizer owns redaction and size limits.
func nativeTransportDiagnostics(err error, fallback string) *gateway.DeliveryTransportDiagnostics {
	result := &gateway.DeliveryTransportDiagnostics{Type: fallback}
	var network net.Error
	if errors.As(err, &network) {
		result.Timeout, result.Temporary = network.Timeout(), network.Temporary()
	}
	var urlError *url.Error
	if errors.As(err, &urlError) {
		result.Type, result.Operation = "url", urlError.Op
	}
	var operation *net.OpError
	if errors.As(err, &operation) {
		result.Type, result.Operation, result.Network = "net_op", operation.Op, operation.Net
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		result.Type = "dns"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		result.Timeout = true
	}
	return result
}
