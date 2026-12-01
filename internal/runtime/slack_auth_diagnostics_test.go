package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackAuthenticationDiagnosticsReachIntegrationStopped(t *testing.T) {
	for _, role := range []string{"app", "bot"} {
		t.Run(role, func(t *testing.T) {
			first, firstStore, second, secondStore := setupGroup(t)
			failure := gateway.NewSlackFailure(role, "socket_connect", gateway.ErrSlackAuth)
			failure.Category, failure.Code = "slack_api_error", "token_revoked"
			if role == "app" {
				first.Source = sourceFunc(func(context.Context, gateway.EventSink, func()) error { return failure })
			} else {
				seedReply(t, firstStore, "rejected-token", "first-thread")
				first.Sender = senderFunc(func(context.Context, gateway.SlackOutgoingMessage) (string, error) {
					return "", &gateway.SendError{Kind: gateway.SendCredentials, TokenType: "bot", Phase: "send_message", Code: "token_revoked", Category: "slack_api_error"}
				})
			}
			seedReply(t, secondStore, "healthy-token", "second-thread")
			sent := make(chan struct{}, 1)
			second.Sender = senderFunc(func(context.Context, gateway.SlackOutgoingMessage) (string, error) {
				sent <- struct{}{}
				return "2.000001", nil
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var output bytes.Buffer
			stopped := make(chan struct{}, 1)
			log := slog.New(slog.NewJSONHandler(logWriterFunc(func(p []byte) (int, error) {
				n, err := output.Write(p)
				if bytes.Contains(p, []byte(`"msg":"integration_stopped"`)) {
					stopped <- struct{}{}
				}
				return n, err
			}), nil))
			group := &runner.Group{Store: firstStore.Scope(0), Integrations: []runner.Integration{{ID: "first", Runtime: first}, {ID: "second", Runtime: second}}, Log: log}
			done := make(chan error, 1)
			go func() { done <- group.Run(ctx) }()
			await(t, stopped)
			await(t, sent)
			cancel()
			storetest.Must(t, finished(t, done))
			var record map[string]any
			storetest.Must(t, json.Unmarshal(bytes.TrimSpace(output.Bytes()), &record))
			phase := "socket_connect"
			if role == "bot" {
				phase = "send_message"
			}
			if record["integration_name"] != "first" || record["token_type"] != role || record["phase"] != phase || record["slack_code"] != "token_revoked" {
				t.Fatalf("lost native safe authentication diagnostics: %s", output.String())
			}
			if _, exists := record["http_status"]; exists {
				t.Fatal("invented an HTTP status absent from the adapter")
			}
			if strings.Contains(output.String(), "xoxb-") || strings.Contains(output.String(), "xapp-") {
				t.Fatal("integration stop log exposed a credential")
			}
		})
	}
}
