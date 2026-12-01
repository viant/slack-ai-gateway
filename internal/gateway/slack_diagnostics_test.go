package gateway_test

import (
	"context"
	"errors"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackAuthenticationDiagnosticsSurviveOutboundWorkflows(t *testing.T) {
	for _, flow := range []string{"status_metadata", "status_send", "delivery_metadata"} {
		t.Run(flow, func(t *testing.T) {
			s, _ := database(t)
			accept(t, s, storetest.Message("diagnostic", "one", "alice"))
			failure := gateway.NewSlackFailure("bot", "metadata", gateway.ErrSlackAuth)
			failure.Code, failure.Category, failure.HTTPStatus = "token_revoked", "slack_api_error", 200
			var err error
			phase := "metadata"
			if flow == "delivery_metadata" {
				work(t, gateway.Worker{Store: s, Policy: policy(), Clients: &fakeAgently{}, AgentID: "steward"})
				p := multiPolicy(t, []string{"C"}, nil, nil, &multiDirectory{channelErr: failure})
				w := gateway.DeliveryWorker{Store: s, Sender: &fakeSlack{}, Policy: p}
				_, err = w.Step(context.Background())
			} else {
				sender := &statusSlack{}
				p := gateway.DeliveryPolicy(statusPolicyFunc(func(context.Context, gateway.DeliveryContext, bool) error { return failure }))
				if flow == "status_send" {
					phase = "update_message"
					p = policy()
					sender.fail = func(int) error {
						return &gateway.SendError{Kind: gateway.SendCredentials, TokenType: "bot", Phase: phase, Code: "token_revoked", Category: "slack_api_error", HTTPStatus: 200}
					}
				}
				w := &gateway.StatusWorker{Store: s, Sender: sender, Policy: p}
				_, err = w.Step(context.Background(), "urgent")
			}
			var diagnostic *gateway.SlackFailure
			if !errors.Is(err, gateway.ErrSlackAuth) || !errors.As(err, &diagnostic) || diagnostic.TokenType != "bot" || diagnostic.Phase != phase || diagnostic.Code != "token_revoked" || diagnostic.HTTPStatus != 200 {
				t.Fatalf("outbound workflow flattened safe Slack diagnostics: %#v", err)
			}
		})
	}
}
