package slack

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// Connect rejects invalid credentials immediately. A transient preflight
// failure is retried by this source, independently of other integrations.
func Connect(ctx context.Context, tokens config.SlackTokens, route gateway.Route, logger *slog.Logger) (*Source, *Sender, error) {
	httpClient := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := sdk.New(tokens.Bot, sdk.OptionAppLevelToken(tokens.App), sdk.OptionDebug(false),
		sdk.OptionHTTPClient(httpClient))
	if logger == nil {
		logger = slog.Default()
	}
	fileHTTPClient := *httpClient
	fileHTTPClient.Timeout = fileDownloadTimeout
	files := sdk.New(tokens.Bot, sdk.OptionDebug(false), sdk.OptionHTTPClient(&fileHTTPClient))
	source := &Source{session: sdkSession{socketmode.New(client, socketmode.OptionDebug(false))}, route: route, log: logger, files: files, views: client}
	if err := source.verifyBot(ctx, client); err != nil {
		return nil, nil, err
	}
	return source, &Sender{api: client, route: route}, nil
}

func (s *Source) verifyBot(ctx context.Context, client *sdk.Client) error {
	userID, err := preflight(ctx, client, s.route)
	if err == nil {
		s.botUserID = userID
		return nil
	}
	if ctx.Err() != nil || !gateway.IsTransientSlack(err) {
		return err
	}
	s.retryPreflight = func(ctx context.Context) (string, error) {
		var userID string
		failure := err
		for backoff := time.Second; gateway.IsTransientSlack(failure); backoff = min(2*backoff, time.Minute) {
			delay := gateway.SlackRetryDelay(failure, backoff)
			s.log.Warn("slack_preflight_retry", append([]any{"retry_in", delay}, gateway.SlackLogAttrs(failure)...)...)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(delay):
			}
			userID, failure = preflight(ctx, client, s.route)
		}
		return userID, failure
	}
	return nil
}

func preflight(ctx context.Context, api *sdk.Client, route gateway.Route) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	auth, err := api.AuthTestContext(ctx)
	if err != nil {
		return "", operationFailure(err, "bot", "preflight", nil)
	}
	if route.AppID == "" || route.Resolver == nil || route.WorkspaceID == "" || auth.TeamID != route.WorkspaceID || auth.UserID == "" || auth.BotID == "" {
		return "", fmt.Errorf("Slack bot identity or workspace does not match configuration")
	}
	return auth.UserID, nil
}
