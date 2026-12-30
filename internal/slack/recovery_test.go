package slack

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestSlackReadRetryClassification(t *testing.T) {
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{operationFailure(context.DeadlineExceeded, "bot", "metadata", gateway.ErrMetadataUnavailable), true},
		{operationFailure(context.Canceled, "bot", "metadata", gateway.ErrMetadataUnavailable), true},
		{operationFailure(io.ErrUnexpectedEOF, "bot", "preflight", nil), true},
		{metadataFailure("users.info", gateway.ErrMetadataUnavailable, "http_error", "", 408), true},
		{metadataFailure("users.info", gateway.ErrMetadataUnavailable, "http_error", "", 502), true},
		{metadataResponseError("users.info", nil, "internal_error"), true},
		{metadataResponseError("users.info", nil, "service_unavailable"), true},
		{metadataResponseError("users.info", nil, "user_not_found"), false},
		{metadataResponseError("users.info", nil, "missing_scope"), false},
		{metadataResponseError("users.info", nil, "invalid_auth"), false},
		{metadataResponseError("users.info", nil, "unknown_future_error"), false},
		{operationFailure(context.DeadlineExceeded, "bot", "send_message", nil), false},
		{gateway.ErrMetadataUnavailable, false},
		{context.DeadlineExceeded, false},
	} {
		if got := gateway.IsTransientSlack(tc.err); got != tc.retry {
			t.Errorf("retry=%t for %#v", got, tc.err)
		}
	}
}

func TestDirectoryRespectsMethodRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		d := NewDirectory("synthetic", "T")
		d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"120"}}, Body: http.NoBody}, nil
			}
			body := `{"ok":true,"channel":{"id":"D2","is_im":true,"user":"alice"}}`
			if r.URL.Path == "/api/users.info" {
				body = `{"ok":true,"user":{"id":"alice","team_id":"T","deleted":false,"is_bot":false,"is_restricted":false,"is_ultra_restricted":false}}`
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		ctx := t.Context()
		_, err := d.Channel(ctx, "T", "D1", true)
		if !gateway.IsTransientSlack(err) || gateway.SlackRetryDelay(err, time.Second) != 2*time.Minute {
			t.Fatalf("lost initial Retry-After: %v", err)
		}
		time.Sleep(time.Minute)
		_, err = d.Channel(ctx, "T", "D2", true)
		if !gateway.IsTransientSlack(err) || gateway.SlackRetryDelay(err, time.Second) != time.Minute || calls != 1 {
			t.Fatalf("cooldown did not cover the second channel: %v, calls=%d", err, calls)
		}
		if _, err := d.User(ctx, "T", "alice"); err != nil {
			t.Fatalf("independent directory method blocked: %v", err)
		}
		time.Sleep(time.Minute)
		if _, err := d.Channel(ctx, "T", "D2", true); err != nil || calls != 3 {
			t.Fatalf("directory did not resume: %v, calls=%d", err, calls)
		}
	})
}

func TestPreflightRetriesBeforeSocketReadiness(t *testing.T) {
	for _, outcome := range []string{"ready", "revoked", "shutdown"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				calls := 0
				client := sdk.New("synthetic", sdk.OptionHTTPClient(&http.Client{Transport: diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
					calls++
					switch calls {
					case 1:
						return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"45"}}, Body: http.NoBody}, nil
					case 2:
						return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
					}
					body := `{"ok":true,"team_id":"T","user_id":"UBOT","bot_id":"B"}`
					if outcome == "revoked" {
						body = `{"ok":false,"error":"token_revoked"}`
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				})}))
				events := make(chan socketmode.Event, 1)
				events <- socketmode.Event{Type: socketmode.EventTypeHello, Request: &socketmode.Request{ConnectionInfo: socketmode.ConnectionInfo{AppID: "A"}}}
				source := &Source{session: &fakeSession{stream: events}, route: testRoute, log: quietLog()}
				if err := source.verifyBot(ctx, client); err != nil || calls != 1 || source.botUserID != "" {
					t.Fatalf("initial failure was not deferred to this source: %v", err)
				}
				if outcome == "shutdown" {
					time.AfterFunc(time.Second, cancel)
				}
				ready := false
				err := source.Run(ctx, nil, func() {
					ready = true
					cancel()
				})
				if outcome == "shutdown" {
					if err != nil || ready || calls != 1 || time.Since(start) != time.Second {
						t.Fatalf("shutdown while waiting: err=%v ready=%t calls=%d", err, ready, calls)
					}
					return
				}
				if calls != 3 || time.Since(start) != 47*time.Second {
					t.Fatalf("wrong retry timing: calls=%d elapsed=%v", calls, time.Since(start))
				}
				if outcome == "revoked" {
					var failure *gateway.SlackFailure
					if !errors.As(err, &failure) || failure.Code != "token_revoked" || ready {
						t.Fatalf("permanent failure bypassed preflight: %v", err)
					}
				} else if err != nil || !ready || source.botUserID != "UBOT" {
					t.Fatalf("verified bot did not resume: %v", err)
				}
			})
		})
	}
}
