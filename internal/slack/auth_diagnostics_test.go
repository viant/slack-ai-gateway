package slack

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestNativeSlackAuthenticationDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		status     int
	}{
		{"rejected", "token_revoked", http.StatusOK},
		{"http", "", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/auth.test" || r.FormValue("token") != "xoxb-private-token-marker" {
					t.Error("preflight changed its native method or token role")
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"ok":false,"error":%q,"needed":"chat:write","provided":"files:read","private":"private-payload-marker"}`, tc.code)
			}))
			defer server.Close()
			_, err := preflight(context.Background(), sdk.New("xoxb-private-token-marker", sdk.OptionAPIURL(server.URL+"/")), testRoute)
			assertAuthDiagnostic(t, err, "bot", "preflight", tc.code)
			if tc.status == http.StatusOK {
				var diagnostic *gateway.SlackFailure
				if !errors.As(err, &diagnostic) || diagnostic.Diagnostics == nil || diagnostic.Diagnostics.Needed != "chat:write" || diagnostic.Diagnostics.Provided != "files:read" {
					t.Fatal("preflight lost selected native scope diagnostics")
				}
			}
			if calls.Load() != 1 {
				t.Fatal("diagnostics added a preflight request")
			}
		})
	}
}

func TestNativeSocketAuthenticationDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		status     int
	}{
		{"revoked", "token_revoked", http.StatusOK},
		{"http_404_empty_invalid_auth_event", "", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/apps.connections.open" || r.Header.Get("Authorization") != "Bearer xapp-private-token-marker" {
					t.Error("socket opening changed its native method or token role")
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"ok":false,"error":%q,"private":"private-payload-marker"}`, tc.code)
			}))
			defer server.Close()
			api := sdk.New("xoxb-private-token-marker", sdk.OptionAppLevelToken("xapp-private-token-marker"), sdk.OptionAPIURL(server.URL+"/"))
			source := &Source{session: sdkSession{socketmode.New(api)}, route: testRoute, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := source.Run(ctx, nil, func() { t.Error("invalid socket became ready") })
			assertAuthDiagnostic(t, err, "app", "socket_connect", tc.code)
			if tc.status == http.StatusNotFound {
				var diagnostic *gateway.SlackFailure
				if !errors.As(err, &diagnostic) || diagnostic.HTTPStatus != http.StatusNotFound {
					t.Fatal("lost native HTTP status from joined socket completion")
				}
			}
			if calls.Load() != 1 {
				t.Fatal("diagnostics changed native fatal authentication handling")
			}
		})
	}
}

func TestEmptySocketInvalidAuthEventDoesNotInventCode(t *testing.T) {
	session := &fakeSession{stream: make(chan socketmode.Event, 1)}
	session.stream <- socketmode.Event{Type: socketmode.EventTypeInvalidAuth}
	source := &Source{session: session, route: testRoute, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := source.Run(context.Background(), nil, func() { t.Error("invalid socket became ready") })
	assertAuthDiagnostic(t, err, "app", "socket_connect", "")
	var diagnostic *gateway.SlackFailure
	if !errors.As(err, &diagnostic) || diagnostic.HTTPStatus != 0 {
		t.Fatal("empty SDK event acquired an invented HTTP status")
	}
}

func TestMetadataAuthenticationDiagnosticsKeepSentinel(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusOK, "invalid_auth"}, {http.StatusForbidden, ""},
	} {
		directory := testDirectory(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			fmt.Fprintf(w, `{"ok":false,"error":%q,"private":"private-payload-marker"}`, tc.code)
		})
		_, err := directory.Channel(context.Background(), "T", "C", false)
		assertAuthDiagnostic(t, err, "bot", "metadata", tc.code)
		if !errors.Is(err, gateway.ErrSlackAuth) {
			t.Fatal("metadata diagnostics changed authorization classification")
		}
		var diagnostic *gateway.SlackFailure
		if !errors.As(err, &diagnostic) || diagnostic.HTTPStatus != tc.status {
			t.Fatal("lost actual metadata HTTP status")
		}
	}
}

func assertAuthDiagnostic(t *testing.T, err error, role, phase, code string) {
	t.Helper()
	var diagnostic *gateway.SlackFailure
	if !errors.As(err, &diagnostic) || diagnostic.TokenType != role || diagnostic.Phase != phase || diagnostic.Code != code {
		t.Fatalf("unexpected safe Slack diagnostics: %#v", err)
	}
	output := fmt.Sprintf("%v %#v %v", err, err, gateway.SlackLogAttrs(err))
	if strings.Contains(output, "private-") || strings.Contains(output, "xoxb-") || strings.Contains(output, "xapp-") || strings.Contains(output, "https://") {
		t.Fatal("Slack diagnostics retained secret or raw payload")
	}
}
