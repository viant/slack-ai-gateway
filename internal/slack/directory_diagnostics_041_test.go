package slack

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestDirectoryDiagnostics041RetainKnownOperationAndFailureContext(t *testing.T) {
	for _, method := range []string{"conversations.info", "users.info"} {
		t.Run(method, func(t *testing.T) {
			for _, tc := range []struct {
				name, body, code, category, stage, origin string
				status                                    int
				cause                                     error
			}{
				{"denied", `{"ok":false,"error":"channel_not_found"}`, "channel_not_found", "slack_api_error", "response", "slack_api", http.StatusOK, gateway.ErrDenied},
				{"auth", `{"ok":false,"error":"invalid_auth"}`, "invalid_auth", "slack_api_error", "response", "slack_api", http.StatusOK, gateway.ErrSlackAuth},
				{"unavailable", `{"ok":false,"error":"unknown_future_error"}`, "unknown_future_error", "slack_api_error", "response", "slack_api", http.StatusOK, gateway.ErrMetadataUnavailable},
				{"json", `private-response-marker`, "", "invalid_json", "decode", "transport", http.StatusOK, gateway.ErrMetadataUnavailable},
				{"http_auth", `private-response-marker`, "", "http_error", "response", "transport", http.StatusForbidden, gateway.ErrSlackAuth},
				{"http_unavailable", `private-response-marker`, "", "http_error", "response", "transport", http.StatusServiceUnavailable, gateway.ErrMetadataUnavailable},
			} {
				t.Run(tc.name, func(t *testing.T) {
					d := testDirectory(t, func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path != "/"+method {
							t.Errorf("wrong native method: %q", r.URL.Path)
						}
						w.WriteHeader(tc.status)
						_, _ = w.Write([]byte(tc.body))
					})
					err := directoryError041(d, method)
					var failure *gateway.SlackFailure
					if !errors.Is(err, tc.cause) || !errors.As(err, &failure) {
						t.Fatalf("classification changed: %#v", err)
					}
					if failure.TokenType != "bot" || failure.Phase != "metadata" || failure.Operation != method || failure.Stage != tc.stage || failure.ErrorOrigin != tc.origin || failure.Category != tc.category || failure.Code != tc.code || failure.HTTPStatus != tc.status {
						t.Fatalf("lost actual metadata context: %#v", failure)
					}
					if failure.Diagnostics != nil || strings.Contains(failure.Error(), "private-response-marker") {
						t.Fatalf("unexpected body projection: %#v", failure)
					}
				})
			}
		})
	}
}

func TestDirectoryDiagnostics041RetainKnownOperationForTransportFailure(t *testing.T) {
	for _, method := range []string{"conversations.info", "users.info"} {
		t.Run(method, func(t *testing.T) {
			d := NewDirectory("xoxb-private-token", "T")
			d.client = &http.Client{Transport: diagnosticsTransport034(func(*http.Request) (*http.Response, error) {
				return nil, &net.DNSError{Err: "private-cause", Name: "private-host", IsNotFound: true}
			})}
			err := directoryError041(d, method)
			var failure *gateway.SlackFailure
			if !errors.Is(err, gateway.ErrMetadataUnavailable) || !errors.As(err, &failure) || failure.Operation != method || failure.Stage != "call" || failure.ErrorOrigin != "transport" || failure.Category != "network_error" || failure.HTTPStatus != 0 {
				t.Fatalf("lost actual metadata context: %#v", err)
			}
			if failure.Diagnostics == nil || failure.Diagnostics.Transport == nil || failure.Diagnostics.Transport.Type != "dns" || failure.Diagnostics.Transport.Operation != "Get" {
				t.Fatalf("lost sanitized native transport type: %#v", failure.Diagnostics)
			}
			if strings.Contains(gateway.DeliveryDiagnosticsJSON(*failure.Diagnostics), "private-") {
				t.Fatal("transport retained raw host, cause, or token")
			}
		})
	}
}

func directoryError041(d *Directory, method string) error {
	if method == "conversations.info" {
		_, err := d.Channel(context.Background(), "T", "C", false)
		return err
	}
	_, err := d.User(context.Background(), "T", "alice")
	return err
}
