package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const diagnosticsCanary034 = "private-diagnostic-canary-034"

func TestSenderSafeDiagnostics034(t *testing.T) {
	for _, tc := range []struct {
		name, body, retry, category, code string
		status, diagnosticStatus          int
		kind                              gateway.SendErrorKind
		retryAfter                        time.Duration
	}{
		{name: "server", body: diagnosticsCanary034, status: 503, category: "http_error", diagnosticStatus: 503, kind: gateway.SendUnknown},
		{name: "internal", body: `{"ok":false,"error":"internal_error","response_metadata":{"messages":["` + diagnosticsCanary034 + `"]}}`, status: 200, category: "slack_api_error", code: "internal_error", kind: gateway.SendUnknown},
		{name: "fatal", body: `{"ok":false,"error":"fatal_error"}`, status: 200, category: "slack_api_error", code: "fatal_error", kind: gateway.SendUnknown},
		{name: "syntax", body: diagnosticsCanary034, status: 200, category: "invalid_json", kind: gateway.SendUnknown},
		{name: "field_type", body: `{"ok":true,"channel":123}`, status: 200, category: "invalid_json", kind: gateway.SendUnknown},
		{name: "empty", status: 200, category: "invalid_json", kind: gateway.SendUnknown},
		{name: "truncated", body: `{"ok":`, status: 200, category: "invalid_json", kind: gateway.SendUnknown},
		{name: "missing_ts", body: `{"ok":true,"channel":"C"}`, status: 200, category: "missing_message_id", kind: gateway.SendUnknown},
		{name: "wrong_channel", body: `{"ok":true,"channel":"OTHER","ts":"2"}`, status: 200, category: "destination_mismatch", kind: gateway.SendUnknown},
		// Destination is checked first when both destination and message ID are missing.
		{name: "missing_destination_and_ts", body: `{"ok":true}`, status: 200, category: "destination_mismatch", kind: gateway.SendUnknown},
		{name: "bad_retry", body: diagnosticsCanary034, status: 429, retry: diagnosticsCanary034, category: "invalid_retry_after", diagnosticStatus: 429, kind: gateway.SendUnknown},
		{name: "overflow_retry", body: diagnosticsCanary034, status: 429, retry: "9223372036854775808", category: "invalid_retry_after", diagnosticStatus: 429, kind: gateway.SendUnknown},
		{name: "zero_retry", status: 429, retry: "0", category: "invalid_retry_after", diagnosticStatus: 429, kind: gateway.SendUnknown},
		{name: "negative_retry", status: 429, retry: "-1", category: "invalid_retry_after", diagnosticStatus: 429, kind: gateway.SendUnknown},
		{name: "missing_retry", status: 429, category: "http_error", diagnosticStatus: 429, kind: gateway.SendUnknown},
		{name: "rate_limited", status: 429, retry: "12", category: "rate_limited", diagnosticStatus: 429, kind: gateway.SendRateLimited, retryAfter: 12 * time.Second},
		{name: "credentials", body: `{"ok":false,"error":"invalid_auth"}`, status: 200, category: "slack_api_error", code: "invalid_auth", kind: gateway.SendCredentials},
		{name: "rejected", body: `{"ok":false,"error":"missing_scope"}`, status: 200, category: "slack_api_error", code: "missing_scope", kind: gateway.SendRejected},
		{name: "blocks_format", body: `{"ok":false,"error":"invalid_blocks_format"}`, status: 200, category: "slack_api_error", code: "invalid_blocks_format", kind: gateway.SendRejected},
		{name: "blocks_length", body: `{"ok":false,"error":"msg_blocks_too_long"}`, status: 200, category: "slack_api_error", code: "msg_blocks_too_long", kind: gateway.SendRejected},
		{name: "text_length", body: `{"ok":false,"error":"msg_too_long"}`, status: 200, category: "slack_api_error", code: "msg_too_long", kind: gateway.SendRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/chat.postMessage" {
					t.Error("sender bypassed native post method")
				}
				if tc.retry != "" {
					w.Header().Set("Retry-After", tc.retry)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			sender := Sender{api: sdk.New("xoxb-"+diagnosticsCanary034, sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}
			_, err := sender.Send(context.Background(), outgoingDiagnostics034())
			assertSendDiagnostics034(t, err, tc.kind, tc.category, tc.code, tc.diagnosticStatus, tc.retryAfter)
			if calls.Load() != 1 {
				t.Fatalf("native send attempts = %d; want 1", calls.Load())
			}
		})
	}
}

func TestSenderSlackErrorCodeBounds034(t *testing.T) {
	for _, tc := range []struct {
		name, code, want string
	}{
		{"one_character", "a", "a"},
		{"ascii_digits_underscore", "future_api_error_034", "future_api_error_034"},
		{"64_bytes", strings.Repeat("a", 64), strings.Repeat("a", 64)},
		{"65_bytes", strings.Repeat("a", 65), strings.Repeat("a", 65)},
		{"255_bytes", strings.Repeat("a", 255), strings.Repeat("a", 255)},
		{"256_bytes", strings.Repeat("a", 256), ""},
		{"uppercase", "INTERNAL_ERROR", ""},
		{"punctuation", "internal-error", ""},
		{"non_ascii", "error_é", ""},
		{"control", "error\n" + diagnosticsCanary034, ""},
		{"token", "xoxb-" + diagnosticsCanary034, ""},
		{"url", "https://" + diagnosticsCanary034 + ".example.test/token", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"ok": false, "error": tc.code, "response_metadata": map[string]any{"messages": []string{diagnosticsCanary034}}})
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Write(body)
			}))
			defer server.Close()
			sender := Sender{api: sdk.New("xoxb-"+diagnosticsCanary034, sdk.OptionAPIURL(server.URL+"/")), route: testRoute}
			_, err = sender.Send(context.Background(), outgoingDiagnostics034())
			assertSendDiagnostics034(t, err, gateway.SendUnknown, "slack_api_error", tc.want, 0, 0)
			if calls.Load() != 1 {
				t.Fatalf("native send attempts = %d; want 1", calls.Load())
			}
		})
	}
}

func TestSenderTransportDiagnostics034(t *testing.T) {
	for _, tc := range []struct {
		name, category string
		err            error
	}{
		{"deadline", "timeout", context.DeadlineExceeded},
		{"canceled", "canceled", context.Canceled},
		{"network_timeout", "timeout", &net.DNSError{Err: diagnosticsCanary034, Name: diagnosticsCanary034 + ".example.test", IsTimeout: true}},
		{"network", "network_error", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New(diagnosticsCanary034)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: diagnosticsTransport034(func(*http.Request) (*http.Response, error) {
				calls++
				return nil, tc.err
			})}
			sender := Sender{api: sdk.New("xoxb-"+diagnosticsCanary034, sdk.OptionAPIURL("https://"+diagnosticsCanary034+".example.test/"), sdk.OptionHTTPClient(client)), route: testRoute}
			_, err := sender.Send(context.Background(), outgoingDiagnostics034())
			assertSendDiagnostics034(t, err, gateway.SendUnknown, tc.category, "", 0, 0)
			if calls != 1 {
				t.Fatalf("native send attempts = %d; want 1", calls)
			}
		})
	}
	api := &failingPost{err: errors.New(diagnosticsCanary034)}
	sender := Sender{api: api, route: testRoute}
	_, err := sender.Send(context.Background(), outgoingDiagnostics034())
	assertSendDiagnostics034(t, err, gateway.SendUnknown, "unknown", "", 0, 0)
	if api.calls != 1 {
		t.Fatalf("unknown send attempts = %d; want 1", api.calls)
	}
}

func TestStatusSenderMalformedSuccessDiagnostics034(t *testing.T) {
	for _, tc := range []struct {
		name, body, category string
	}{
		{"missing_ts", `{"ok":true,"channel":"C"}`, "missing_message_id"},
		{"wrong_ts", `{"ok":true,"channel":"C","ts":"999"}`, "destination_mismatch"},
		{"wrong_channel", `{"ok":true,"channel":"OTHER","ts":"2"}`, "destination_mismatch"},
		{"missing_destination_and_ts", `{"ok":true}`, "destination_mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/chat.update" {
					t.Error("sender bypassed native update method")
				}
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			sender := Sender{api: sdk.New("xoxb-"+diagnosticsCanary034, sdk.OptionAPIURL(server.URL+"/")), route: testRoute}
			_, err := sender.SendStatus(context.Background(), gateway.GatewayJobProgress{ThreadKey: outgoingDiagnostics034().ThreadKey, SlackTS: "2"}, "status")
			assertSendDiagnostics034(t, err, gateway.SendUnknown, tc.category, "", 0, 0)
			if calls.Load() != 1 {
				t.Fatalf("native update attempts = %d; want 1", calls.Load())
			}
		})
	}
}

type diagnosticsTransport034 func(*http.Request) (*http.Response, error)

func (f diagnosticsTransport034) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func outgoingDiagnostics034() gateway.SlackOutgoingMessage {
	return gateway.SlackOutgoingMessage{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "C", RootTS: "1"}, Text: "reply", Format: gateway.ReplyPlain}
}

func assertSendDiagnostics034(t *testing.T, err error, kind gateway.SendErrorKind, category, code string, status int, retryAfter time.Duration) {
	t.Helper()
	var classified *gateway.SendError
	if !errors.As(err, &classified) {
		t.Fatalf("expected SendError, got %T", err)
	}
	if classified.Kind != kind || classified.Category != category || classified.Code != code || classified.HTTPStatus != status || classified.RetryAfter != retryAfter {
		t.Fatalf("unexpected sanitized diagnostics: %#v; want kind=%s category=%s code=%s status=%d retry=%s", classified, kind, category, code, status, retryAfter)
	}
	// Plan 041 deliberately preserves selected response descriptions. They are
	// content, unlike the technical classification and safe Error() string.
	technical := *classified
	technical.Diagnostics = nil
	serialized, marshalErr := json.Marshal(technical)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	for _, diagnostic := range []string{classified.Error(), fmt.Sprintf("%#v", technical), string(serialized)} {
		if strings.Contains(diagnostic, diagnosticsCanary034) || strings.Contains(diagnostic, "xoxb-") || strings.Contains(diagnostic, "https://") {
			t.Fatal("upstream body, token, URL or error retained in diagnostics")
		}
	}
	if errors.Unwrap(classified) != nil {
		t.Fatal("raw upstream error retained")
	}
}
