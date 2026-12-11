package slack

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func diagnosticSender041(t *testing.T, status int, body, retry string) (*Sender, *atomic.Int32) {
	t.Helper()
	calls := new(atomic.Int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/chat.postMessage" && r.URL.Path != "/chat.update" {
			t.Error("diagnostic request bypassed the native Slack method")
		}
		if retry != "" {
			w.Header().Set("Retry-After", retry)
		}
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return &Sender{api: sdk.New("xoxb-synthetic-request-token041", sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}, calls
}

func sendDiagnostic041(t *testing.T, err error) *gateway.SendError {
	t.Helper()
	var result *gateway.SendError
	if !errors.As(err, &result) {
		t.Fatalf("expected selected SendError, got %T", err)
	}
	if errors.Unwrap(result) != nil || strings.Contains(result.Error(), "secret041") {
		t.Fatal("selected diagnostic retained a raw error chain or unsafe Error string")
	}
	return result
}

func TestNativeSlackDiagnostics041PreserveUnionAndRedactSelectedContent(t *testing.T) {
	secrets := []string{"xoxb-slack-secret041", "quoted-secret041", "unquoted-secret041", "bearer-secret041", "user-secret041", "pass-secret041", "query-secret041", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzeW50aGV0aWMifQ.c2lnbmF0dXJl"}
	message := `Useful block detail: xoxb-slack-secret041 token="quoted-secret041" password=unquoted-secret041 Authorization: Bearer bearer-secret041 https://user-secret041:pass-secret041@example.test/path?access_token=query-secret041&safe=retained ` + secrets[len(secrets)-1]
	body, err := json.Marshal(map[string]any{
		"ok": false, "error": "invalid_blocks", "ignored_extra": "unselected-body-secret041",
		"errors": []any{
			map[string]any{"code": "invalid_field", "message": "A useful field diagnostic", "pointer": "/blocks/49", "related_component": "blocks"},
			map[string]any{"error": "cant_invite", "ok": false, "user": "U_SYNTHETIC"},
			"A useful string diagnostic",
		},
		"response_metadata": map[string]any{"messages": []string{message, "See https://docs.slack.dev/reference/blocks"}, "warnings": []string{"synthetic_warning"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	sender, calls := diagnosticSender041(t, 200, string(body), "")
	_, err = sender.Send(context.Background(), outgoingDiagnostics034())
	result := sendDiagnostic041(t, err)
	if calls.Load() != 1 || result.Kind != gateway.SendRejected || result.Code != "invalid_blocks" || result.Operation != "chat.postMessage" || result.Stage != "response" || result.ErrorOrigin != "slack_api" || result.NotSent || result.HTTPStatus != 0 {
		t.Fatalf("native classification or observations changed: %+v", result)
	}
	d := result.Diagnostics
	if d == nil || d.Version != 1 || !d.Redacted || d.Truncated || len(d.Messages) != 2 || !strings.Contains(d.Messages[0], "Useful block detail") || !strings.Contains(d.Messages[1], "https://docs.slack.dev/") || len(d.Warnings) != 1 || d.Warnings[0] != "synthetic_warning" || len(d.Errors) != 3 {
		t.Fatalf("selected native descriptions were lost: %+v", d)
	}
	if d.Errors[0].Code != "invalid_field" || d.Errors[0].Pointer != "/blocks/49" || d.Errors[0].RelatedComponent != "blocks" || d.Errors[0].Message != "A useful field diagnostic" || d.Errors[1].Error != "cant_invite" || d.Errors[1].User != "U_SYNTHETIC" || d.Errors[1].OK == nil || *d.Errors[1].OK || d.Errors[2].Message != "A useful string diagnostic" {
		t.Fatalf("native error union lost a field: %+v", d.Errors)
	}
	serialized := gateway.DeliveryDiagnosticsJSON(*d)
	for _, secret := range append(secrets, "unselected-body-secret041", "xoxb-synthetic-request-token041") {
		if strings.Contains(serialized, secret) {
			t.Fatalf("unselected body or credential retained: %q", secret)
		}
	}
}

func TestNativeSlackDiagnostics041BoundsAreAppliedBeforeReturningAdapterError(t *testing.T) {
	message := strings.Repeat("ą🙂", 3000)
	messages := make([]string, 20)
	for i := range messages {
		messages[i] = message
	}
	body, _ := json.Marshal(map[string]any{"ok": false, "error": "internal_error", "response_metadata": map[string]any{"messages": messages}})
	sender, _ := diagnosticSender041(t, 200, string(body), "")
	_, err := sender.Send(context.Background(), outgoingDiagnostics034())
	result := sendDiagnostic041(t, err)
	if result.Kind != gateway.SendUnknown || result.Diagnostics == nil || !result.Diagnostics.Truncated || len(result.Diagnostics.Messages) == 0 || len(result.Diagnostics.Messages) >= len(messages) {
		t.Fatal("adapter exposed unbounded native descriptions or changed retry classification")
	}
	for _, m := range result.Diagnostics.Messages {
		if !utf8.ValidString(m) || len(m) > 2048 {
			t.Fatal("adapter split UTF-8 or returned an unbounded message")
		}
	}
}

func TestNativeSlackDiagnostics041JSONAndRetryAfterFacts(t *testing.T) {
	for _, tc := range []struct {
		name, body, retry, category string
		status                      int
	}{
		{"syntax", `{"ok":true,"channel":]}`, "", "invalid_json", 200},
		{"type", `{"ok":true,"channel":123}`, "", "invalid_json", 200},
		{"empty", "", "", "invalid_json", 200},
		{"retry_after", "unselected-body-secret041", `token="retry-secret041"`, "invalid_retry_after", 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender, calls := diagnosticSender041(t, tc.status, tc.body, tc.retry)
			_, err := sender.Send(context.Background(), outgoingDiagnostics034())
			r := sendDiagnostic041(t, err)
			if calls.Load() != 1 || r.Kind != gateway.SendUnknown || r.Category != tc.category || r.Stage != "decode" || r.ErrorOrigin != "transport" || r.Diagnostics == nil || r.NotSent {
				t.Fatalf("lost native parser classification: %+v", r)
			}
			if tc.name == "retry_after" {
				if r.HTTPStatus != 429 || r.Diagnostics.RetryAfter == nil || r.Diagnostics.RetryAfter.Function != "ParseInt" || !r.Diagnostics.Redacted || strings.Contains(gateway.DeliveryDiagnosticsJSON(*r.Diagnostics), "retry-secret041") {
					t.Fatal("Retry-After parsing lost selected facts or exposed its credential")
				}
			} else {
				if r.HTTPStatus != 0 || r.Diagnostics.JSON == nil {
					t.Fatal("parser invented HTTP status or lost JSON details")
				}
				if tc.name == "type" && (r.Diagnostics.JSON.Field != "channel" || r.Diagnostics.JSON.Type != "string" || r.Diagnostics.JSON.Offset == 0) {
					t.Fatalf("native type error lost offset/field/type: %+v", r.Diagnostics.JSON)
				}
				if tc.name == "syntax" && (r.Diagnostics.JSON.Offset == 0 || r.Diagnostics.JSON.Type != "syntax_error") {
					t.Fatal("syntax error lost its native offset")
				}
			}
		})
	}
}

func TestSenderDiagnostics041KnownLocalNonSendIsDistinctFromInFlightFailure(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		change     func(*gateway.SlackOutgoingMessage)
	}{
		{"route", "route_denied", func(d *gateway.SlackOutgoingMessage) { d.WorkspaceID = "OTHER" }},
		{"thread", "missing_thread_ts", func(d *gateway.SlackOutgoingMessage) { d.RootTS = "" }},
		{"text", "empty_text", func(d *gateway.SlackOutgoingMessage) { d.Text = "" }},
		{"format", "unsupported_format", func(d *gateway.SlackOutgoingMessage) { d.Format = "unsupported" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &failingPost{err: errors.New("must not be called")}
			sender := Sender{api: api, route: testRoute}
			d := outgoingDiagnostics034()
			tc.change(&d)
			_, err := sender.Send(context.Background(), d)
			r := sendDiagnostic041(t, err)
			if api.calls != 0 || r.Kind != gateway.SendRejected || !r.NotSent || r.Code != tc.code || r.Stage != "validation" || r.ErrorOrigin != "local" || r.Operation != "chat.postMessage" || r.HTTPStatus != 0 {
				t.Fatalf("known local rejection looked like a Slack response: %+v", r)
			}
		})
	}
	api := &failingPost{err: context.Canceled}
	sender := Sender{api: api, route: testRoute}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := sender.Send(ctx, outgoingDiagnostics034())
	before := sendDiagnostic041(t, err)
	if api.calls != 0 || !before.NotSent || before.Kind != gateway.SendUnknown || before.Stage != "context" || before.ErrorOrigin != "local" {
		t.Fatal("already-canceled context was not distinguished from in-flight failure")
	}
	_, err = sender.Send(context.Background(), outgoingDiagnostics034())
	after := sendDiagnostic041(t, err)
	if api.calls != 1 || after.NotSent || after.Kind != gateway.SendUnknown || after.Category != "canceled" || after.Stage != "call" {
		t.Fatal("cancellation after invoking sender was incorrectly declared unsent")
	}
}

func TestNativeSlackDiagnostics041ReceiptRetainsObservedIDsWithoutClaimingDelivery(t *testing.T) {
	for _, update := range []bool{false, true} {
		sender, calls := diagnosticSender041(t, 200, `{"ok":true,"channel":"OTHER","ts":"999"}`, "")
		var err error
		if update {
			_, err = sender.SendStatus(context.Background(), gateway.GatewayJobProgress{ThreadKey: outgoingDiagnostics034().ThreadKey, SlackTS: "2"}, "status")
		} else {
			_, err = sender.Send(context.Background(), outgoingDiagnostics034())
		}
		r := sendDiagnostic041(t, err)
		if calls.Load() != 1 || r.Kind != gateway.SendUnknown || r.NotSent || r.Category != "destination_mismatch" || r.Stage != "receipt" || r.Diagnostics == nil || r.Diagnostics.Receipt == nil || r.HTTPStatus != 0 {
			t.Fatal("mismatched receipt changed outcome or lost observed facts")
		}
		d := r.Diagnostics.Receipt
		if d.ExpectedChannelID != "C" || d.ExpectedThreadTS != "1" || d.ChannelID != "OTHER" || d.MessageTS != "999" || d.ThreadTS != "" {
			t.Fatalf("lost IDs or invented a returned thread: %+v", d)
		}
		if update && (d.ExpectedMessageTS != "2" || r.Operation != "chat.update") {
			t.Fatal("update receipt lost its expected message ID")
		}
	}
}

func TestNativeSlackDiagnostics041TransportDropsAddressAndRawCause(t *testing.T) {
	client := &http.Client{Transport: diagnosticsTransport034(func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.123"), Port: 443}, Err: &net.DNSError{Name: "private-dns-secret041.example", Err: "raw-cause-secret041", IsTimeout: true, IsTemporary: true}}
	})}
	sender := Sender{api: sdk.New("xoxb-transport-secret041", sdk.OptionAPIURL("https://private-url-secret041.example/"), sdk.OptionHTTPClient(client)), route: testRoute}
	_, err := sender.Send(context.Background(), outgoingDiagnostics034())
	r := sendDiagnostic041(t, err)
	if r.Kind != gateway.SendUnknown || r.Category != "timeout" || r.Stage != "call" || r.ErrorOrigin != "transport" || r.Diagnostics == nil || r.Diagnostics.Transport == nil {
		t.Fatal("transport classification changed or lost selected metadata")
	}
	d := r.Diagnostics.Transport
	if d.Type != "dns" || d.Operation != "dial" || d.Network != "tcp" || !d.Timeout || !d.Temporary {
		t.Fatalf("native transport facts were lost: %+v", d)
	}
	serialized := gateway.DeliveryDiagnosticsJSON(*r.Diagnostics)
	for _, secret := range []string{"secret041", "192.0.2.123", "https://"} {
		if strings.Contains(serialized, secret) {
			t.Fatal("transport retained private address, URL or error chain")
		}
	}
}

func TestSlackOperationFailure041PreservesSelectedFactsAcrossSentinel(t *testing.T) {
	err := sdk.SlackErrorResponse{Err: "invalid_auth", ResponseMetadata: sdk.ResponseMetadata{Messages: []string{"Useful authentication diagnostic"}}}
	failure := operationFailure(err, "bot", "preflight", gateway.ErrSlackAuth)
	translated := gateway.WithSlackDiagnostics(gateway.ErrMetadataUnavailable, failure)
	var result *gateway.SlackFailure
	if !errors.As(translated, &result) || !errors.Is(translated, gateway.ErrMetadataUnavailable) || result.Operation != "auth.test" || result.Stage != "response" || result.ErrorOrigin != "slack_api" || result.Diagnostics == nil || len(result.Diagnostics.Messages) != 1 || result.Diagnostics.Messages[0] != "Useful authentication diagnostic" {
		t.Fatalf("operation/sentinel discarded selected diagnostics: %+v", result)
	}
	for _, phase := range []string{"metadata", "file_download", "socket_connect", "socket_transport"} {
		failure := operationFailure(err, "bot", phase, gateway.ErrMetadataUnavailable)
		if failure.Operation != "" || failure.Phase != phase || failure.Code != "invalid_auth" {
			t.Fatal("a phase covering several native operations guessed an API method")
		}
	}
}

func TestSlackDiagnostics041MissingNativeJSONTypeRemainsAbsent(t *testing.T) {
	r := classifySendError(&json.UnmarshalTypeError{Offset: 7, Field: "synthetic", Value: "number"})
	if r.Category != "invalid_json" || r.Diagnostics == nil || r.Diagnostics.JSON == nil || r.Diagnostics.JSON.Type != "" || r.Diagnostics.JSON.Offset != 7 || r.Diagnostics.JSON.Field != "synthetic" {
		t.Fatal("missing native JSON type was guessed or lost its remaining facts")
	}
}

func TestNativeSlackDiagnostics041DescriptionsDoNotChooseRetryClassification(t *testing.T) {
	sender, calls := diagnosticSender041(t, 200, `{"ok":false,"error":"future_valid_code","response_metadata":{"messages":["invalid_auth msg_too_long invalid_blocks"]}}`, "")
	_, err := sender.Send(context.Background(), outgoingDiagnostics034())
	r := sendDiagnostic041(t, err)
	if calls.Load() != 1 || r.Kind != gateway.SendUnknown || r.Code != "future_valid_code" || r.NotSent || r.Diagnostics == nil || len(r.Diagnostics.Messages) != 1 || r.Diagnostics.Messages[0] != "invalid_auth msg_too_long invalid_blocks" {
		t.Fatal("a description changed classification or the unknown valid code was lost")
	}
}
