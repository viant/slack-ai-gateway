package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestNativeSlackDiagnostics042DirectErrorFieldsAndLog(t *testing.T) {
	for _, tc := range []struct {
		name, body, code, needed, provided string
		kind                               gateway.SendErrorKind
		errorMessages                      []string
	}{
		{
			name: "scope_and_top_level_details",
			body: `{"ok":false,"error":"missing_scope","needed":"chat:write,files:read","provided":"app_mentions:read users:read","error_messages":["Keep top-level detail; token=private-secret042"],"response_metadata":{"messages":["Keep native metadata"],"warnings":["native_error_warning"]}}`,
			code: "missing_scope", kind: gateway.SendRejected,
			needed: "chat:write,files:read", provided: "app_mentions:read users:read",
			errorMessages: []string{"Keep top-level detail; token=[REDACTED]"},
		},
		{
			name: "descriptions_do_not_choose_classification",
			body: `{"ok":false,"error":"future_valid_code","needed":"invalid_auth","provided":"msg_too_long","error_messages":["invalid_blocks invalid_auth msg_too_long"]}`,
			code: "future_valid_code", kind: gateway.SendUnknown,
			needed: "invalid_auth", provided: "msg_too_long",
			errorMessages: []string{"invalid_blocks invalid_auth msg_too_long"},
		},
		{name: "absent", body: `{"ok":false,"error":"invalid_blocks"}`, code: "invalid_blocks", kind: gateway.SendRejected},
		{name: "empty", body: `{"ok":false,"error":"invalid_blocks","needed":"","provided":"","error_messages":[]}`, code: "invalid_blocks", kind: gateway.SendRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender, calls := diagnosticSender041(t, http.StatusOK, tc.body, "")
			_, err := sender.Send(context.Background(), outgoingDiagnostics034())
			r := sendDiagnostic041(t, err)
			if calls.Load() != 1 || r.Kind != tc.kind || r.Code != tc.code || r.HTTPStatus != 0 || r.NotSent || r.Stage != "response" || r.ErrorOrigin != "slack_api" {
				t.Fatalf("direct fields changed native classification: %+v", r)
			}
			d := r.Diagnostics
			if d == nil || d.Needed != tc.needed || d.Provided != tc.provided || len(d.ErrorMessages) != len(tc.errorMessages) {
				t.Fatalf("native direct fields were changed or lost: %+v", d)
			}
			for i, expected := range tc.errorMessages {
				if d.ErrorMessages[i] != expected {
					t.Fatalf("top-level error message = %q; want %q", d.ErrorMessages[i], expected)
				}
			}
			encoded := gateway.DeliveryDiagnosticsJSON(*d)
			if tc.name == "scope_and_top_level_details" {
				if !d.Redacted || d.Truncated || len(d.Messages) != 1 || d.Messages[0] != "Keep native metadata" || len(d.Warnings) != 1 || d.Warnings[0] != "native_error_warning" {
					t.Fatal("new direct fields displaced existing diagnostics or lost redaction")
				}
			} else if len(tc.errorMessages) == 0 {
				var fields map[string]json.RawMessage
				if json.Unmarshal([]byte(encoded), &fields) != nil {
					t.Fatal("diagnostics is not JSON")
				}
				for _, key := range []string{"needed", "provided", "error_messages"} {
					if _, exists := fields[key]; exists {
						t.Fatalf("unobserved native fact %s was invented", key)
					}
				}
			}

			// The ordinary diagnostic/sentinel path feeds the existing log helper;
			// it does not need callbacks or a second representation of SDK errors.
			var output bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&output, nil))
			logger.Warn("synthetic_diagnostic_042", gateway.SlackLogAttrs(gateway.WithSlackDiagnostics(gateway.ErrMetadataUnavailable, err))...)
			var event struct {
				Code    string `json:"slack_code"`
				Details string `json:"details"`
			}
			if json.Unmarshal(output.Bytes(), &event) != nil || event.Code != tc.code || event.Details != encoded || strings.Contains(output.String(), "private-secret042") {
				t.Fatal("existing log path lost selected direct fields or leaked credentials")
			}
		})
	}
}

func TestNativeSlackDiagnostics042NewFieldsShareExistingBounds(t *testing.T) {
	long := strings.Repeat("ą🙂", 3000)
	messages := make([]string, 20)
	for i := range messages {
		messages[i] = "token=message-secret042 " + long
	}
	body, err := json.Marshal(map[string]any{
		"ok": false, "error": "missing_scope",
		"needed":         "chat:write token=scope-secret042 " + long,
		"provided":       "files:read password=provided-secret042 " + long,
		"error_messages": messages,
	})
	if err != nil {
		t.Fatal(err)
	}
	sender, calls := diagnosticSender041(t, http.StatusOK, string(body), "")
	_, err = sender.Send(context.Background(), outgoingDiagnostics034())
	r := sendDiagnostic041(t, err)
	if calls.Load() != 1 || r.Kind != gateway.SendRejected || r.Diagnostics == nil || !r.Diagnostics.Truncated || !r.Diagnostics.Redacted || len(r.Diagnostics.ErrorMessages) != 16 {
		t.Fatal("new SDK fields bypassed the existing diagnostic bounds")
	}
	for _, value := range append([]string{r.Diagnostics.Needed, r.Diagnostics.Provided}, r.Diagnostics.ErrorMessages...) {
		if len(value) > 2048 || !utf8.ValidString(value) {
			t.Fatal("new direct field exceeded its bound or split UTF-8")
		}
	}
	encoded := gateway.DeliveryDiagnosticsJSON(*r.Diagnostics)
	if len(encoded) > 32*1024 || !json.Valid([]byte(encoded)) || strings.Contains(encoded, "secret042") {
		t.Fatal("new direct fields bypassed shared JSON size/redaction contract")
	}
}

func TestNativeSlackDiagnostics042ConcurrentCallsKeepTheirOwnDirectFields(t *testing.T) {
	for _, identical := range []bool{true, false} {
		t.Run(fmt.Sprintf("identical=%v", identical), func(t *testing.T) {
			const count = 8
			type invocationKey struct{}
			var arrived atomic.Int32
			gate := make(chan struct{})
			var bodiesMu sync.Mutex
			bodies := make(map[string]bool)
			client := &http.Client{Transport: diagnosticsTransport034(func(request *http.Request) (*http.Response, error) {
				index, ok := request.Context().Value(invocationKey{}).(int)
				if !ok || request.URL.Path != "/chat.postMessage" {
					return nil, fmt.Errorf("native request lost its test invocation context")
				}
				data, err := io.ReadAll(request.Body)
				if err != nil {
					return nil, err
				}
				bodiesMu.Lock()
				bodies[string(data)] = true
				bodiesMu.Unlock()
				if arrived.Add(1) == count {
					close(gate)
				}
				select {
				case <-gate:
				case <-request.Context().Done():
					return nil, request.Context().Err()
				}
				// Different synthetic responses deliberately overlap, even when the
				// HTTP requests are identical. Only the native call result owns them.
				body, err := json.Marshal(map[string]any{"ok": false, "error": "missing_scope",
					"needed": fmt.Sprintf("needed_%d", index), "provided": fmt.Sprintf("provided_%d", index),
					"error_messages": []string{fmt.Sprintf("detail_%d", index)}})
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body)), Request: request}, nil
			})}
			sender := &Sender{api: sdk.New("xoxb-concurrent-synthetic042", sdk.OptionAPIURL("https://synthetic.example.test/"), sdk.OptionHTTPClient(client)), route: testRoute}
			type result struct {
				index int
				err   error
			}
			results := make(chan result, count)
			for i := 0; i < count; i++ {
				go func(index int) {
					outgoing := outgoingDiagnostics034()
					if !identical {
						outgoing.Text = fmt.Sprintf("reply_%d", index)
					}
					_, err := sender.Send(context.WithValue(context.Background(), invocationKey{}, index), outgoing)
					results <- result{index: index, err: err}
				}(i)
			}
			for i := 0; i < count; i++ {
				actual := <-results
				r := sendDiagnostic041(t, actual.err)
				if r.Kind != gateway.SendRejected || r.Code != "missing_scope" || r.HTTPStatus != 0 || r.Diagnostics == nil || r.Diagnostics.Needed != fmt.Sprintf("needed_%d", actual.index) || r.Diagnostics.Provided != fmt.Sprintf("provided_%d", actual.index) || len(r.Diagnostics.ErrorMessages) != 1 || r.Diagnostics.ErrorMessages[0] != fmt.Sprintf("detail_%d", actual.index) {
					t.Fatalf("concurrent native call received another call's diagnostics: index=%d result=%+v", actual.index, r)
				}
			}
			wantBodies := count
			if identical {
				wantBodies = 1
			}
			if arrived.Load() != count || len(bodies) != wantBodies {
				t.Fatalf("test did not exercise intended overlapping requests: calls=%d distinct_bodies=%d want=%d", arrived.Load(), len(bodies), wantBodies)
			}
		})
	}
}
