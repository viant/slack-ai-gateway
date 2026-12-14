package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var statusNow043 = time.Unix(4300, 0).UTC()

type statusStore043 struct {
	gateway.Store
	status   gateway.GatewayJobProgress
	result   gateway.StatusResult
	claims   int
	finished int
}

func (s *statusStore043) ClaimStatus(context.Context, time.Time, string) (*gateway.GatewayJobProgress, error) {
	s.claims++
	if s.claims != 1 {
		return nil, nil
	}
	claimed := s.status
	return &claimed, nil
}

func (s *statusStore043) GetStatusContext(context.Context, gateway.GatewayJobProgress) (*gateway.DeliveryContext, error) {
	return &gateway.DeliveryContext{}, nil
}

func (s *statusStore043) FinishStatus(_ context.Context, _ gateway.GatewayJobProgress, result gateway.StatusResult, _ time.Time) error {
	s.result, s.finished = result, s.finished+1
	return nil
}

type statusPolicy043 func(context.Context, gateway.DeliveryContext, bool) error

func (f statusPolicy043) AuthorizeDelivery(ctx context.Context, d gateway.DeliveryContext, fresh bool) error {
	return f(ctx, d, fresh)
}

type statusRun043 struct {
	result              gateway.StatusResult
	err                 error
	log                 []byte
	worked              bool
	finished, callbacks int
}

func runStatus043(ctx context.Context, sender *Sender, progress gateway.GatewayJobProgress, policy statusPolicy043) statusRun043 {
	store := &statusStore043{status: progress}
	if policy == nil {
		policy = func(context.Context, gateway.DeliveryContext, bool) error { return nil }
	}
	var output bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&output, nil))
	callbacks := 0
	worker := gateway.StatusWorker{Store: store, Sender: sender, Policy: policy, Now: func() time.Time { return statusNow043 },
		OnStatus: func(s gateway.GatewayJobProgress, result gateway.StatusResult, now time.Time) {
			callbacks++
			log.Info("job_progress", gateway.StatusLogAttrs(s, result, now)...)
		}}
	worked, err := worker.Step(ctx, "urgent")
	return statusRun043{result: store.result, err: err, log: append([]byte(nil), output.Bytes()...), worked: worked, finished: store.finished, callbacks: callbacks}
}

func statusProgress043(operation string) gateway.GatewayJobProgress {
	result := gateway.GatewayJobProgress{IntegrationID: 41, JobID: 43, Revision: 7,
		ThreadKey: outgoingDiagnostics034().ThreadKey, Mode: gateway.StatusHybrid, Target: gateway.StatusTargetMessage,
		Phase: "running", CreatedAt: statusNow043.Add(-time.Minute), SessionState: "active", InitiatorUserID: "alice"}
	if operation == "chat.update" {
		result.SlackTS = "2"
	} else if operation == "agents.sessions.setStatus" {
		result.Target = gateway.StatusTargetAgentSession
	}
	return result
}

func statusResponse043(request *http.Request, code int, body, retry string) *http.Response {
	header := make(http.Header)
	if retry != "" {
		header.Set("Retry-After", retry)
	}
	return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader(body)), Request: request}
}

func statusEvent043(t *testing.T, progress gateway.GatewayJobProgress, run statusRun043) map[string]any {
	t.Helper()
	if !run.worked || run.finished != 1 || run.callbacks != 1 {
		t.Fatalf("native status did not finish/log exactly once: %+v", run)
	}
	var event map[string]any
	if err := json.Unmarshal(run.log, &event); err != nil {
		t.Fatalf("expected one existing job_progress event: %v, log=%s", err, run.log)
	}
	if event["msg"] != "job_progress" || event["job_id"] != float64(progress.JobID) || event["job_integration_id"] != float64(progress.IntegrationID) || event["revision"] != float64(progress.Revision) || event["target"] != string(progress.Target) || event["phase"] != progress.Phase {
		t.Fatalf("status observation lost its job, target, revision or job phase: %+v", event)
	}
	return event
}

// Exercise the real pinned SDK and adapter before the ordinary FinishStatus /
// OnStatus path. No HTTP callback or diagnostic error reconstruction is involved.
func TestNativeStatusDiagnostics043ReachExistingJobProgress(t *testing.T) {
	for _, operation := range []string{"chat.postMessage", "chat.update", "agents.sessions.setStatus"} {
		for _, tc := range []struct {
			name, body, retry, code, category, stage, origin string
			httpStatus                                       int
			outcome                                          gateway.DeliveryOutcome
		}{
			{"scope", `{"ok":false,"error":"missing_scope","errors":[{"code":"invalid_field","message":"Keep field detail","pointer":"/blocks/4","related_component":"blocks"},{"error":"cant_invite","ok":false,"user":"U_SYNTHETIC"},"Keep native string detail"],"response_metadata":{"messages":["Keep native metadata; token=private-status043"],"warnings":["native_warning"]},"needed":"chat:write,files:read","provided":"app_mentions:read users:read","error_messages":["Keep top-level detail; password=private-status043"]}`, "", "missing_scope", "slack_api_error", "response", "slack_api", 200, gateway.DeliveryOutcomeRejected},
			{"auth", `{"ok":false,"error":"invalid_auth"}`, "", "invalid_auth", "slack_api_error", "response", "slack_api", 200, gateway.DeliveryOutcomeRejected},
			{"limit", `{}`, "7", "", "rate_limited", "response", "transport", 429, gateway.DeliveryOutcomeRejected},
			{"timeout", "", "", "", "timeout", "call", "transport", 0, gateway.DeliveryOutcomeUnknown},
			{"decode", `{"ok":true,"private":"unselected-status043","channel":]}`, "", "", "invalid_json", "decode", "transport", 200, gateway.DeliveryOutcomeUnknown},
			{"http", `unselected-status043`, "", "", "http_error", "response", "transport", 503, gateway.DeliveryOutcomeUnknown},
			{"unknown", `{"ok":false,"error":"future_valid_code","error_messages":["invalid_auth missing_scope"]}`, "", "future_valid_code", "slack_api_error", "response", "slack_api", 200, gateway.DeliveryOutcomeUnknown},
			{"local", "", "", "route_denied", "local_validation", "validation", "local", 0, gateway.DeliveryOutcomeNotSent},
			{"receipt", `{"ok":true,"channel":"OTHER","ts":"999"}`, "", "", "destination_mismatch", "receipt", "local", 200, gateway.DeliveryOutcomeUnknown},
		} {
			if operation == "agents.sessions.setStatus" && tc.name == "receipt" {
				continue // Native agent-session success does not require message IDs.
			}
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				client := &http.Client{Transport: diagnosticsTransport034(func(request *http.Request) (*http.Response, error) {
					calls.Add(1)
					if request.URL.Path != "/"+operation {
						return nil, errors.New("wrong native status operation")
					}
					if tc.name == "timeout" {
						return nil, context.DeadlineExceeded
					}
					return statusResponse043(request, tc.httpStatus, tc.body, tc.retry), nil
				})}
				sender := &Sender{api: sdk.New("xoxb-synthetic043", sdk.OptionAPIURL("https://synthetic.example.test/"), sdk.OptionHTTPClient(client)), route: testRoute}
				progress := statusProgress043(operation)
				code := tc.code
				if tc.name == "local" {
					progress.ChannelID = "OTHER"
					if progress.Target == gateway.StatusTargetAgentSession {
						code = "invalid_destination"
					}
				}
				run := runStatus043(context.Background(), sender, progress, nil)
				if (tc.name == "auth") != errors.Is(run.err, gateway.ErrSlackAuth) || tc.name != "auth" && run.err != nil {
					t.Fatalf("diagnostics changed the existing fatal-error contract: %v", run.err)
				}
				event := statusEvent043(t, progress, run)
				result, failure := run.result, run.result.Failure
				if failure == nil || result.Outcome != tc.outcome || failure.Operation != operation || failure.Code != code || failure.Category != tc.category || failure.Stage != tc.stage || failure.ErrorOrigin != tc.origin {
					t.Fatalf("native failure was changed or lost: %+v, failure=%+v", result, failure)
				}
				state, reason, retry := "ready", "send_unknown", gateway.StatusRetry
				if operation == "chat.postMessage" {
					state = "delivery_unknown"
				}
				switch tc.name {
				case "scope", "local":
					state, reason = "failed", code
				case "auth":
					state, reason = "ready", "slack_auth_rejected"
				case "limit":
					state, reason, retry = "ready", "rate_limited", 7*time.Second
				}
				if result.State != state || result.Reason != reason || !result.RetryAt.Equal(statusNow043.Add(retry)) || result.SlackTS != "" || result.Acknowledged {
					t.Fatalf("diagnostics changed disposition, retry or acknowledgement: %+v", result)
				}
				observedHTTP := 0
				if tc.name == "limit" || tc.name == "http" {
					observedHTTP = tc.httpStatus
				}
				if failure.HTTPStatus != observedHTTP || event["outcome"] != string(tc.outcome) || event["operation"] != operation || event["stage"] != tc.stage || event["error_origin"] != tc.origin || event["slack_code"] != code || event["error_category"] != tc.category || event["slack_phase"] != failure.Phase {
					t.Fatalf("existing log lost the direct operation facts: %+v", event)
				}
				if observedHTTP == 0 {
					if _, exists := event["http_status"]; exists {
						t.Fatal("log invented an HTTP status absent from the native error")
					}
				} else if event["http_status"] != float64(observedHTTP) {
					t.Fatal("known HTTP status was lost")
				}
				wantCalls := int32(1)
				if tc.name == "local" {
					wantCalls = 0
				}
				if calls.Load() != wantCalls {
					t.Fatalf("status was sent or retried unexpectedly: calls=%d", calls.Load())
				}
				if tc.name == "limit" {
					if result.RetryAfterMS == nil || *result.RetryAfterMS != 7000 || event["retry_after_ms"] != float64(7000) || !result.RateLimitedUntil.Equal(result.RetryAt) {
						t.Fatal("native Retry-After or existing shared cooldown changed")
					}
				} else if result.RetryAfterMS != nil || !result.RateLimitedUntil.IsZero() {
					t.Fatal("unobserved rate-limit facts were invented")
				}
				if failure.Diagnostics != nil && event["details"] != gateway.DeliveryDiagnosticsJSON(*failure.Diagnostics) {
					t.Fatal("OnStatus changed or lost the selected diagnostic content")
				}
				if failure.Diagnostics == nil {
					if _, exists := event["details"]; exists {
						t.Fatal("log invented diagnostic content absent from the native error")
					}
				}
				if tc.name == "scope" {
					d := failure.Diagnostics
					if d == nil || !d.Redacted || len(d.Errors) != 3 || d.Errors[0].Pointer != "/blocks/4" || d.Errors[1].OK == nil || *d.Errors[1].OK || d.Errors[2].Message != "Keep native string detail" || len(d.Messages) != 1 || len(d.Warnings) != 1 || d.Needed != "chat:write,files:read" || d.Provided != "app_mentions:read users:read" || len(d.ErrorMessages) != 1 {
						t.Fatalf("native 041/042 diagnostic fields were lost: %+v", d)
					}
				}
				if tc.name == "receipt" && (failure.Diagnostics == nil || failure.Diagnostics.Receipt == nil || failure.Diagnostics.Receipt.ChannelID != "OTHER" || failure.Diagnostics.Receipt.MessageTS != "999" || failure.Diagnostics.Receipt.ExpectedMessageTS != progress.SlackTS) {
					t.Fatal("unconfirmed native receipt lost observed or expected IDs")
				}
				for _, secret := range []string{"private-status043", "unselected-status043", "xoxb-synthetic043"} {
					if strings.Contains(string(run.log), secret) {
						t.Fatalf("existing status log retained a credential or unselected response: %q", secret)
					}
				}
			})
		}
	}
}

func TestNativeStatusDiagnostics043ConcurrentMetadataAndIdenticalWritesStayCorrelated(t *testing.T) {
	operations := []string{"conversations.info", "users.info", "chat.postMessage", "chat.update", "agents.sessions.setStatus"}
	const count = 10 // Two identical requests for every native operation.
	type invocationKey struct{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var arrived atomic.Int32
	gate := make(chan struct{})
	var mu sync.Mutex
	fingerprints := make(map[string]map[string]int)
	client := &http.Client{Transport: diagnosticsTransport034(func(request *http.Request) (*http.Response, error) {
		index, ok := request.Context().Value(invocationKey{}).(int)
		if !ok || request.URL.Path != "/"+operations[index%len(operations)] {
			return nil, errors.New("native concurrent request lost its invocation")
		}
		body := ""
		if request.Body != nil {
			data, err := io.ReadAll(request.Body)
			if err != nil {
				return nil, err
			}
			body = string(data)
		}
		mu.Lock()
		if fingerprints[request.URL.Path] == nil {
			fingerprints[request.URL.Path] = make(map[string]int)
		}
		fingerprints[request.URL.Path][request.URL.RawQuery+body]++
		mu.Unlock()
		if arrived.Add(1) == count {
			close(gate)
		}
		select {
		case <-gate:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
		code := "missing_scope"
		if index%len(operations) < 2 {
			code = fmt.Sprintf("metadata_%d", index)
		}
		response := fmt.Sprintf(`{"ok":false,"error":%q,"needed":%q,"error_messages":[%q]}`, code, fmt.Sprintf("needed_%d", index), fmt.Sprintf("detail_%d token=private-status043", index))
		return statusResponse043(request, http.StatusOK, response, ""), nil
	})}
	sender := &Sender{api: sdk.New("xoxb-concurrent043", sdk.OptionAPIURL("https://synthetic.example.test/"), sdk.OptionHTTPClient(client)), route: testRoute}
	directory := NewDirectory("xoxb-concurrent043", "T")
	directory.client, directory.baseURL = client, "https://synthetic.example.test/"
	type observed struct {
		index    int
		progress gateway.GatewayJobProgress
		run      statusRun043
	}
	results := make(chan observed, count)
	for i := 0; i < count; i++ {
		go func(index int) {
			operation := operations[index%len(operations)]
			progress := statusProgress043(operation)
			progress.JobID, progress.Revision = int64(index+1), int64(index+43)
			var policy statusPolicy043
			if index%len(operations) < 2 {
				policy = func(ctx context.Context, _ gateway.DeliveryContext, _ bool) error {
					if operation == "conversations.info" {
						_, err := directory.Channel(ctx, "T", "C", true)
						return err
					}
					_, err := directory.User(ctx, "T", "alice")
					return err
				}
			}
			results <- observed{index: index, progress: progress, run: runStatus043(context.WithValue(ctx, invocationKey{}, index), sender, progress, policy)}
		}(i)
	}
	for i := 0; i < count; i++ {
		observed := <-results
		index, run := observed.index, observed.run
		event := statusEvent043(t, observed.progress, run)
		failure := run.result.Failure
		if failure == nil || failure.Operation != operations[index%len(operations)] || event["operation"] != failure.Operation {
			t.Fatalf("concurrent call received another operation's diagnostics: index=%d failure=%+v", index, failure)
		}
		if index%len(operations) < 2 {
			if !errors.Is(run.err, gateway.ErrMetadataUnavailable) || run.result.Outcome != gateway.DeliveryOutcomeNotSent || run.result.Reason != "policy_unavailable" || failure.Code != fmt.Sprintf("metadata_%d", index) || failure.HTTPStatus != http.StatusOK || failure.Diagnostics != nil {
				t.Fatalf("native metadata prerequisite was lost or confused with a write: index=%d result=%+v failure=%+v", index, run.result, failure)
			}
		} else if run.err != nil || run.result.Outcome != gateway.DeliveryOutcomeRejected || failure.Diagnostics == nil || failure.Diagnostics.Needed != fmt.Sprintf("needed_%d", index) || len(failure.Diagnostics.ErrorMessages) != 1 || failure.Diagnostics.ErrorMessages[0] != fmt.Sprintf("detail_%d token=[REDACTED]", index) {
			t.Fatalf("identical native writes exchanged their own selected fields: index=%d result=%+v failure=%+v", index, run.result, failure)
		}
		if strings.Contains(string(run.log), "private-status043") {
			t.Fatal("concurrent status diagnostics bypassed common redaction")
		}
	}
	if arrived.Load() != count || len(fingerprints) != len(operations) {
		t.Fatalf("fixture did not overlap all metadata and write operations: calls=%d fingerprints=%v", arrived.Load(), fingerprints)
	}
	for operation, bodies := range fingerprints {
		if len(bodies) != 1 {
			t.Fatalf("%s did not exercise identical concurrent wire requests", operation)
		}
		for _, calls := range bodies {
			if calls != 2 {
				t.Fatalf("%s was retried or did not overlap its identical request: calls=%d", operation, calls)
			}
		}
	}
}

func TestNativeStatusDiagnostics043AgentSessionKeepsLenientSuccess(t *testing.T) {
	client := &http.Client{Transport: diagnosticsTransport034(func(request *http.Request) (*http.Response, error) {
		return statusResponse043(request, http.StatusOK, `{"ok":true}`, ""), nil
	})}
	sender := &Sender{api: sdk.New("xoxb-synthetic043", sdk.OptionAPIURL("https://synthetic.example.test/"), sdk.OptionHTTPClient(client)), route: testRoute}
	progress := statusProgress043("agents.sessions.setStatus")
	run := runStatus043(context.Background(), sender, progress, nil)
	event := statusEvent043(t, progress, run)
	if run.err != nil || !run.result.Acknowledged || run.result.Failure != nil || run.result.Reason != "" || !run.result.NextRefreshAt.Equal(statusNow043.Add(gateway.AgentSessionRefresh)) {
		t.Fatalf("diagnostics replaced native lenient success or changed refresh: %+v", run.result)
	}
	for _, name := range []string{"outcome", "operation", "stage", "error_origin", "slack_code", "error_category", "http_status", "retry_after_ms", "details"} {
		if _, exists := event[name]; exists {
			t.Fatalf("successful native refresh acquired failure-only field %q", name)
		}
	}
}
