package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestDelivery041DiagnosticsPreserveFactsAndRedactCredentials(t *testing.T) {
	ok := false
	original := &DeliveryDiagnostics{
		Summary:  "invalid_blocks xoxb-private-slack-token",
		Messages: []string{`Invalid element at /blocks/0/type; token="quoted secret with spaces"`, "Authorization: Bearer privateBearer", "Authorization: Token privateCustomScheme\nPointer /blocks/0/type", "Cookie: a=privateCookieOne; b=privateCookieTwo"},
		Errors:   []DeliveryDiagnosticError{{Code: "invalid_blocks", Message: "password=privatePassword", Pointer: "/blocks/0/type", OK: &ok}},
		Warnings: []string{"Inspect https://name:privateURL@example.test/check?access_token=privateQuery&ok=1"},
		Receipt:  &DeliveryReceiptDiagnostics{ExpectedChannelID: "C1", MessageTS: "41.000001"},
		JSON:     &DeliveryJSONDiagnostics{Offset: 42, Struct: "reply", Field: "message", Type: "bool", Value: "string"},
	}
	safe := SafeDeliveryDiagnostics(original)
	encoded := DeliveryDiagnosticsJSON(*safe)
	for _, secret := range []string{"private-slack-token", "quoted secret with spaces", "privateBearer", "privateCustomScheme", "privateCookieOne", "privateCookieTwo", "privatePassword", "privateURL", "privateQuery"} {
		if strings.Contains(encoded, secret) {
			t.Fatalf("diagnostics retained credential %q", secret)
		}
	}
	var saved DeliveryDiagnostics
	if err := json.Unmarshal([]byte(encoded), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Version != 1 || !saved.Redacted || saved.Truncated || saved.Errors[0].Pointer != "/blocks/0/type" || saved.Receipt.MessageTS != "41.000001" || saved.JSON.Offset != 42 || *saved.Errors[0].OK {
		t.Fatalf("selected diagnostic facts lost: %+v", saved)
	}
	if !reflect.DeepEqual(safe, SafeDeliveryDiagnostics(safe)) {
		t.Fatal("redaction is not idempotent")
	}
	safe.Messages[0] = "changed"
	safe.Receipt.MessageTS = "changed"
	*safe.Errors[0].OK = true
	if original.Messages[0] == "changed" || original.Receipt.MessageTS == "changed" || *original.Errors[0].OK {
		t.Fatal("sanitizer mutated caller-owned diagnostics")
	}
	if SafeDeliveryDiagnostics(nil) != nil {
		t.Fatal("missing native diagnostics became a fictional observation")
	}
}

func TestDelivery041DiagnosticsHaveExplicitUTF8AndJSONSizeBounds(t *testing.T) {
	large := strings.Repeat("\x00\n🙂ą", 9000)
	diagnostic := DeliveryDiagnostics{Summary: large, Messages: make([]string, 32), Errors: make([]DeliveryDiagnosticError, 32)}
	for i := range diagnostic.Messages {
		diagnostic.Messages[i] = large
		diagnostic.Errors[i] = DeliveryDiagnosticError{Message: large, Pointer: large}
	}
	encoded := DeliveryDiagnosticsJSON(diagnostic)
	if len(encoded) > maxDeliveryDiagnosticBytes || !utf8.ValidString(encoded) || !json.Valid([]byte(encoded)) {
		t.Fatalf("invalid or oversized diagnostic JSON: %d bytes", len(encoded))
	}
	var decoded DeliveryDiagnostics
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Truncated || decoded.Redacted || decoded.Version != 1 || len(decoded.Errors) > 16 || len(decoded.Messages) > 16 {
		t.Fatalf("missing truncation evidence: %+v", decoded)
	}
}

func TestDelivery041LocalNonSubmissionPreservesTerminalPolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      SendErrorKind
		permanent bool
		state     string
	}{
		{"validation", SendRejected, true, "abandoned"},
		{"canceled_before_call", SendUnknown, false, "pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &delivery040Store{d: delivery040Message()}
			calls := 0
			w := &DeliveryWorker{Store: s, Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
				calls++
				return "", &SendError{Kind: tc.kind, NotSent: true, Code: tc.name, Category: tc.name, Operation: "chat.postMessage", Stage: "validation", ErrorOrigin: "local", Diagnostics: &DeliveryDiagnostics{Messages: []string{"token=private041"}}}
			})}
			_, err := w.Step(context.Background())
			var issue *DeliveryIssue
			if !errors.As(err, &issue) || issue.State != tc.state || calls != 1 {
				t.Fatalf("publication disposition changed: calls=%d issue=%+v err=%v", calls, issue, err)
			}
			if s.result.Outcome != DeliveryOutcomeNotSent || s.result.Permanent != tc.permanent || s.result.Stage != "validation" || s.result.ErrorOrigin != "local" || issue.AttemptNumber != 1 {
				t.Fatalf("incorrect local publication observation: %+v", s.result)
			}
			if strings.Contains(DeliveryDiagnosticsJSON(*s.result.Diagnostics), "private041") {
				t.Fatal("selected diagnostics bypassed redaction")
			}
		})
	}
}

type delivery041FailStore struct {
	*delivery040Store
	err error
}

func (s *delivery041FailStore) FinishDelivery(_ context.Context, _ SlackOutgoingMessage, result DeliveryResult) error {
	s.result = &result
	return s.err
}

func TestDelivery041KnownACKSurvivesReceiptTransactionFailureInLog(t *testing.T) {
	var output bytes.Buffer
	failure := &StorageError{Operation: "finish_delivery", TransactionState: "rolled_back", CompletionObserved: true, Cause: errors.New("token=privateDatabaseError")}
	s := &delivery041FailStore{delivery040Store: &delivery040Store{d: delivery040Message()}, err: failure}
	w := &DeliveryWorker{Store: s, Log: slog.New(slog.NewJSONHandler(&output, nil)), Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) { return "41.000001", nil })}
	worked, err := w.Step(context.Background())
	if !worked || !errors.Is(err, failure) {
		t.Fatalf("receipt failure lost priority: worked=%v err=%v", worked, err)
	}
	var log map[string]any
	if err := json.Unmarshal(output.Bytes(), &log); err != nil {
		t.Fatalf("expected one correlated log: %v, output=%s", err, output.String())
	}
	if log["msg"] != "delivery_receipt_persistence_failed" || log["slack_message_id"] != "41.000001" || log["outcome"] != "delivered" || log["attempt_number"] != float64(1) || log["outgoing_message_id"] != float64(s.d.ID) || log["job_id"] != float64(s.d.JobID) || log["transaction_state"] != "rolled_back" {
		t.Fatalf("known publication receipt lost: %+v", log)
	}
	if strings.Contains(output.String(), "privateDatabaseError") {
		t.Fatal("receipt log leaked the underlying database error")
	}
}

func TestDelivery041CancellationBeforeSendHasAConcreteCauseWithoutDuration(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		s := &delivery040Store{d: delivery040Message()}
		w := &DeliveryWorker{Store: s, Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
			t.Fatal("canceled preparation reached the sender")
			return "", nil
		})}
		ctx, cancel := context.WithCancel(context.Background())
		want, code := error(context.Canceled), "canceled"
		if deadline {
			cancel()
			ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			want, code = context.DeadlineExceeded, "deadline_exceeded"
		} else {
			cancel()
		}
		_, err := w.Step(ctx)
		cancel()
		if !errors.Is(err, want) || s.result == nil || s.result.Outcome != DeliveryOutcomeNotSent || s.result.Code != code || s.result.Stage != "context" || s.result.ErrorOrigin != "local" || s.result.DurationMS != nil || s.result.Permanent {
			t.Fatalf("pre-call cancellation lost known cause or invented a measurement: result=%+v err=%v", s.result, err)
		}
	}
}

func TestDelivery041UnclassifiedSenderErrorDoesNotInventOrigin(t *testing.T) {
	s := &delivery040Store{d: delivery040Message()}
	w := &DeliveryWorker{Store: s, Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
		return "", errors.New("PRIVATE-unclassified-error")
	})}
	_, _ = w.Step(context.Background())
	if s.result == nil || s.result.Outcome != DeliveryOutcomeUnknown || s.result.ErrorOrigin != "" || s.result.HTTPStatus != 0 || strings.Contains(DeliveryDiagnosticsJSON(*s.result.Diagnostics), "PRIVATE") {
		t.Fatalf("unclassified error became an invented native fact: %+v", s.result)
	}
}

func TestDelivery041PrerequisiteFailureKeepsItsNativeOperationContext(t *testing.T) {
	s := &delivery040Store{d: delivery040Message()}
	w := &DeliveryWorker{Store: s, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error {
		return WithSlackDiagnostics(ErrMetadataUnavailable, &SendError{Phase: "metadata", Operation: "users.info", Stage: "response", ErrorOrigin: "slack_api", Code: "missing_scope", Diagnostics: &DeliveryDiagnostics{Messages: []string{"token=private-policy"}}})
	}), Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
		t.Fatal("failed prerequisite reached the sender")
		return "", nil
	})}
	_, err := w.Step(context.Background())
	if !errors.Is(err, ErrMetadataUnavailable) || s.result == nil || s.result.Outcome != DeliveryOutcomeNotSent || s.result.Operation != "chat.postMessage" || s.result.Stage != "policy" || s.result.ErrorOrigin != "slack_api" || s.result.Diagnostics.Cause == nil {
		t.Fatalf("prerequisite was described as a POST failure: result=%+v err=%v", s.result, err)
	}
	cause := s.result.Diagnostics.Cause
	if cause.Operation != "users.info" || cause.Stage != "response" || cause.Phase != "metadata" || strings.Contains(DeliveryDiagnosticsJSON(*s.result.Diagnostics), "private-policy") {
		t.Fatalf("native prerequisite context lost or leaked credentials: %+v", s.result.Diagnostics)
	}
}

func TestDelivery041DeniedPrerequisitePreservesNativeDetailsAndTerminalDisposition(t *testing.T) {
	s := &delivery040Store{d: delivery040Message()}
	w := &DeliveryWorker{Store: s, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error {
		return WithSlackDiagnostics(ErrDenied, &SendError{Phase: "metadata", Operation: "conversations.info", Stage: "response", ErrorOrigin: "slack_api", Code: "channel_not_found", Category: "slack_api_error", HTTPStatus: 200, Diagnostics: &DeliveryDiagnostics{Messages: []string{"Channel unavailable"}}})
	}), Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
		t.Fatal("denied prerequisite reached the sender")
		return "", nil
	})}
	_, err := w.Step(context.Background())
	var issue *DeliveryIssue
	if !errors.As(err, &issue) || issue.State != "abandoned" || issue.Code != "channel_not_found" || s.result == nil || !s.result.Permanent || s.result.Outcome != DeliveryOutcomeNotSent || s.result.ErrorOrigin != "slack_api" || s.result.Stage != "policy" || s.result.DurationMS != nil {
		t.Fatalf("denied prerequisite lost evidence or changed its retry policy: result=%+v issue=%+v err=%v", s.result, issue, err)
	}
	if s.result.Diagnostics.Cause.Operation != "conversations.info" || len(s.result.Diagnostics.Messages) != 1 || s.result.HTTPStatus != 200 {
		t.Fatal("observed prerequisite response disappeared from receipt")
	}
}
