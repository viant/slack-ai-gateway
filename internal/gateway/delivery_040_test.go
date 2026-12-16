package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type delivery040Store struct {
	Store
	d             SlackOutgoingMessage
	claimed       bool
	metadataError error
	result        *DeliveryResult
}

func (s *delivery040Store) ClaimDelivery(context.Context) (*SlackOutgoingMessage, error) {
	if s.claimed {
		return nil, nil
	}
	s.claimed = true
	d := s.d
	return &d, nil
}
func (s *delivery040Store) GetDeliveryContext(context.Context, SlackOutgoingMessage) (*DeliveryContext, error) {
	return &DeliveryContext{ConversationBinding: &ConversationBinding{ConversationID: "original"}}, s.metadataError
}
func (s *delivery040Store) FinishDelivery(_ context.Context, claimed SlackOutgoingMessage, result DeliveryResult) error {
	if claimed.ID != s.d.ID || claimed.Attempts != s.d.Attempts {
		return ErrConflict
	}
	s.result = &result
	return nil
}

type delivery040Sender func(context.Context, SlackOutgoingMessage) (string, error)

func (s delivery040Sender) Send(ctx context.Context, d SlackOutgoingMessage) (string, error) {
	return s(ctx, d)
}

type delivery040Policy func(context.Context, DeliveryContext, bool) error

func (p delivery040Policy) AuthorizeDelivery(ctx context.Context, d DeliveryContext, fresh bool) error {
	return p(ctx, d, fresh)
}

func delivery040Message() SlackOutgoingMessage {
	return SlackOutgoingMessage{ID: 40, JobID: 4, Attempts: 1, Kind: DeliveryResponse, Format: ReplyMarkdown, Text: strings.Repeat("ą🙂 response paragraph.\n\n", 250)}
}

func TestDelivery040PersistsEachObservedOutcomeWithoutWorkerRetries(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		attempt     int
		outcome     DeliveryOutcome
		replacement bool
		rateLimited bool
		fatal       bool
	}{
		{name: "success_on_third_claim", attempt: 3, outcome: DeliveryOutcomeDelivered},
		{name: "unknown", err: errors.New("PRIVATE upstream URL and credential"), attempt: 1, outcome: DeliveryOutcomeUnknown},
		{name: "format", err: &SendError{Kind: SendRejected, Code: "invalid_blocks_format"}, attempt: 1, outcome: DeliveryOutcomeRejected, replacement: true},
		{name: "length", err: &SendError{Kind: SendRejected, Code: "msg_blocks_too_long"}, attempt: 1, outcome: DeliveryOutcomeRejected, replacement: true},
		{name: "length_last_attempt", err: &SendError{Kind: SendRejected, Code: "msg_too_long"}, attempt: 3, outcome: DeliveryOutcomeRejected, replacement: true},
		{name: "rate_limit", err: &SendError{Kind: SendRateLimited, RetryAfter: time.Hour, HTTPStatus: 429}, attempt: 1, outcome: DeliveryOutcomeRejected, rateLimited: true},
		{name: "credentials", err: &SendError{Kind: SendCredentials, Code: "invalid_auth"}, attempt: 1, outcome: DeliveryOutcomeRejected, fatal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &delivery040Store{d: delivery040Message()}
			s.d.Attempts = tc.attempt
			var calls int
			w := &DeliveryWorker{Store: s, DisplayName: "Support", ConversationURL: func(id string) string { return "https://example.test/conversation/" + id }, Sender: delivery040Sender(func(_ context.Context, d SlackOutgoingMessage) (string, error) {
				calls++
				if d.Text != s.d.Text || d.Format != s.d.Format {
					t.Fatal("worker changed the payload before a native receipt")
				}
				if tc.err == nil {
					return "40.000001", nil
				}
				return "", tc.err
			})}
			prepared, err := w.Prepare(context.Background(), s)
			if err != nil || prepared == nil {
				t.Fatalf("prepare: %v", err)
			}
			result := prepared.Send(context.Background())
			if calls != 1 || s.result != nil {
				t.Fatal("send retried or wrote a receipt outside the owner")
			}
			if err := result.Commit(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			observed := s.result
			if observed == nil || observed.Outcome != tc.outcome || observed.DurationMS == nil || *observed.DurationMS < 0 || observed.FinishedAt.IsZero() || (observed.Replacement != nil) != tc.replacement {
				t.Fatalf("incorrect observed receipt: %+v", observed)
			}
			if tc.rateLimited {
				if !observed.RateLimitedUntil.Equal(result.NotBefore) || observed.RateLimitedUntil.Before(observed.FinishedAt.Add(time.Hour)) {
					t.Fatal("actual Retry-After did not retain the physical-bot cooldown")
				}
			} else if !observed.RateLimitedUntil.IsZero() || result.NotBefore.After(observed.FinishedAt) {
				t.Fatal("ordinary row backoff became a physical-bot cooldown")
			}
			var credentials *SendError
			if tc.fatal && (!errors.As(result.Err, &credentials) || credentials.Kind != SendCredentials) {
				t.Fatal("credential failure stopped being fatal after its receipt")
			}
			var issue *DeliveryIssue
			if errors.As(result.Err, &issue) {
				want := "pending"
				if tc.replacement {
					want = "skipped"
				} else if tc.attempt >= MaxDeliveryAttempts || tc.outcome == DeliveryOutcomeRejected {
					want = "abandoned"
				}
				if issue.State != want {
					t.Fatalf("diagnostic state=%q, want durable disposition %q", issue.State, want)
				}
			}
			if strings.Contains(fmt.Sprintf("%+v", observed), "PRIVATE") {
				t.Fatal("receipt retained an unsanitized upstream error")
			}
			if observed.FailureNotice == nil || !strings.Contains(observed.FailureNotice.Text, "https://example.test/conversation/original") {
				t.Fatal("receipt could not atomically create the existing-conversation notice")
			}
		})
	}
}

func TestDelivery040FinalizesExhaustedWorkWithoutHTTPDespiteMetadataFailure(t *testing.T) {
	s := &delivery040Store{d: delivery040Message(), metadataError: errors.New("PRIVATE metadata unavailable")}
	s.d.FinalizeOnly, s.d.Attempts, s.d.ContextOwned = true, MaxDeliveryAttempts, true
	w := &DeliveryWorker{Store: s, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error {
		t.Fatal("legacy finalization performed policy HTTP")
		return nil
	})}
	worked, err := w.Step(context.Background())
	if !worked || err != nil || s.result == nil || s.result.Outcome != DeliveryOutcomeNotSent || s.result.Code != "budget_exhausted" || s.result.DurationMS != nil || s.result.FailureNotice == nil {
		t.Fatalf("legacy finalization required HTTP or lost its disposition: worked=%v result=%+v err=%v", worked, s.result, err)
	}
}

type delivery040FinalizationStore struct {
	*delivery040Store
	t                    *testing.T
	insideOwner, removed bool
	finishCalls          int
	finishError          error
}

func (s *delivery040FinalizationStore) InThread(_ context.Context, fn func(Store) error) error {
	s.insideOwner = true
	defer func() { s.insideOwner = false }()
	return fn(s)
}

func (s *delivery040FinalizationStore) FinishDelivery(ctx context.Context, d SlackOutgoingMessage, result DeliveryResult) error {
	if !s.insideOwner {
		s.t.Fatal("local finalization escaped its existing owner command")
	}
	s.finishCalls++
	if s.removed {
		return ErrConflict
	}
	if s.finishError != nil {
		return s.finishError
	}
	return s.delivery040Store.FinishDelivery(ctx, d, result)
}

func TestDelivery040FinalizationCommitsDuringPrepareBeforeRetentionCanRemoveTarget(t *testing.T) {
	s := &delivery040FinalizationStore{delivery040Store: &delivery040Store{d: delivery040Message()}, t: t}
	s.d.FinalizeOnly, s.d.ContextOwned, s.d.State = true, true, "failed"
	w := &DeliveryWorker{Store: s}
	var prepared *PreparedOutbound
	if err := InThread(context.Background(), s, func(local Store) error {
		var err error
		prepared, err = w.Prepare(context.Background(), local)
		if err == nil && (s.result == nil || s.finishCalls != 1) {
			t.Fatal("Prepare returned before the final disposition was durable")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if prepared == nil || prepared.ContextOwned || s.result.FinishedAt.IsZero() {
		t.Fatal("local finalization retained external work or lost its observation time")
	}
	s.removed = true // Retention may remove the target after the owner returns.
	for range 2 {
		result := prepared.Send(context.Background())
		if result.Err != nil || !result.NotBefore.IsZero() {
			t.Fatal("completed local work prepared another external operation")
		}
		if err := result.Commit(context.Background(), s); err != nil {
			t.Fatalf("no-op receipt depended on a removed target: %v", err)
		}
	}
	if s.finishCalls != 1 {
		t.Fatal("deferred receipt repeated the completed local mutation")
	}
}

func TestDelivery040FinalizationDoesNotHideNativeFailure(t *testing.T) {
	s := &delivery040FinalizationStore{delivery040Store: &delivery040Store{d: delivery040Message()}, t: t, finishError: ErrConflict}
	s.d.FinalizeOnly = true
	w := &DeliveryWorker{Store: s}
	var prepared *PreparedOutbound
	err := InThread(context.Background(), s, func(local Store) error {
		var err error
		prepared, err = w.Prepare(context.Background(), local)
		return err
	})
	if !errors.Is(err, ErrConflict) || prepared != nil || s.result != nil || s.finishCalls != 1 {
		t.Fatalf("native failure was ignored or prepared external work: prepared=%v calls=%d err=%v", prepared, s.finishCalls, err)
	}
}

type delivery040LeaseStore struct{ *delivery040Store }

func (*delivery040LeaseStore) AcquireContext(context.Context) (context.Context, func(), error) {
	return nil, nil, ErrThreadRetiring
}
func (*delivery040LeaseStore) RetireContext(context.Context) error { return nil }
func (*delivery040LeaseStore) DrainContext(context.Context) error  { return nil }

func TestDelivery040ContextLeaseFailureUsesKnownNotSentReceipt(t *testing.T) {
	s := &delivery040LeaseStore{delivery040Store: &delivery040Store{d: delivery040Message()}}
	s.d.ContextOwned = true
	w := &DeliveryWorker{Store: s, Policy: delivery040Policy(func(context.Context, DeliveryContext, bool) error {
		t.Fatal("context lease failure reached policy HTTP")
		return nil
	})}
	worked, err := w.Step(context.Background())
	if !worked || !errors.Is(err, ErrThreadRetiring) || s.result == nil || s.result.Outcome != DeliveryOutcomeNotSent || s.result.DurationMS != nil {
		t.Fatalf("known unsent delivery remained stranded: worked=%v result=%+v err=%v", worked, s.result, err)
	}
}
