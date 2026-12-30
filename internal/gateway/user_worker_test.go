package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type userWorkerStore028 struct {
	Store
	job                       *GatewayJob
	binding                   *ConversationBinding
	binds, queries, completes int
	closed                    string
	rejected                  string
	notice                    []ReplyPart
}

func (s *userWorkerStore028) ClaimJob(context.Context) (*GatewayJob, error) { return s.job, nil }
func (s *userWorkerStore028) GetBinding(context.Context, ThreadKey) (*ConversationBinding, error) {
	return s.binding, nil
}
func (s *userWorkerStore028) BindJob(_ context.Context, _ int64, d Decision) (*ConversationBinding, error) {
	s.binds++
	if s.binding.Decision != d {
		return nil, ErrConflict
	}
	return s.binding, nil
}
func (s *userWorkerStore028) BeginQuery(context.Context, int64) error { s.queries++; return nil }
func (s *userWorkerStore028) Reject(_ context.Context, _ int64, reason string, parts ...ReplyPart) error {
	s.rejected, s.notice = reason, parts
	return nil
}
func (s *userWorkerStore028) Complete(context.Context, int64, string, string, []ReplyPart, ...ProtocolSnapshot) error {
	s.completes++
	return nil
}
func (s *userWorkerStore028) RecordObservation(context.Context, int64, string, time.Time) error {
	return nil
}
func (s *userWorkerStore028) CloseThread(_ context.Context, _ int64, reason string) (bool, error) {
	s.closed = reason
	return true, nil
}

type userWorkerClient028 struct {
	identities                         []ExecutionIdentity
	queryCount, readCount, createCount int
	err                                error
}

func (b *userWorkerClient028) ForIdentity(_ context.Context, id ExecutionIdentity) (AgentlyClient, error) {
	b.identities = append(b.identities, id)
	return b, nil
}
func (b *userWorkerClient028) CreateConversation(context.Context, CreateConversationInput) (string, error) {
	b.createCount++
	return "", errors.New("unexpected create")
}
func (b *userWorkerClient028) Query(_ context.Context, q Query, _ func(Turn) error) (Turn, error) {
	b.queryCount++
	return Turn{ID: q.MessageID, State: "completed", Content: "reply"}, b.err
}
func (b *userWorkerClient028) ReadTurn(_ context.Context, _ string, id string, _ func(Turn) error) (Turn, error) {
	b.readCount++
	return Turn{ID: id, State: "completed", Content: "reply"}, b.err
}

func workerUserFixture028(t *testing.T) (Worker, *userWorkerStore028, *userWorkerClient028, *userAuthentication028) {
	t.Helper()
	auth := &userAuthentication028{principals: map[string]string{"alice": "backend-alice"}, errors: map[string]error{}}
	p, m, _ := userPolicy028(t, auth)
	j := &GatewayJob{ID: 42, Message: m, GatewayRequestID: "request-42", State: "processing"}
	b := &ConversationBinding{ID: 8, ThreadKey: m.ThreadKey, Decision: Decision{Mode: "slack_user", PrincipalID: "backend-alice", OwnerID: "alice"}, ConversationID: "conversation", State: "ready"}
	s := &userWorkerStore028{job: j, binding: b}
	client := &userWorkerClient028{}
	return Worker{Store: s, Policy: p, Clients: client, UserAuthentication: auth}, s, client, auth
}

func TestUserWorkerRequiresLoginBeforeAnyBackendSideEffect(t *testing.T) {
	for _, cause := range []error{ErrUserAuthenticationRequired, ErrUserAuthenticationUnavailable} {
		t.Run(cause.Error(), func(t *testing.T) {
			w, s, b, a := workerUserFixture028(t)
			s.binding = nil
			a.errors["alice"] = cause
			worked, err := w.Step(context.Background())
			if err != nil || !worked {
				t.Fatalf("user-scoped failure escaped worker: %v", err)
			}
			if len(b.identities) != 0 || b.createCount != 0 || b.queryCount != 0 || s.binds != 0 || s.closed != "" {
				t.Fatal("authentication failure reached backend or closed conversation")
			}
			if cause == ErrUserAuthenticationRequired && len(a.required) != 1 || cause == ErrUserAuthenticationUnavailable && len(a.unavailable) != 1 {
				t.Fatal("wrong user-auth disposition")
			}
		})
	}
}

type deferredUserStore struct {
	*userWorkerStore028
	retryAt time.Time
}

func (s *deferredUserStore) DeferSlackAuthorization(_ context.Context, jobID int64, claim int, at time.Time) error {
	if jobID != s.job.ID || claim != s.job.ClaimCount {
		return ErrConflict
	}
	s.retryAt = at
	return nil
}

func TestUserWorkerRechecksDMIdentityAfterSlackTimeout(t *testing.T) {
	w, s, client, auth := workerUserFixture028(t)
	store := &deferredUserStore{userWorkerStore028: s}
	w.Store = store
	s.job.ClaimCount = 1
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Minute)
	directory := w.Policy.(UserPolicy).Directory.(*policyDirectory)
	timeout := NewSlackFailure("bot", "metadata", ErrMetadataUnavailable)
	timeout.Operation, timeout.Category = "conversations.info", "timeout"
	directory.channelErr = timeout
	start := time.Now()
	if _, err := w.Step(t.Context()); err != nil || store.retryAt.Before(start.Add(StatusRetry)) || s.closed != "" {
		t.Fatalf("DM observation was not deferred: retry=%v closed=%q err=%v", store.retryAt, s.closed, err)
	}
	// The next lookup succeeds, but no longer confirms the original peer.
	directory.channelErr = nil
	directory.channel.PeerID = "bob"
	s.job.ClaimCount++
	if _, err := w.Step(t.Context()); err != nil || s.closed != "policy_denied" {
		t.Fatalf("changed DM membership was not enforced: closed=%q err=%v", s.closed, err)
	}
	if len(auth.resolves) != 0 || len(client.identities) != 0 || len(auth.required) != 0 {
		t.Fatal("an unauthorized DM reached the linked account")
	}
}

func TestUserWorkerPreservesSubmittedRequestAcrossRelogin(t *testing.T) {
	w, s, b, a := workerUserFixture028(t)
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Hour)
	s.job.BackendObservationUncertainSince = time.Now().Add(-time.Minute)
	since := s.job.BackendObservationUncertainSince
	b.err = ErrUserAuthenticationRequired
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(a.required) != 1 || b.readCount != 1 || b.queryCount != 0 || s.closed != "" || s.completes != 0 {
		t.Fatal("session loss replayed or ended an existing request")
	}
	if !s.job.BackendObservationUncertainSince.Equal(since) {
		t.Fatal("authentication loss renewed uncertainty deadline")
	}
	b.err = nil
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.readCount != 2 || b.queryCount != 0 || b.createCount != 0 || s.completes != 1 {
		t.Fatal("same-identity login did not resume the existing execution")
	}
	for _, identity := range b.identities {
		if identity.PrincipalID != "backend-alice" || identity.SlackUserID != "alice" {
			t.Fatalf("wrong credential owner: %+v", identity)
		}
	}
}

func TestUserWorkerExpiredUncertaintyClosesWithoutRenewingLogin(t *testing.T) {
	w, s, _, a := workerUserFixture028(t)
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Hour)
	s.job.BackendObservationUncertainSince = time.Now().Add(-21 * time.Minute)
	a.errors["alice"] = ErrUserAuthenticationRequired
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.closed != "reconciliation_deadline" || len(a.required) != 0 {
		t.Fatal("expired reconciliation created another login interval")
	}
}

func TestUserWorkerNewQueryCarriesBothCredentialIdentifiers(t *testing.T) {
	w, s, b, _ := workerUserFixture028(t)
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.queries != 1 || b.queryCount != 1 || b.readCount != 0 || s.completes != 1 {
		t.Fatal("healthy individual query did not complete")
	}
	if len(b.identities) != 1 || b.identities[0] != (ExecutionIdentity{PrincipalID: "backend-alice", SlackUserID: "alice"}) {
		t.Fatal("query selected credentials by subject alone")
	}
}

func TestUserWorkerConfirmedIdentityDenialClosesOnlyTheThread(t *testing.T) {
	w, s, b, a := workerUserFixture028(t)
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Minute)
	b.err = ErrDenied
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatalf("individual identity denial became a fatal integration error: %v", err)
	}
	if s.closed != "policy_denied" || b.readCount != 1 || b.queryCount != 0 || len(a.required) != 0 || s.completes != 0 {
		t.Fatal("confirmed identity denial was retried, replayed or treated as missing login")
	}
}

func TestUserWorkerAccountMismatchRejectsOnlyUnsubmittedPrompt(t *testing.T) {
	for _, atClient := range []bool{false, true} {
		t.Run(fmt.Sprintf("client=%t", atClient), func(t *testing.T) {
			w, s, b, a := workerUserFixture028(t)
			if atClient {
				b.err = &BackendAccountMismatchError{ExpectedPrincipalID: "backend-alice", ActualPrincipalID: "backend-other"}
				// This failure must occur while obtaining the client, before Query.
				w.Clients = mismatchClientFactory{err: b.err}
			} else {
				a.principals["alice"] = "backend-other"
			}
			if _, err := w.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if s.rejected != BackendAccountMismatchReason || len(s.notice) != 1 || s.notice[0].Format != ReplyPlain || !strings.Contains(s.notice[0].Text, "backend-alice") || !strings.Contains(s.notice[0].Text, "backend-other") {
				t.Fatal("account mismatch lost its independent explanation")
			}
			if s.closed != "" || b.queryCount != 0 || b.createCount != 0 || len(a.required) != 0 || s.binding.PrincipalID != "backend-alice" {
				t.Fatal("account mismatch changed the conversation or submitted work")
			}
			// A later prompt under the original account may reuse the binding.
			w.Clients = b
			b.err = nil
			a.principals["alice"] = "backend-alice"
			next := *s.job
			next.ID++
			next.GatewayRequestID = "next-request"
			s.job = &next
			if _, err := w.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if b.queryCount != 1 || s.completes != 1 {
				t.Fatal("returning to the original account could not continue")
			}
		})
	}
}

type mismatchClientFactory struct{ err error }

func (f mismatchClientFactory) ForIdentity(context.Context, ExecutionIdentity) (AgentlyClient, error) {
	return nil, f.err
}

func TestUserWorkerGenericDenialDoesNotDiscloseAccounts(t *testing.T) {
	w, s, b, a := workerUserFixture028(t)
	a.errors["alice"] = ErrDenied
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.rejected != "policy_denied" || len(s.notice) != 0 || b.queryCount != 0 {
		t.Fatal("generic denial disclosed account information")
	}
}

func TestUserWorkerSubmittedAccountMismatchKeepsExistingClosurePolicy(t *testing.T) {
	w, s, b, a := workerUserFixture028(t)
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Minute)
	a.principals["alice"] = "backend-other"
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.closed != "policy_denied" || s.rejected != "" || len(s.notice) != 0 || b.queryCount != 0 {
		t.Fatal("submitted work was treated as a new unsent prompt")
	}
}
