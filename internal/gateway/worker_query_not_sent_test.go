package gateway

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type queryProofStore struct {
	*userWorkerStore028
	proof     *QueryNotSentProof
	polls     int
	rejectErr error
}

func (s *queryProofStore) RejectUnsubmittedQuery(ctx context.Context, proof QueryNotSentProof, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.proof, s.rejected = &proof, reason
	return s.rejectErr
}

func (s *queryProofStore) SchedulePoll(context.Context, int64, time.Time) error {
	s.polls++
	return nil
}

type cancelQueryClient struct {
	*userWorkerClient028
	cancel context.CancelFunc
}

func (c *cancelQueryClient) ForIdentity(context.Context, ExecutionIdentity) (AgentlyClient, error) {
	return c, nil
}

func (c *cancelQueryClient) Query(context.Context, Query, func(Turn) error) (Turn, error) {
	c.cancel()
	return Turn{}, errors.Join(ErrQueryNotSent, context.Canceled)
}

func TestWorkerFreshQueryProofUsesClaimAndBoundIdentity(t *testing.T) {
	for _, cause := range []error{ErrBackendUnavailable, ErrDenied, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			w, original, client, _ := workerUserFixture028(t)
			s := &queryProofStore{userWorkerStore028: original}
			s.job.ClaimCount = 7
			w.Store, w.UserAuthentication = s, nil
			client.err = errors.Join(ErrQueryNotSent, cause)
			if _, err := w.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			want := &QueryNotSentProof{JobID: s.job.ID, GatewayRequestID: s.job.GatewayRequestID, ClaimCount: 7,
				ThreadKey: s.job.ThreadKey, Decision: s.binding.Decision,
				ConversationBindingID: s.binding.ID, ConversationID: s.binding.ConversationID}
			if !reflect.DeepEqual(s.proof, want) || s.closed != "" || s.polls != 0 || s.completes != 0 || client.queryCount != 1 {
				t.Fatalf("fresh proof disposition: proof=%+v want=%+v closed=%s polls=%d", s.proof, want, s.closed, s.polls)
			}
			wantReason := "backend_unavailable"
			if errors.Is(cause, ErrDenied) {
				wantReason = "policy_denied"
			}
			if s.rejected != wantReason || s.job.BackendSubmissionStartedAt.IsZero() {
				t.Fatal("wrong rejection or local durable snapshot was cleared before storage confirmed it")
			}
		})
	}
}

func TestWorkerUnsentQueryCleanupSurvivesCanceledAttempt(t *testing.T) {
	w, original, inner, _ := workerUserFixture028(t)
	s := &queryProofStore{userWorkerStore028: original}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Store, w.UserAuthentication = s, nil
	w.Clients = &cancelQueryClient{userWorkerClient028: inner, cancel: cancel}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil || s.proof == nil || s.closed != "" || s.polls != 0 {
		t.Fatal("canceled preflight did not use a fresh persistence context")
	}
}

func TestWorkerAttachmentCannotMintUnsubmittedQueryProof(t *testing.T) {
	w, original, client, auth := workerUserFixture028(t)
	s := &queryProofStore{userWorkerStore028: original}
	w.Store = s
	s.job.BackendSubmissionStartedAt = time.Now().Add(-time.Minute)
	// Even an erroneous adapter marker during observation cannot authorize a reset.
	client.err = errors.Join(ErrQueryNotSent, ErrUserAuthenticationUnavailable)
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.proof != nil || s.job.QueryNotSent != nil || client.readCount != 1 || client.queryCount != 0 || len(auth.unavailable) != 1 {
		t.Fatal("read-only attachment was promoted to fresh Query evidence")
	}
}

func TestWorkerQueryWithoutProofKeepsReconciliation(t *testing.T) {
	w, original, client, _ := workerUserFixture028(t)
	s := &queryProofStore{userWorkerStore028: original}
	w.Store, w.UserAuthentication = s, nil
	client.err = errors.New("transport failed after dispatch")
	if _, err := w.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.proof != nil || s.polls != 1 || s.closed != "" || s.job.BackendObservationUncertainSince.IsZero() {
		t.Fatal("unproven failure lost conservative reconciliation")
	}
}

func TestWorkerLateQueryProofDoesNotStopRuntimeOrTouchNewerWork(t *testing.T) {
	for _, failure := range []error{ErrConflict, errors.New("persistence failed")} {
		t.Run(failure.Error(), func(t *testing.T) {
			w, original, client, _ := workerUserFixture028(t)
			s := &queryProofStore{userWorkerStore028: original, rejectErr: failure}
			w.Store, w.UserAuthentication = s, nil
			client.err = errors.Join(ErrQueryNotSent, ErrBackendUnavailable)
			_, err := w.Step(context.Background())
			if errors.Is(failure, ErrConflict) && err != nil || !errors.Is(failure, ErrConflict) && !errors.Is(err, failure) {
				t.Fatalf("late result or persistence error disposition: %v", err)
			}
			if s.proof == nil || s.polls != 0 || s.closed != "" || s.completes != 0 {
				t.Fatal("rejected proof changed or retried current work")
			}
		})
	}
}
