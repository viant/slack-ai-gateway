package gateway

import (
	"context"
	"errors"
)

func (w Worker) handleUserAuthentication(ctx context.Context, job *GatewayJob, cause error) (bool, error) {
	var mismatch *BackendAccountMismatchError
	wrongAccount := errors.As(cause, &mismatch) && job.BackendSubmissionStartedAt.IsZero()
	required := errors.Is(cause, ErrUserAuthenticationRequired)
	unavailable := errors.Is(cause, ErrUserAuthenticationUnavailable)
	if !required && !unavailable && !wrongAccount {
		return false, nil
	}
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	if wrongAccount {
		return true, w.finishBeforeSubmission(ctx, job, func(local Store) error {
			return local.Reject(ctx, job.ID, BackendAccountMismatchReason, ReplyPart{Text: mismatch.Notice(), Format: ReplyPlain})
		})
	}
	if !w.finalSince.IsZero() && job.BackendObservationUncertainSince.Equal(w.finalSince) {
		return true, w.closeThread(ctx, job, "reconciliation_deadline")
	}
	if w.UserAuthentication == nil {
		// User mode must be completely wired before it can admit work. A
		// missing handler is a local programming/configuration error.
		return true, ErrConflict
	}
	if required {
		return true, w.UserAuthentication.RequireLogin(ctx, job)
	}
	return true, w.UserAuthentication.Unavailable(ctx, job)
}
