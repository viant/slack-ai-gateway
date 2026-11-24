package gateway

import "fmt"

const BackendAccountMismatchReason = "backend_account_mismatch"

// BackendAccountMismatchError describes a confirmed change of the linked
// backend subject, after the original Slack author has passed admission.
type BackendAccountMismatchError struct {
	ExpectedPrincipalID string
	ActualPrincipalID   string
}

func (e *BackendAccountMismatchError) Error() string {
	return "backend account differs from thread owner"
}
func (e *BackendAccountMismatchError) Unwrap() error { return ErrDenied }

func (e *BackendAccountMismatchError) Notice() string {
	return fmt.Sprintf("This thread was started using the account %q. You are currently signed in as %q.\n\nYour question was not submitted. Start a new Slack thread using your current account, or sign in with the original account to continue here.", e.ExpectedPrincipalID, e.ActualPrincipalID)
}
