// Package authstate defines the private durable account-link contract. It
// contains opaque Agently session IDs, never IdP access or refresh tokens.
package authstate

import (
	"context"
	"errors"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var ErrInvalidAttempt = errors.New("login attempt is invalid, expired or already used")

type Session struct {
	ID, IntegrationID    int64
	SlackUserID          string
	SlackUserDisplayName string
	PrincipalID          string
	SessionValue         string
	State                string
	Revision             int64
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

type Attempt struct {
	ID              int64
	SessionID       int64
	JobID           int64
	SessionRevision int64
	TicketHash      string
	StateHash       string
	BrowserHash     string
	State           string
	ExpiresAt       time.Time
	CreatedAt       time.Time
	UpdatedAt       time.Time
	Session         *Session
}

// LoginStatus is the safe description of the current sign-in attempt.
// It deliberately contains neither browser bindings nor ticket/state hashes.
type LoginStatus struct {
	State     string
	ExpiresAt time.Time
}

type AccountSnapshot struct {
	Session *Session
	Attempt *LoginStatus
}

// RequireResult describes the durable result of requiring authentication.
// A ready Session without Attempt is a callback that won before issuance.
type RequireResult struct {
	Session *Session
	Attempt *Attempt
}

type RequireRequest struct {
	Reason           string
	JobID            int64
	SlackUserID      string
	TicketHash       string
	NoticeText       string
	ExpiresAt        time.Time
	ExpectedRevision *int64
	// CreationNotSent releases only the current, proven undispatched creation.
	// It is trusted worker evidence, never a browser callback parameter.
	CreationNotSent bool `json:"-"`
	// QueryNotSent is fresh invocation evidence, never recovered from a row or
	// accepted from a browser callback or other external request.
	QueryNotSent *gateway.QueryNotSentProof `json:"-"`
}

type Selector struct {
	TicketHash string
	StateHash  string
}

// Store is already scoped to one recorded backend integration assignment.
// RequireUserAuth returns nil for terminal work. Unsubmitted prompts and
// explicit account login atomically replace unfinished invitations. Observed
// submitted work reuses actionable attempts; deliberate logout remains passive
// there. A created invitation or already-ready callback winner returns its
// durable session. Only explicit account login uses the caller revision fence.
// Reconciliation outside deliberate logout can renew unusable invitations.
// Callback transitions are single-use and never hold a database transaction
// across HTTP requests. FinishLogin uses the attempt's captured session revision.
type Store interface {
	UserSession(context.Context, string) (*Session, error)
	AccountSnapshot(context.Context, string) (*AccountSnapshot, error)
	RequireUserAuth(context.Context, RequireRequest) (*RequireResult, error)
	LoginAttempt(context.Context, Selector) (*Attempt, error)
	ClaimLogin(context.Context, int64, string) (*Attempt, error)
	SetLoginState(context.Context, int64, string, string) error
	ConsumeLogin(context.Context, string, string) (*Attempt, error)
	FinishLogin(context.Context, int64, int64, string, string, string) error
	FailLogin(context.Context, int64) error
	MarkSessionRequired(context.Context, int64, int64) error
	FinishAccount(context.Context, int64, string) error
	SignOut(context.Context, int64) (*Session, error)
}
