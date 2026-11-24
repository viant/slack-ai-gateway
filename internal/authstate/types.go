// Package authstate defines the private durable account-link contract. It
// contains opaque Agently session IDs, never IdP access or refresh tokens.
package authstate

import (
	"context"
	"errors"
	"time"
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

type RequireRequest struct {
	Reason      string
	JobID       int64
	SlackUserID string
	TicketHash  string
	NoticeText  string
	ExpiresAt   time.Time
}

type Selector struct {
	TicketHash string
	StateHash  string
}

// Store is already scoped to one recorded backend integration assignment.
// RequireUserAuth returns nil for terminal work or when the same episode still
// has an actionable invitation. Reconciliation can replace unusable invitations.
// Callback transitions are single-use and never hold a database transaction
// across HTTP requests. FinishLogin uses the attempt's captured session revision.
type Store interface {
	UserSession(context.Context, string) (*Session, error)
	RequireUserAuth(context.Context, RequireRequest) (*Attempt, error)
	LoginAttempt(context.Context, Selector) (*Attempt, error)
	ClaimLogin(context.Context, int64, string) (*Attempt, error)
	SetLoginState(context.Context, int64, string, string) error
	ConsumeLogin(context.Context, string, string) (*Attempt, error)
	FinishLogin(context.Context, int64, int64, string, string, string) error
	FailLogin(context.Context, int64) error
	MarkSessionRequired(context.Context, int64, int64) error
}
