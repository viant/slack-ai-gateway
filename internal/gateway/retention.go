package gateway

import (
	"context"
	"errors"
	"time"
)

// RetentionPolicy is compiled from one integration's explicit configuration.
// Historical assignments use the same logical Name. It contains no credentials.
type RetentionPolicy struct {
	Name                                string
	Enabled                             bool
	ContentRetention, InactiveRetention time.Duration
	Interval, BatchPause, MaxRun        time.Duration
	BatchSize                           int
}

func DefaultRetentionPolicy(name string) RetentionPolicy {
	return RetentionPolicy{Name: name, ContentRetention: 7 * 24 * time.Hour,
		InactiveRetention: 60 * 24 * time.Hour, Interval: time.Hour,
		BatchPause: 100 * time.Millisecond, MaxRun: 30 * time.Second, BatchSize: 100}
}

type RetentionKind string

const (
	RetentionContent      RetentionKind = "content"
	RetentionConversation RetentionKind = "conversation"
	RetentionResume       RetentionKind = "resume"
	RetentionTechnical    RetentionKind = "technical"
)

type RetentionCursor struct {
	At time.Time
	ID int64
}

type RetentionScan struct {
	Kind   RetentionKind
	Name   string
	Cutoff time.Time
	After  RetentionCursor
	Limit  int
}

type RetentionCandidate struct {
	Kind            RetentionKind
	IntegrationName string
	IntegrationID   int64
	BindingID       int64
	JobID           int64
	Thread          PhysicalThreadKey
	At              time.Time
}

type RetentionPage struct {
	Candidates []RetentionCandidate
	Next       RetentionCursor
	More       bool
}

type RetentionResult struct {
	// Rows counts all application rows modified, including metadata and children.
	Rows int
	Done bool
}

// RetentionStore keeps discovery and mutations in the existing native Store.
// BeginRetention checks inactivity and configured owners once. Resume and
// RetentionStep never repeat that business eligibility check.
type RetentionStore interface {
	RetentionCandidates(context.Context, RetentionScan) (RetentionPage, error)
	BeginRetention(context.Context, RetentionCandidate, []RetentionPolicy, time.Time) (bool, error)
	RetentionStep(context.Context, RetentionCandidate, int, time.Time) (RetentionResult, error)
}

// ErrThreadRetiring is an expected disposition only for an operation fenced by
// durable retention state. Generic conflicts or missing records are not ignored.
var ErrThreadRetiring = errors.New("conversation context is being removed by retention")

// IsExpectedThreadRetirement never hides a failed or uncertain native storage
// completion merely because its cause also contains the retirement sentinel.
func IsExpectedThreadRetirement(err error) bool {
	var storage *StorageError
	return errors.Is(err, ErrThreadRetiring) && !errors.As(err, &storage)
}

// ThreadContextLifetime extends physical ownership over context-owned external
// work. Administrative replies and account commands retain ordinary ownership.
type ThreadContextLifetime interface {
	AcquireContext(context.Context) (context.Context, func(), error)
	RetireContext(context.Context) error
	DrainContext(context.Context) error
}

func AcquireContext(ctx context.Context, s Store) (context.Context, func(), error) {
	if lifetime, ok := s.(ThreadContextLifetime); ok {
		return lifetime.AcquireContext(ctx)
	}
	return ctx, RetainThread(s), nil
}
