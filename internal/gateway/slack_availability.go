package gateway

import (
	"context"
	"log/slog"
)

// SlackAvailability is scoped to one integration. Epoch increases when an
// outage starts so even a short outage is visible to work already in progress.
type SlackAvailability interface {
	Blocked() bool
	Epoch() uint64
}

// SlackRecovery probes the actual directory methods without using cached
// results. Changes is a coalesced signal to recheck the current state.
type SlackRecovery interface {
	SlackAvailability
	Changes() <-chan struct{}
	RunRecovery(context.Context, *slog.Logger) error
}
