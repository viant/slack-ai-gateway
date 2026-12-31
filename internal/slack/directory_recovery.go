package slack

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var _ gateway.SlackRecovery = (*Directory)(nil)

// One directory belongs to one Slack app and workspace. The two methods have
// independent server cooldowns and probe schedules. Only the recovery owner
// may clear an outage, even when an earlier GET completes successfully.
type directoryMethod struct {
	generation uint64
	retryAt    time.Time
	outage     *directoryOutage
	wake       chan struct{}
}

type directoryOutage struct {
	id, category string
	failures     int
	next         time.Time
}

// EnableRecovery lets the runtime install the gate before starting any readers.
// Standalone directory clients only enforce Slack's own Retry-After.
func (d *Directory) EnableRecovery() {
	d.mu.Lock()
	d.recoveryEnabled = true
	d.mu.Unlock()
}

func (d *Directory) Blocked() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.blockedLocked()
}

func (d *Directory) blockedLocked() bool {
	return d.methods[channelMethod].outage != nil || d.methods[userMethod].outage != nil
}

func (d *Directory) Epoch() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.epoch
}

func (d *Directory) Changes() <-chan struct{} { return d.changes }

func (d *Directory) notifyChange() {
	select {
	case d.changes <- struct{}{}:
	default:
	}
}

// This runs below the per-object authorization cache. A cache hit, a waiter on
// another caller's GET, or a locally deferred read never counts as a failure.
func directoryLookup[T any](ctx context.Context, d *Directory, method, id string, fetch func(context.Context, string) (T, error)) (T, error) {
	state := d.methods[method]
	d.mu.Lock()
	generation, blocked, wait := state.generation, state.outage != nil, time.Until(state.retryAt)
	d.mu.Unlock()
	if blocked || wait > 0 {
		var zero T
		failure := metadataFailure(method, gateway.ErrMetadataUnavailable, "circuit_open", "", 0)
		failure.Stage, failure.ErrorOrigin = "policy", "local"
		if wait > 0 {
			failure.Category, failure.RetryAfter = "rate_limited", wait
		}
		return zero, failure
	}
	value, err := fetch(ctx, id)
	if failure := sharedDirectoryFailure(err); failure != nil && ctx.Err() == nil && failure.Category != "canceled" {
		d.beginOutage(state, generation, id, failure.Category)
	}
	return value, err
}

func (d *Directory) beginOutage(state *directoryMethod, generation uint64, id, category string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	// Only the first failed GET from this generation may open the circuit.
	// Late results from the same batch are stale even after recovery.
	if !d.recoveryEnabled || state.generation != generation {
		return
	}
	alreadyBlocked := d.blockedLocked()
	state.generation++
	state.outage = &directoryOutage{id: id, category: category, failures: 1, next: time.Now().Add(directoryProbeDelay(1))}
	if !alreadyBlocked {
		d.epoch++
		d.notifyChange()
	}
	select {
	case state.wake <- struct{}{}:
	default:
	}
}

func sharedDirectoryFailure(err error) *gateway.SlackFailure {
	var failure *gateway.SlackFailure
	if !gateway.IsTransientSlack(err) || !errors.As(err, &failure) || failure.ErrorOrigin == "local" ||
		failure.Category == "incomplete_metadata" || failure.Code == "external_channel_migrating" {
		return nil
	}
	return failure
}

func directoryProbeDelay(failures int) time.Duration {
	delay := 5 * time.Minute
	switch failures {
	case 1:
		return 30 * time.Second
	case 2:
		delay = time.Minute
	case 3:
		delay = 2 * time.Minute
	}
	return delay - time.Duration(rand.Int64N(int64(delay/20)+1))
}

// RunRecovery owns one cancellable probe loop per method. No job, scheduler
// slot, delivery permit or database connection is held while probing.
func (d *Directory) RunRecovery(ctx context.Context, log *slog.Logger) error {
	d.mu.Lock()
	if d.running {
		d.mu.Unlock()
		return errors.New("Slack directory recovery is already running")
	}
	d.running, d.recoveryEnabled = true, true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.running = false
		d.mu.Unlock()
	}()
	if log == nil {
		log = slog.Default()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, len(d.methods))
	for method, state := range d.methods {
		go func() { done <- d.recoverMethod(ctx, log.With("operation", method), method, state) }()
	}
	var result error
	for range d.methods {
		if err := <-done; err != nil && result == nil {
			result = err
			cancel()
		}
	}
	return result
}

func (d *Directory) recoverMethod(ctx context.Context, log *slog.Logger, method string, state *directoryMethod) error {
	for ctx.Err() == nil {
		d.mu.Lock()
		outage := state.outage
		d.mu.Unlock()
		if outage == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-state.wake:
				continue
			}
		}
		if outage.failures == 1 {
			log.Warn("slack_api_degraded", "category", outage.category, "retry_at", d.probeTime(state, outage))
		}
		// A concurrent GET may extend the server floor after the first failure.
		for {
			wait := time.Until(d.probeTime(state, outage))
			if wait <= 0 {
				break
			}
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		// Use the exact target of the failing request without populating any
		// cached authorization. Every pending job verifies its own target.
		var err error
		if method == channelMethod {
			_, err = d.fetchChannel(ctx, outage.id)
		} else {
			_, err = d.fetchUser(ctx, outage.id)
		}
		if ctx.Err() != nil {
			return nil
		}
		if failure := sharedDirectoryFailure(err); failure != nil {
			outage.failures++
			outage.next = time.Now().Add(directoryProbeDelay(outage.failures))
			event := "slack_api_recovery_attempt"
			if outage.failures == 2 {
				event = "slack_api_unavailable"
			}
			log.Warn(event, "attempt", outage.failures-1, "category", failure.Category, "retry_at", d.probeTime(state, outage))
			continue
		}
		if err != nil && !errors.Is(err, gateway.ErrDenied) && !gateway.IsTransientSlack(err) {
			return err
		}
		// A target-specific refusal also proves that this method is reachable.
		d.mu.Lock()
		state.outage = nil
		if !d.blockedLocked() {
			d.notifyChange()
		}
		d.mu.Unlock()
		log.Info("slack_api_recovered", "attempt", outage.failures)
	}
	return nil
}

func (d *Directory) probeTime(state *directoryMethod, outage *directoryOutage) time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	if state.retryAt.After(outage.next) {
		return state.retryAt
	}
	return outage.next
}
