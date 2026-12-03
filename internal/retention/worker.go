// Package retention schedules bounded maintenance through the gateway Store.
// It does not own a connection pool, transaction, transport or backend client.
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
)

type budget struct {
	reset      time.Time
	notBefore  time.Time
	used       time.Duration
	rows       int
	storeCalls int
}

// Exhausting a shared portion yields to the scheduler without finishing the
// candidate or treating the yield as a storage failure.
var errPortionYield = errors.New("retention portion exhausted")

type lane struct {
	policy     gateway.RetentionPolicy
	kind       gateway.RetentionKind
	next       time.Time
	budget     *budget
	after      gateway.RetentionCursor
	cutoff     time.Time
	page       []gateway.RetentionCandidate
	more       bool
	current    *gateway.RetentionCandidate
	retired    bool
	removed    bool
	single     bool
	failures   uint
	rows       int
	storeCalls int
}

func (l *lane) canCall(ctx context.Context) bool {
	if ctx.Err() != nil || l.budget.rows >= l.policy.BatchSize || l.budget.storeCalls >= l.policy.BatchSize {
		return false
	}
	// A deadline may pass before its cancellation goroutine gets to run.
	deadline, ok := ctx.Deadline()
	return !ok || time.Now().Before(deadline)
}

func (l *lane) reserveCall(ctx context.Context) bool {
	if !l.canCall(ctx) {
		return false
	}
	l.budget.storeCalls++
	l.storeCalls++
	return true
}

type Worker struct {
	store    gateway.Store
	native   gateway.RetentionStore
	policies []gateway.RetentionPolicy
	log      *slog.Logger
	prepared bool
	lanes    []*lane
	cursor   int
}

func New(store gateway.Store, policies []gateway.RetentionPolicy, log *slog.Logger) *Worker {
	if log == nil {
		log = slog.Default()
	}
	return &Worker{store: store, policies: append([]gateway.RetentionPolicy(nil), policies...), log: log}
}

// Prepare performs one indexed discovery of interrupted purges. It must precede
// recovery/reconciliation so that old context work cannot be resurrected.
// With no policy and no interrupted work there is no periodic maintenance.
func (w *Worker) Prepare(ctx context.Context) error {
	if w.prepared {
		return nil
	}
	w.lanes = nil
	store := w.store
	if scoped, ok := store.(interface{ Scope(int64) storage.Store }); ok {
		store = scoped.Scope(0)
	}
	w.native, _ = store.(gateway.RetentionStore)
	enabled := false
	for _, p := range w.policies {
		enabled = enabled || p.Enabled
	}
	if w.native == nil {
		if enabled {
			return fmt.Errorf("configured retention requires native retention storage")
		}
		w.prepared = true
		return nil
	}
	policies := make(map[string]gateway.RetentionPolicy, len(w.policies))
	budgets := map[string]*budget{}
	budgetFor := func(name string) *budget {
		if budgets[name] == nil {
			budgets[name] = &budget{}
		}
		return budgets[name]
	}
	for _, p := range w.policies {
		policies[p.Name] = p
		if !p.Enabled {
			continue
		}
		for _, kind := range []gateway.RetentionKind{gateway.RetentionConversation, gateway.RetentionContent, gateway.RetentionTechnical} {
			w.lanes = append(w.lanes, &lane{policy: p, kind: kind, next: time.Now().Add(p.Interval), budget: budgetFor(p.Name)})
		}
	}
	after := gateway.RetentionCursor{}
	for {
		page, err := w.native.RetentionCandidates(ctx, gateway.RetentionScan{Kind: gateway.RetentionResume, After: after, Limit: 100})
		if err != nil {
			w.lanes = nil
			return err
		}
		for _, c := range page.Candidates {
			c.Kind = gateway.RetentionResume
			p, ok := policies[c.IntegrationName]
			if !ok {
				p = gateway.DefaultRetentionPolicy(c.IntegrationName)
			}
			if lifetime, ok := w.contextStore(c).(gateway.ThreadContextLifetime); ok {
				if err := lifetime.RetireContext(ctx); err != nil {
					return err
				}
			}
			copy := c
			w.lanes = append(w.lanes, &lane{policy: p, kind: gateway.RetentionResume, next: time.Now(), budget: budgetFor(p.Name), current: &copy})
		}
		if !page.More {
			break
		}
		if page.Next == after {
			return fmt.Errorf("retention resume discovery did not advance")
		}
		after = page.Next
	}
	w.prepared = true
	return nil
}

func (w *Worker) HasWork() bool {
	for _, l := range w.lanes {
		if !l.removed {
			return true
		}
	}
	return false
}

func (w *Worker) contextStore(c gateway.RetentionCandidate) gateway.Store {
	s := w.store
	if scoped, ok := s.(interface{ Scope(int64) storage.Store }); ok {
		s = scoped.Scope(c.IntegrationID)
	}
	return gateway.ForThread(s, c.Thread)
}

// RunResumes finishes already authorized purges when no Slack integrations can
// run. It never starts a new purge or content-redaction pass.
func (w *Worker) RunResumes(ctx context.Context) error {
	if err := w.Prepare(ctx); err != nil {
		return err
	}
	for _, l := range w.lanes {
		if l.kind != gateway.RetentionResume && (l.current == nil || l.current.Kind != gateway.RetentionResume) {
			l.removed = true
		}
	}
	return w.Run(ctx)
}

func (w *Worker) Run(ctx context.Context) error {
	if err := w.Prepare(ctx); err != nil {
		return err
	}
	defer w.flushBatches("stopped")
	for w.HasWork() {
		if ctx.Err() != nil {
			return nil
		}
		now := time.Now()
		chosen := -1
		var wake time.Time
		for n := 0; n < len(w.lanes); n++ {
			i := (w.cursor + n) % len(w.lanes)
			l := w.lanes[i]
			if l.removed {
				continue
			}
			due := l.next
			if l.budget.notBefore.After(due) {
				due = l.budget.notBefore
			}
			if !due.After(now) {
				chosen = i
				break
			}
			if wake.IsZero() || due.Before(wake) {
				wake = due
			}
		}
		if chosen == -1 {
			w.flushBatches("idle")
			timer := time.NewTimer(time.Until(wake))
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		w.cursor = (chosen + 1) % len(w.lanes)
		l := w.lanes[chosen]
		if l.budget.reset.IsZero() || !now.Before(l.budget.reset) {
			w.finishBatch(l, "interval", false)
			l.budget.reset = now.Add(l.policy.Interval)
			l.budget.used = 0
		}
		remaining := l.policy.MaxRun - l.budget.used
		if remaining <= 0 {
			w.finishBatch(l, "budget", false)
			w.summary(l, "budget", nil)
			l.next = l.budget.reset
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, remaining)
		started := time.Now()
		callsBefore := l.storeCalls
		result, exhausted, err := w.step(attempt, l)
		cancel()
		l.budget.used += time.Since(started)
		l.rows += result.Rows
		if ctx.Err() != nil {
			return nil
		}
		yielded := err == errPortionYield
		if err != nil && !yielded {
			w.finishBatch(l, "retry", true)
			l.failures++
			delay := 30 * time.Second
			for n := uint(1); n < l.failures && delay < 5*time.Minute; n++ {
				delay = min(delay*2, 5*time.Minute)
			}
			l.next = time.Now().Add(delay)
			w.summary(l, "retry", err)
			continue
		}
		if l.budget.rows == l.policy.BatchSize || l.budget.storeCalls == l.policy.BatchSize {
			w.finishBatch(l, "limit", true)
		}
		if !yielded && l.storeCalls != callsBefore {
			l.failures = 0
		}
		if exhausted {
			w.summary(l, "settled", nil)
			if l.single || l.kind == gateway.RetentionResume {
				l.removed = true
			} else {
				l.next = time.Now().Add(l.policy.Interval)
			}
		} else {
			l.next = time.Now()
		}
	}
	return nil
}

func (w *Worker) step(ctx context.Context, l *lane) (gateway.RetentionResult, bool, error) {
	if l.current == nil {
		if len(l.page) == 0 {
			if l.cutoff.IsZero() {
				age := l.policy.InactiveRetention
				if l.kind == gateway.RetentionContent {
					age = l.policy.ContentRetention
				}
				l.cutoff = time.Now().Add(-age)
			}
			if !l.reserveCall(ctx) {
				return gateway.RetentionResult{}, false, errPortionYield
			}
			page, err := w.native.RetentionCandidates(ctx, gateway.RetentionScan{Kind: l.kind, Name: l.policy.Name, Cutoff: l.cutoff, After: l.after, Limit: l.policy.BatchSize})
			if err != nil {
				return gateway.RetentionResult{}, false, err
			}
			l.page, l.more = page.Candidates, page.More
			if len(l.page) == 0 {
				l.after, l.cutoff = gateway.RetentionCursor{}, time.Time{}
				return gateway.RetentionResult{}, true, nil
			}
		}
		c := l.page[0]
		l.page = l.page[1:]
		l.current, l.retired = &c, false
		if !l.single && l.kind != gateway.RetentionResume {
			// Use the same independent candidate lanes as startup recovery.
			// A large or failing thread must not pin discovery for its peers.
			w.scheduleCandidate(l, c)
			return w.finishedCandidate(l, gateway.RetentionResult{})
		}
	}
	c := l.current
	result := gateway.RetentionResult{}
	if c.Kind == gateway.RetentionConversation {
		if !l.reserveCall(ctx) {
			return result, false, errPortionYield
		}
		claimed, err := w.native.BeginRetention(ctx, *c, w.policies, time.Now())
		if err != nil {
			return result, false, err
		}
		if !claimed {
			return w.finishedCandidate(l, result)
		}
		result.Rows++
		l.budget.rows++
		c.Kind = gateway.RetentionResume
	}
	if !l.canCall(ctx) {
		return result, false, errPortionYield
	}
	if c.Kind == gateway.RetentionResume && !l.retired {
		if lifetime, ok := w.contextStore(*c).(gateway.ThreadContextLifetime); ok {
			if err := lifetime.RetireContext(ctx); err != nil {
				return result, false, err
			}
			drain, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := lifetime.DrainContext(drain)
			cancel()
			if err != nil {
				return result, false, err
			}
		}
		l.retired = true
	}
	if !l.reserveCall(ctx) {
		return result, false, errPortionYield
	}
	limit := l.policy.BatchSize - l.budget.rows
	r, err := w.native.RetentionStep(ctx, *c, limit, time.Now())
	if r.Rows > limit || r.Rows < 0 {
		return result, false, fmt.Errorf("retention storage exceeded the row budget")
	}
	result.Rows += r.Rows
	l.budget.rows += r.Rows
	result.Done = r.Done
	if err != nil {
		return result, false, err
	}
	if r.Done {
		return w.finishedCandidate(l, result)
	}
	if result.Rows == 0 {
		return result, false, errors.New("retention batch made no progress")
	}
	return result, false, nil
}

func (w *Worker) finishedCandidate(l *lane, r gateway.RetentionResult) (gateway.RetentionResult, bool, error) {
	c := l.current
	id := c.JobID
	if l.kind == gateway.RetentionConversation || l.kind == gateway.RetentionResume {
		id = c.BindingID
	}
	l.after = gateway.RetentionCursor{At: c.At, ID: id}
	l.current = nil
	if l.single || l.kind == gateway.RetentionResume {
		return r, true, nil
	}
	if len(l.page) == 0 && !l.more {
		l.after, l.cutoff = gateway.RetentionCursor{}, time.Time{}
		return r, true, nil
	}
	return r, false, nil
}

func (w *Worker) scheduleCandidate(parent *lane, c gateway.RetentionCandidate) {
	free := -1
	for i, existing := range w.lanes {
		if existing.removed {
			if free == -1 {
				free = i
			}
			continue
		}
		if existing.current == nil || (!existing.single && existing.kind != gateway.RetentionResume) {
			continue
		}
		old := existing.current
		contextKind := func(k gateway.RetentionKind) bool {
			return k == gateway.RetentionConversation || k == gateway.RetentionResume
		}
		if old.IntegrationID == c.IntegrationID && old.Thread == c.Thread &&
			((contextKind(old.Kind) && contextKind(c.Kind) && old.BindingID == c.BindingID) ||
				(old.Kind == c.Kind && old.JobID == c.JobID)) {
			return
		}
	}
	copy := c
	next := &lane{policy: parent.policy, kind: c.Kind, budget: parent.budget,
		current: &copy, single: true, next: time.Now()}
	if free == -1 {
		w.lanes = append(w.lanes, next)
	} else {
		w.lanes[free] = next
	}
}

func (w *Worker) summary(l *lane, state string, err error) {
	attrs := []any{"integration_name", l.policy.Name, "kind", l.kind, "state", state,
		"rows", l.rows, "store_calls", l.storeCalls, "work_ms", l.budget.used.Milliseconds()}
	if err != nil {
		// Storage errors may retain native diagnostics. Never log their text.
		w.log.Warn("retention", append(attrs, "reason", "storage_or_local_drain_unavailable")...)
	} else if l.rows != 0 || l.storeCalls != 0 {
		w.log.Info("retention", attrs...)
	}
	l.rows, l.storeCalls = 0, 0
}

// finishBatch closes one aggregate portion, possibly spanning several native
// transactions and kinds. Empty scheduler-only steps never create a batch.
func (w *Worker) finishBatch(l *lane, state string, pause bool) {
	b := l.budget
	if b.rows == 0 && b.storeCalls == 0 && !pause {
		return
	}
	var delay time.Duration
	if pause {
		delay = l.policy.BatchPause
		b.notBefore = time.Now().Add(delay)
		b.used += delay
	}
	w.log.Info("retention_batch", "integration_name", l.policy.Name, "state", state,
		"rows", b.rows, "store_calls", b.storeCalls, "pause_ms", delay.Milliseconds(),
		"work_ms", b.used.Milliseconds())
	b.rows, b.storeCalls = 0, 0
}

func (w *Worker) flushBatches(state string) {
	for _, l := range w.lanes {
		// Lanes share their integration budget; the first flush clears it.
		w.finishBatch(l, state, false)
	}
}
