package runtime

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestAccountSlotSurvivesFourHungPreparationsIncludingSameThread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newLifecycle022Planner()
		for n := 0; n < schedulingSlots; n++ {
			p.candidates = append(p.candidates, lifecycle022Candidate(1, fmt.Sprint(n)))
		}
		s := newWorkScheduler(p)
		blocked := make(chan struct{})
		var preparing, accounts atomic.Int32
		r := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		r.queryThread = func(context.Context, gateway.PhysicalThreadKey) (bool, error) {
			preparing.Add(1)
			<-blocked
			return false, nil
		}
		r.accountThread = func(context.Context, gateway.PhysicalThreadKey) (bool, error) { accounts.Add(1); return false, nil }
		s.register(r)
		synctest.Wait()
		if preparing.Load() != schedulingSlots {
			t.Fatalf("preparations=%d", preparing.Load())
		}
		account := p.candidates[0]
		account.Query = gateway.WorkHint{}
		account.Account = gateway.WorkHint{ProbeNow: true}
		p.hint(account)
		synctest.Wait()
		if accounts.Load() != 1 {
			t.Fatalf("account blocked by prompt: calls=%d", accounts.Load())
		}
		// Completed empty account probes park. There is no per-user polling loop.
		initial := accounts.Load()
		time.Sleep(time.Second)
		synctest.Wait()
		if accounts.Load() != initial {
			t.Fatal("idle account work polled")
		}
		close(blocked)
		synctest.Wait()
		finishScheduler(s, r)
	})
}

func TestAccountCompletionRefreshesFIFOAcrossThreads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newLifecycle022Planner()
		s := newWorkScheduler(p)
		var finished, later atomic.Int32
		r := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		second := lifecycle022Candidate(1, "second")
		second.Query, second.Account = gateway.WorkHint{}, gateway.WorkHint{ProbeNow: true}
		r.accountThread = func(_ context.Context, key gateway.PhysicalThreadKey) (bool, error) {
			if key.RootTS == "second" {
				if finished.Load() != 0 {
					later.Add(1)
				}
				return false, nil
			}
			finished.Store(1)
			p.mu.Lock()
			p.candidates = []gateway.WorkCandidate{second}
			p.mu.Unlock()
			return true, nil
		}
		s.register(r)
		defer finishScheduler(s, r)
		p.hint(second) // The later command is not eligible while the first is pending.
		synctest.Wait()
		first := lifecycle022Candidate(1, "first")
		first.Query, first.Account = gateway.WorkHint{}, gateway.WorkHint{ProbeNow: true}
		p.hint(first)
		synctest.Wait()
		if later.Load() != 1 {
			t.Fatalf("eligible next command remained parked: %d", later.Load())
		}
	})
}

type accountPagedPlanner struct {
	*lifecycle022Planner
	staleNext atomic.Bool
}

func (p *accountPagedPlanner) WorkPage(ctx context.Context, now time.Time, cursor *gateway.WorkCursor) (gateway.WorkPage, error) {
	if cursor != nil {
		// The newly eligible thread is before this cursor, so a continuation
		// of the old scan cannot rediscover it.
		return gateway.WorkPage{}, nil
	}
	stale := p.staleNext.Swap(false)
	page, err := p.lifecycle022Planner.WorkPage(ctx, now, cursor)
	if stale {
		page.Next = &gateway.WorkCursor{After: gateway.PhysicalThreadKey{AppID: "A", WorkspaceID: "T", ChannelID: "C", RootTS: "z"}, Cutoff: now}
	}
	return page, err
}

func TestAccountRefreshSurvivesStalePaginatedDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &accountPagedPlanner{lifecycle022Planner: newLifecycle022Planner()}
		s := newWorkScheduler(p)
		var finished, later atomic.Int32
		r := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		second := lifecycle022Candidate(1, "second")
		second.Query, second.Account = gateway.WorkHint{}, gateway.WorkHint{ProbeNow: true}
		r.accountThread = func(_ context.Context, key gateway.PhysicalThreadKey) (bool, error) {
			if key.RootTS == "second" {
				if finished.Load() != 0 {
					later.Add(1)
				}
				return false, nil
			}
			finished.Store(1)
			p.mu.Lock()
			p.candidates = []gateway.WorkCandidate{second}
			p.mu.Unlock()
			return true, nil
		}
		s.register(r)
		defer finishScheduler(s, r)
		p.hint(second)
		synctest.Wait()
		entered, release := make(chan struct{}), make(chan struct{})
		p.staleNext.Store(true)
		p.mu.Lock()
		p.afterRead = func() { close(entered); <-release }
		p.mu.Unlock()
		refresh := second
		refresh.Account, refresh.Reconcile = gateway.WorkHint{}, true
		p.hint(refresh)
		<-entered // This page has already captured no eligible account work.
		first := lifecycle022Candidate(1, "first")
		first.Query, first.Account = gateway.WorkHint{}, gateway.WorkHint{ProbeNow: true}
		p.hint(first)
		synctest.Wait()
		if finished.Load() != 1 {
			close(release)
			t.Fatal("first command not completed")
		}
		close(release)
		synctest.Wait()
		if later.Load() != 1 {
			t.Fatalf("stale page lost account refresh: %d", later.Load())
		}
	})
}
