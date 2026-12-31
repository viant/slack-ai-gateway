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

type schedulerSlack struct {
	blocked atomic.Bool
	epoch   atomic.Uint64
}

func (s *schedulerSlack) Blocked() bool { return s.blocked.Load() }
func (s *schedulerSlack) Epoch() uint64 { return s.epoch.Load() }
func (s *schedulerSlack) block() {
	s.epoch.Add(1)
	s.blocked.Store(true)
}

func TestSchedulerSlackDayWithoutClaims(t *testing.T) {
	for _, size := range []int{1, 100, 1000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newLifecycle022Planner()
				s := newWorkScheduler(p)
				var slack schedulerSlack
				slack.block()
				var claims, healthy atomic.Int32
				claim := func(context.Context) (bool, error) { claims.Add(1); return false, nil }
				r := schedulerRegistration(1, claim, claim)
				r.slack, r.account = &slack, claim
				other := schedulerRegistration(2, func(context.Context) (bool, error) {
					healthy.Add(1)
					return false, nil
				}, emptyScheduledStep)
				s.register(r)
				s.register(other)
				defer finishScheduler(s, r, other)
				hints := make([]gateway.WorkCandidate, size)
				for i := range hints {
					c := lifecycle022Candidate(1, fmt.Sprint(i))
					c.Outbound, c.Account, c.FormOnly = c.Query, c.Query, true
					hints[i] = c
				}
				p.hint(hints...)
				synctest.Wait()
				reads := p.reads.Load()
				time.Sleep(24 * time.Hour)
				synctest.Wait()
				if n := p.reads.Load() - reads; n != int32(24*time.Hour/reconciliationInterval) {
					t.Fatalf("unexpected discovery frequency: %d reads in 24 hours", n)
				}
				p.hint(lifecycle022Candidate(2, "healthy"))
				synctest.Wait()
				if claims.Load() != 0 || healthy.Load() != 1 {
					t.Fatalf("claims on blocked/healthy integrations: %d/%d", claims.Load(), healthy.Load())
				}
			})
		})
	}
}

func TestSchedulerSlackRecoveryPreservesHintsAndControlPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newLifecycle022Planner()
		s := newWorkScheduler(p)
		var slack schedulerSlack
		var queries, outbound, forms, commands atomic.Int32
		r := schedulerRegistration(1, func(context.Context) (bool, error) {
			queries.Add(1)
			return false, nil
		}, func(context.Context) (bool, error) {
			outbound.Add(1)
			return false, nil
		})
		r.slack = &slack
		r.accountThread = func(_ context.Context, key gateway.PhysicalThreadKey) (bool, error) {
			if key.RootTS == "command" {
				commands.Add(1)
			} else {
				forms.Add(1)
			}
			return false, nil
		}
		s.register(r)
		defer finishScheduler(s, r)
		slack.block()
		s.slackChanged(1)
		form := lifecycle022Candidate(1, "form")
		form.Account, form.Outbound, form.FormOnly = form.Query, form.Query, true
		p.hint(form)
		synctest.Wait()
		time.Sleep(2 * reconciliationInterval)
		command := lifecycle022Candidate(1, "command")
		command.Query, command.Account = gateway.WorkHint{}, command.Query
		p.hint(command)
		synctest.Wait()
		if queries.Load()+outbound.Load()+forms.Load() != 0 || commands.Load() != 1 {
			t.Fatal("outage did not isolate account commands from forms, queries and outbound work")
		}
		reads := p.reads.Load()
		slack.blocked.Store(false)
		s.slackChanged(1)
		synctest.Wait()
		if p.reads.Load() <= reads || queries.Load() != 1 || outbound.Load() != 1 || forms.Load() != 1 {
			t.Fatalf("recovery failed to resume committed hints: queries=%d outbound=%d forms=%d", queries.Load(), outbound.Load(), forms.Load())
		}
	})
}

// The first global deadline belongs to the blocked integration. Only a new
// discovery at that deadline reveals the following healthy poll.
type slackDeadlinePlanner struct {
	*lifecycle022Planner
	start time.Time
}

func (p *slackDeadlinePlanner) WorkPage(_ context.Context, now time.Time, _ *gateway.WorkCursor) (gateway.WorkPage, error) {
	var page gateway.WorkPage
	// Keep returning the same row even on the discovery concurrent with
	// final verification and the following periodic reconciliation.
	job := lifecycle022Candidate(1, "uncertain")
	job.FinalAt = p.start.Add(3500 * time.Millisecond)
	page.Candidates = append(page.Candidates, job)
	if elapsed := now.Sub(p.start); elapsed < time.Second {
		other := lifecycle022Candidate(1, "blocked")
		other.Query = gateway.WorkHint{NextAt: p.start.Add(time.Second)}
		page.Deadline = &other
	} else if elapsed < 2*time.Second {
		other := lifecycle022Candidate(2, "healthy")
		other.Query = gateway.WorkHint{NextAt: p.start.Add(2 * time.Second)}
		page.Deadline = &other
	}
	return page, nil
}

func TestSchedulerSlackKeepsFinalVerificationAndHealthyDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &slackDeadlinePlanner{lifecycle022Planner: newLifecycle022Planner(), start: time.Now()}
		s := newWorkScheduler(p)
		var slack schedulerSlack
		slack.block()
		var final, early, healthy atomic.Int32
		r := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		r.slack = &slack
		r.queryThread = func(_ context.Context, key gateway.PhysicalThreadKey) (bool, error) {
			if key.RootTS != "uncertain" || time.Since(p.start) != 3500*time.Millisecond {
				early.Add(1)
			}
			final.Add(1)
			return true, nil
		}
		other := schedulerRegistration(2, func(context.Context) (bool, error) {
			if time.Since(p.start) != 2*time.Second {
				early.Add(1)
			}
			healthy.Add(1)
			return false, nil
		}, emptyScheduledStep)
		s.register(r)
		s.register(other)
		defer finishScheduler(s, r, other)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if healthy.Load() != 1 || final.Load() != 0 {
			t.Fatalf("healthy deadline hidden or final check premature: %d/%d", healthy.Load(), final.Load())
		}
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		if final.Load() != 1 || early.Load() != 0 {
			t.Fatalf("final verification did not run exactly when due: %d wrong=%d", final.Load(), early.Load())
		}
		time.Sleep(reconciliationInterval)
		synctest.Wait()
		if final.Load() != 1 || early.Load() != 0 {
			t.Fatalf("stale discovery repeated final verification: %d wrong=%d", final.Load(), early.Load())
		}
	})
}

func TestSchedulerSlackRechecksQueuedPreparationAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newLifecycle022Planner()
		s := newWorkScheduler(p)
		var slack schedulerSlack
		var prepared atomic.Int32
		store := &controlledActorStore{hold: 1, entered: make(chan struct{})}
		r := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		r.slack = &slack
		r.threadStore = func(gateway.PhysicalThreadKey) gateway.Store { return store }
		r.prepareOutbound = func(context.Context, gateway.PhysicalThreadKey, gateway.Store) (*gateway.PreparedOutbound, error) {
			prepared.Add(1)
			return nil, nil
		}
		s.register(r)
		defer finishScheduler(s, r)
		c := lifecycle022Candidate(1, "queued")
		c.Query, c.Outbound = gateway.WorkHint{}, c.Query
		p.hint(c)
		<-store.entered
		slack.block()
		s.slackChanged(1)
		cmd := store.deferred
		cmd.complete(cmd.run(store))
		synctest.Wait()
		terminal := schedulerRegistration(1, emptyScheduledStep, emptyScheduledStep)
		terminal.slack = &slack
		worked, err := s.terminal(t.Context(), terminal, c.Thread)
		if worked || err != nil || prepared.Load() != 0 {
			t.Fatalf("outbound admitted during outage: worked=%v err=%v preparations=%d", worked, err, prepared.Load())
		}
	})
}
