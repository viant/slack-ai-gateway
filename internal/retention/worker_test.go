package retention

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type fixtureStore struct {
	gateway.Store
	scan            func(gateway.RetentionScan) (gateway.RetentionPage, error)
	begin           func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error)
	step            func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error)
	drain           func(context.Context) error
	retires, drains int
}

func (s *fixtureStore) RetentionCandidates(_ context.Context, q gateway.RetentionScan) (gateway.RetentionPage, error) {
	return s.scan(q)
}
func (s *fixtureStore) BeginRetention(_ context.Context, c gateway.RetentionCandidate, p []gateway.RetentionPolicy, _ time.Time) (bool, error) {
	return s.begin(c, p)
}
func (s *fixtureStore) RetentionStep(_ context.Context, c gateway.RetentionCandidate, n int, _ time.Time) (gateway.RetentionResult, error) {
	return s.step(c, n)
}
func (s *fixtureStore) AcquireContext(ctx context.Context) (context.Context, func(), error) {
	return ctx, func() {}, nil
}
func (s *fixtureStore) RetireContext(context.Context) error { s.retires++; return nil }
func (s *fixtureStore) DrainContext(ctx context.Context) error {
	s.drains++
	if s.drain != nil {
		return s.drain(ctx)
	}
	return nil
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
func candidate(kind gateway.RetentionKind, name string) gateway.RetentionCandidate {
	c := gateway.RetentionCandidate{Kind: kind, IntegrationName: name, IntegrationID: 1, At: time.Unix(1, 0),
		Thread: gateway.PhysicalThreadKey{AppID: "A", WorkspaceID: "T", ChannelID: "C", RootTS: name}}
	if kind == gateway.RetentionContent || kind == gateway.RetentionTechnical {
		c.JobID = 1
	} else {
		c.BindingID = 1
	}
	return c
}

func TestAbsentPoliciesPerformOnlyStartupResumeDiscovery(t *testing.T) {
	calls := 0
	s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
		calls++
		if q.Kind != gateway.RetentionResume {
			t.Fatal("disabled configuration selected fresh data")
		}
		return gateway.RetentionPage{}, nil
	}}
	w := New(s, nil, quiet())
	if err := w.Run(t.Context()); err != nil || w.HasWork() || calls != 1 {
		t.Fatalf("err=%v running=%v queries=%d", err, w.HasWork(), calls)
	}
}

func TestDisabledHistoricalPolicyStillFinishesInterruptedPurge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("removed")
		p.BatchSize = 1
		steps := 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionResume {
				t.Fatal("disabled policy started new cleanup")
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, p.Name)}}, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			steps++
			if c.Kind != gateway.RetentionResume || limit != 1 {
				t.Fatal("wrong resume or row budget")
			}
			return gateway.RetentionResult{Rows: 1, Done: steps == 3}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if steps != 3 || s.drains != 1 {
			t.Fatalf("steps=%d local drains=%d", steps, s.drains)
		}
	})
}

func TestOrdinaryPassWaitsForIntervalAndInterleavesKindsAndIntegrations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.Interval = true, time.Second
		other := p
		other.Name = "two"
		var seen []string
		seenKinds := map[string]bool{}
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind == gateway.RetentionResume {
				return gateway.RetentionPage{}, nil
			}
			if time.Since(start) < time.Second {
				t.Fatal("fresh retention ran during startup")
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, q.Name)}}, nil
		}, begin: func(_ gateway.RetentionCandidate, all []gateway.RetentionPolicy) (bool, error) {
			if len(all) != 2 {
				t.Fatal("claim did not receive all configured owner policies")
			}
			return true, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			if limit < 1 || limit > p.BatchSize {
				t.Fatal("invalid row budget")
			}
			key := c.IntegrationName + ":" + string(c.Kind)
			seen = append(seen, key)
			seenKinds[key] = true
			if len(seenKinds) == 6 || len(seen) == 30 {
				cancel()
			}
			return gateway.RetentionResult{Rows: 1, Done: c.Kind != gateway.RetentionResume}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p, other}, quiet()).Run(ctx); err != nil {
			t.Fatal(err)
		}
		want := []string{"one:resume", "one:content", "one:technical", "two:resume", "two:content", "two:technical"}
		for _, value := range want {
			if !seenKinds[value] {
				t.Fatalf("large first conversation starved another lane: %v", seen)
			}
		}
	})
}

func TestClaimUsesTheOnlyRowInSizeOneBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.BatchSize, p.Interval = true, 1, time.Second
		claims, steps := 0, 0
		var claimedAt time.Time
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionConversation {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, q.Name)}}, nil
		}, begin: func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error) {
			claims++
			claimedAt = time.Now()
			return true, nil
		}, step: func(_ gateway.RetentionCandidate, n int) (gateway.RetentionResult, error) {
			steps++
			if n != 1 || time.Since(claimedAt) < p.BatchPause {
				t.Fatal("claim and deletion exceeded a one-row batch")
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || claims != 1 || steps != 1 {
			t.Fatalf("err=%v claims=%d steps=%d", err, claims, steps)
		}
	})
}

func TestRetryIsBoundedAndDoesNotBlockOtherKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled = true
		var failedAt time.Time
		attempts, other := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind == gateway.RetentionResume || q.Kind == gateway.RetentionConversation {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, q.Name)}}, nil
		}, step: func(c gateway.RetentionCandidate, _ int) (gateway.RetentionResult, error) {
			if c.Kind == gateway.RetentionTechnical {
				other++
				return gateway.RetentionResult{Rows: 1, Done: true}, nil
			}
			attempts++
			if attempts == 1 {
				failedAt = time.Now()
				return gateway.RetentionResult{}, errors.New("synthetic unavailable storage")
			}
			if other != 1 || time.Since(failedAt) < 30*time.Second {
				t.Fatal("retry spun or disabled the independent cleanup kind")
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || attempts != 2 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
}

func TestPauseCountsAgainstSharedIntegrationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("old")
		p.BatchSize = 1
		p.MaxRun, p.BatchPause, p.Interval = 10*time.Millisecond, 3*time.Millisecond, time.Second
		start := time.Now()
		steps := 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			if steps == 5 {
				if time.Since(start) < time.Second {
					t.Fatal("worker ignored its per-integration budget")
				}
				cancel()
			}
			return gateway.RetentionResult{Rows: 1}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestShortIntervalCannotBypassFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.Interval = true, time.Second
		attempts := 0
		var failedAt time.Time
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionContent {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, q.Name)}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			attempts++
			if attempts == 1 {
				failedAt = time.Now()
				return gateway.RetentionResult{}, errors.New("temporarily unavailable")
			}
			if time.Since(failedAt) < 30*time.Second {
				t.Fatal("configured interval bypassed storage failure backoff")
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || attempts != 2 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
}

func TestContentPaginationUsesJobIdentityEvenWhenBound(t *testing.T) {
	p := gateway.DefaultRetentionPolicy("one")
	c := candidate(gateway.RetentionContent, p.Name)
	c.JobID, c.BindingID = 500, 7
	scans := 0
	s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
		scans++
		if scans == 1 {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{c}, More: true}, nil
		}
		if q.After.ID != c.JobID || !q.After.At.Equal(c.At) {
			t.Fatalf("cursor used binding identity instead of job: %+v", q.After)
		}
		return gateway.RetentionPage{}, nil
	}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
		return gateway.RetentionResult{Rows: 1, Done: true}, nil
	}}
	w := New(s, nil, quiet())
	w.native = s
	l := &lane{kind: gateway.RetentionContent, policy: p, budget: &budget{}}
	if _, exhausted, err := w.step(t.Context(), l); err != nil || exhausted {
		t.Fatalf("first page: exhausted=%v err=%v", exhausted, err)
	}
	if _, exhausted, err := w.step(t.Context(), l); err != nil || !exhausted || scans != 2 {
		t.Fatalf("second page: exhausted=%v scans=%d err=%v", exhausted, scans, err)
	}
}

func TestUncertainBeginKeepsCandidateUntilItsDurableMarkerCanResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled = true
		c := candidate(gateway.RetentionConversation, p.Name)
		claims, steps := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionConversation {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{c}}, nil
		}, begin: func(got gateway.RetentionCandidate, _ []gateway.RetentionPolicy) (bool, error) {
			if got.BindingID != c.BindingID || got.Thread != c.Thread {
				t.Fatal("retry changed the retirement anchor")
			}
			claims++
			if claims == 1 {
				return false, errors.New("commit acknowledgment unavailable")
			}
			// The native Store recognizes the durable marker from the first
			// attempt and resumes it without repeating business eligibility.
			return true, nil
		}, step: func(got gateway.RetentionCandidate, _ int) (gateway.RetentionResult, error) {
			steps++
			if claims != 2 || got.Kind != gateway.RetentionResume {
				t.Fatal("uncertain begin was skipped instead of resumed")
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || claims != 2 || steps != 1 {
			t.Fatalf("err=%v begins=%d deletion steps=%d", err, claims, steps)
		}
	})
}

func TestLargeOrFailingCandidateDoesNotBlockSameIntegrationPeers(t *testing.T) {
	for _, kind := range []gateway.RetentionKind{gateway.RetentionConversation, gateway.RetentionContent, gateway.RetentionTechnical} {
		for _, failure := range []bool{false, true} {
			t.Run(string(kind)+map[bool]string{false: "_large", true: "_unavailable"}[failure], func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					p := gateway.DefaultRetentionPolicy("one")
					p.Enabled = true
					first, second := candidate(kind, p.Name), candidate(kind, p.Name)
					first.Thread.RootTS, second.Thread.RootTS = "large", "healthy"
					second.JobID, second.BindingID = first.JobID+1, first.BindingID+1
					attempts, healthy := 0, 0
					s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
						if q.Kind != kind || q.After.ID != 0 {
							return gateway.RetentionPage{}, nil
						}
						return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
					}, begin: func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error) {
						return true, nil
					}, step: func(c gateway.RetentionCandidate, _ int) (gateway.RetentionResult, error) {
						if c.Thread.RootTS == "large" {
							attempts++
							if failure {
								return gateway.RetentionResult{}, errors.New("candidate unavailable")
							}
							return gateway.RetentionResult{Rows: 1}, nil
						}
						healthy++
						cancel()
						return gateway.RetentionResult{Rows: 1, Done: true}, nil
					}}
					if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || attempts == 0 || healthy != 1 {
						t.Fatalf("err=%v incomplete attempts=%d completed peers=%d", err, attempts, healthy)
					}
				})
			})
		}
	}
}

func TestCandidatesShareIntegrationBatchPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize = 1
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID, second.Thread.RootTS = 2, "other"
		var sent time.Time
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			if !sent.IsZero() && time.Since(sent) < p.BatchPause {
				t.Fatal("another candidate bypassed the integration batch pause")
			}
			sent = time.Now()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestFailedCandidatesShareIntegrationBatchPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := gateway.DefaultRetentionPolicy("one")
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID, second.Thread.RootTS = 2, "other"
		var failedAt time.Time
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			if !failedAt.IsZero() {
				if time.Since(failedAt) < p.BatchPause {
					t.Fatal("different failed candidates bypassed integration pacing")
				}
				cancel()
			}
			failedAt = time.Now()
			return gateway.RetentionResult{}, errors.New("database unavailable")
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
