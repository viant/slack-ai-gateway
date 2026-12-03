package retention

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestSmallContentJobsCompleteWithinFirstWorkBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.BatchSize = true, 50
		p.Interval, p.MaxRun, p.BatchPause = 180*time.Second, 5*time.Second, 100*time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), p.Interval+p.MaxRun+time.Second)
		defer cancel()
		start := time.Now()
		remaining := make(map[int64]int)
		completed, pages := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionContent {
				return gateway.RetentionPage{}, nil
			}
			pages++
			var result gateway.RetentionPage
			for id := q.After.ID + 1; id <= 100 && len(result.Candidates) < q.Limit; id++ {
				c := candidate(q.Kind, p.Name)
				c.JobID = id
				result.Candidates = append(result.Candidates, c)
				remaining[id] = 2
			}
			if len(result.Candidates) != 0 {
				result.More = result.Candidates[len(result.Candidates)-1].JobID < 100
			}
			return result, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			if limit < 1 || limit > p.BatchSize || remaining[c.JobID] == 0 {
				t.Fatalf("invalid or repeated content step: job=%d limit=%d remaining=%d", c.JobID, limit, remaining[c.JobID])
			}
			rows := min(limit, remaining[c.JobID])
			remaining[c.JobID] -= rows
			done := remaining[c.JobID] == 0
			if done {
				completed++
				if completed == 100 {
					cancel()
				}
			}
			return gateway.RetentionResult{Rows: rows, Done: done}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil {
			t.Fatal(err)
		}
		if completed != 100 || pages != 2 || time.Since(start) >= p.Interval+p.MaxRun {
			t.Fatalf("small jobs did not fit in first work budget: completed=%d pages=%d elapsed=%v", completed, pages, time.Since(start))
		}
	})
}

func TestOddRowAllowanceIsSharedAcrossCandidates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize, p.BatchPause = 3, 100*time.Millisecond
		var candidates []gateway.RetentionCandidate
		remaining := map[int64]int{}
		for id := int64(1); id <= 3; id++ {
			c := candidate(gateway.RetentionResume, p.Name)
			c.BindingID = id
			candidates = append(candidates, c)
			remaining[id] = 2
		}
		var portionStart time.Time
		portionRows, steps, completed := 0, 0, 0
		var limits []int
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: candidates}, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			if portionStart.IsZero() || time.Since(portionStart) >= p.BatchPause {
				portionStart, portionRows = time.Now(), 0
			}
			if want := p.BatchSize - portionRows; limit != want {
				t.Fatalf("remaining row allowance=%d, want %d", limit, want)
			}
			limits = append(limits, limit)
			steps++
			rows := min(limit, remaining[c.BindingID])
			remaining[c.BindingID] -= rows
			portionRows += rows
			done := remaining[c.BindingID] == 0
			if done {
				completed++
			}
			return gateway.RetentionResult{Rows: rows, Done: done}, nil
		}}
		start := time.Now()
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if completed != 3 || steps != 4 || len(limits) < 2 || limits[0] != 3 || limits[1] != 1 || time.Since(start) < p.BatchPause {
			t.Fatalf("jobs did not share odd-sized portions: completed=%d steps=%d limits=%v elapsed=%v", completed, steps, limits, time.Since(start))
		}
	})
}

func TestCallQuotaIncludesDiscoveryAndCanYieldBetweenBeginAndDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.BatchSize, p.Interval = true, 2, time.Second
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var portionStart, beginAt time.Time
		calls, begins, steps := 0, 0, 0
		beforeCall := func() {
			if portionStart.IsZero() || time.Since(portionStart) >= p.BatchPause {
				portionStart, calls = time.Now(), 0
			}
			calls++
			if calls > p.BatchSize {
				t.Fatalf("storage call quota bypassed: %d calls without a pause", calls)
			}
		}
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind == gateway.RetentionResume {
				return gateway.RetentionPage{}, nil
			}
			beforeCall()
			if q.Kind == gateway.RetentionConversation {
				return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, p.Name)}}, nil
			}
			return gateway.RetentionPage{}, nil
		}, begin: func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error) {
			beforeCall()
			begins++
			beginAt = time.Now()
			if calls != p.BatchSize {
				t.Fatalf("fixture did not put Begin at the call boundary: calls=%d", calls)
			}
			return true, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			beforeCall()
			steps++
			if begins != 1 || c.Kind != gateway.RetentionResume || limit != p.BatchSize || time.Since(beginAt) < p.BatchPause {
				t.Fatalf("Begin was repeated or deletion did not resume after the boundary: begins=%d kind=%s limit=%d delay=%v", begins, c.Kind, limit, time.Since(beginAt))
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || begins != 1 || steps != 1 {
			t.Fatalf("err=%v begins=%d steps=%d", err, begins, steps)
		}
	})
}

func TestZeroChangeCandidatesStillRespectCallQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize = 3
		var candidates []gateway.RetentionCandidate
		for id := int64(1); id <= 10; id++ {
			c := candidate(gateway.RetentionResume, p.Name)
			c.BindingID = id
			candidates = append(candidates, c)
		}
		var portionStart time.Time
		calls, completed := 0, 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: candidates}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			if portionStart.IsZero() || time.Since(portionStart) >= p.BatchPause {
				portionStart, calls = time.Now(), 0
			}
			calls++
			if calls > p.BatchSize {
				t.Fatal("zero-change storage reads bypassed call pacing")
			}
			completed++
			return gateway.RetentionResult{Done: true}, nil
		}}
		start := time.Now()
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil || completed != 10 || time.Since(start) < 3*p.BatchPause {
			t.Fatalf("err=%v completed=%d elapsed=%v", err, completed, time.Since(start))
		}
	})
}

func TestEmptyDiscoveryWaitsForNextInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.Interval = true, 180*time.Second
		ctx, cancel := context.WithTimeout(t.Context(), p.Interval+time.Second)
		defer cancel()
		startup, ordinary := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind == gateway.RetentionResume {
				startup++
			} else {
				ordinary++
			}
			return gateway.RetentionPage{}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || startup != 1 || ordinary != 3 {
			t.Fatalf("empty retention polled: err=%v startup=%d ordinary=%d", err, startup, ordinary)
		}
	})
}

func TestIntegrationPauseDoesNotBlockAnotherIntegration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize = 1
		other := p
		other.Name = "two"
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID = 2
		third := candidate(gateway.RetentionResume, other.Name)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var firstAt time.Time
		one, two := 0, 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second, third}}, nil
		}, step: func(c gateway.RetentionCandidate, _ int) (gateway.RetentionResult, error) {
			if c.IntegrationName == p.Name {
				one++
				if one != 1 {
					t.Fatal("first integration bypassed its pause")
				}
				firstAt = time.Now()
			} else {
				two++
				if firstAt.IsZero() || !time.Now().Equal(firstAt) {
					t.Fatal("one integration's pause delayed another integration")
				}
				cancel()
			}
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p, other}, quiet()).Run(ctx); err != nil || one != 1 || two != 1 {
			t.Fatalf("err=%v first=%d other=%d", err, one, two)
		}
	})
}

func TestNewIntervalResetsPartialRowAndCallAllowance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize, p.MaxRun, p.Interval = 3, time.Millisecond, time.Second
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var firstAt time.Time
		steps := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, step: func(_ gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			steps++
			if limit != p.BatchSize {
				t.Fatalf("new interval retained a partial row allowance: limit=%d", limit)
			}
			if steps == 1 {
				firstAt = time.Now()
				time.Sleep(p.MaxRun)
			} else {
				if time.Since(firstAt) < p.Interval {
					t.Fatal("active work budget was bypassed")
				}
				cancel()
			}
			return gateway.RetentionResult{Rows: 1}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || steps != 2 {
			t.Fatalf("err=%v steps=%d", err, steps)
		}
	})
}

func TestShortIntervalDoesNotBypassSharedPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize, p.Interval, p.BatchPause, p.MaxRun = 1, time.Second, 2*time.Second, 100*time.Millisecond
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID = 2
		var firstAt time.Time
		steps := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			if steps == 1 {
				firstAt = time.Now()
			} else if time.Since(firstAt) < p.BatchPause {
				t.Fatal("interval reset bypassed a future shared pause")
			}
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil || steps != 2 {
			t.Fatalf("err=%v steps=%d", err, steps)
		}
	})
}

func TestCancellationDuringSharedPauseStartsNoMoreStorageWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize = 1
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID = 2
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{})
		go func() {
			<-started
			time.Sleep(p.BatchPause / 2)
			cancel()
		}()
		steps := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			if steps > 1 {
				t.Fatal("storage work started after cancellation during a pause")
			}
			close(started)
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || steps != 1 {
			t.Fatalf("err=%v steps=%d", err, steps)
		}
	})
}

func TestRepeatedFailureBackoffStopsGrowingAtFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Interval = time.Second
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute}
		var previous time.Time
		attempts := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			if attempts > 0 && time.Since(previous) != want[attempts-1] {
				t.Fatalf("retry %d delay=%v, want %v", attempts, time.Since(previous), want[attempts-1])
			}
			previous = time.Now()
			attempts++
			if attempts == len(want)+1 {
				cancel()
			}
			return gateway.RetentionResult{}, errors.New("storage unavailable")
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || attempts != len(want)+1 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
}

func TestIncompleteFinalPortionDoesNotAddAPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			return gateway.RetentionResult{Rows: 2, Done: true}, nil
		}}
		start := time.Now()
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(t.Context()); err != nil || !time.Now().Equal(start) {
			t.Fatalf("finished partial portion added a pause: err=%v elapsed=%v", err, time.Since(start))
		}
	})
}

func TestCanceledBeginDoesNotStartDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.Interval = true, time.Second
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		claims, steps := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionConversation {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, p.Name)}}, nil
		}, begin: func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error) {
			claims++
			cancel()
			return true, nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || claims != 1 || steps != 0 {
			t.Fatalf("deletion followed canceled Begin: err=%v claims=%d steps=%d", err, claims, steps)
		}
	})
}

func TestExpiredBeginAttemptResumesWithoutRepeatingClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Enabled, p.Interval, p.MaxRun = true, time.Second, time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		var claimedAt time.Time
		claims, steps := 0, 0
		s := &fixtureStore{scan: func(q gateway.RetentionScan) (gateway.RetentionPage, error) {
			if q.Kind != gateway.RetentionConversation {
				return gateway.RetentionPage{}, nil
			}
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(q.Kind, p.Name)}}, nil
		}, begin: func(gateway.RetentionCandidate, []gateway.RetentionPolicy) (bool, error) {
			claims++
			if claims != 1 {
				t.Fatal("expired successful Begin was executed again")
			}
			claimedAt = time.Now()
			time.Sleep(p.MaxRun)
			return true, nil
		}, step: func(c gateway.RetentionCandidate, _ int) (gateway.RetentionResult, error) {
			steps++
			if c.Kind != gateway.RetentionResume || time.Since(claimedAt) < p.Interval {
				t.Fatalf("deletion started in an expired attempt: kind=%s delay=%v", c.Kind, time.Since(claimedAt))
			}
			cancel()
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || claims != 1 || steps != 1 {
			t.Fatalf("err=%v claims=%d steps=%d", err, claims, steps)
		}
	})
}

func TestCanceledDrainDoesNotStartDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		steps := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, drain: func(context.Context) error {
			cancel()
			return nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || s.drains != 1 || steps != 0 {
			t.Fatalf("deletion followed canceled Drain: err=%v drains=%d steps=%d", err, s.drains, steps)
		}
	})
}

func TestExpiredDrainRetriesBeforeStartingDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Interval, p.MaxRun = time.Second, time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), 31*time.Second)
		defer cancel()
		var expiredAt time.Time
		drains, steps := 0, 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, drain: func(ctx context.Context) error {
			drains++
			if drains == 1 {
				<-ctx.Done()
				expiredAt = time.Now()
				return ctx.Err()
			}
			if time.Since(expiredAt) < 30*time.Second {
				t.Fatal("expired Drain bypassed retry delay")
			}
			return nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			if drains != 2 {
				t.Fatal("deletion started before Drain succeeded")
			}
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || drains != 2 || steps != 1 {
			t.Fatalf("err=%v drains=%d steps=%d", err, drains, steps)
		}
	})
}

func TestExpiredSuccessfulDrainDefersDeletionToNextWorkBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.Interval, p.MaxRun = time.Second, time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var startedAt time.Time
		steps := 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{candidate(gateway.RetentionResume, p.Name)}}, nil
		}, drain: func(ctx context.Context) error {
			startedAt = time.Now()
			<-ctx.Done()
			return nil
		}, step: func(gateway.RetentionCandidate, int) (gateway.RetentionResult, error) {
			steps++
			if time.Since(startedAt) < p.Interval {
				t.Fatal("deletion started after the attempt expired during Drain")
			}
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		if err := New(s, []gateway.RetentionPolicy{p}, quiet()).Run(ctx); err != nil || s.drains != 1 || steps != 1 {
			t.Fatalf("err=%v drains=%d steps=%d", err, s.drains, steps)
		}
	})
}

func TestPartialRowsWithErrorAreReportedAndForceSharedPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := gateway.DefaultRetentionPolicy("one")
		p.BatchSize = 3
		first, second := candidate(gateway.RetentionResume, p.Name), candidate(gateway.RetentionResume, p.Name)
		second.BindingID = 2
		var failedAt time.Time
		attempts, healthy := 0, 0
		s := &fixtureStore{scan: func(gateway.RetentionScan) (gateway.RetentionPage, error) {
			return gateway.RetentionPage{Candidates: []gateway.RetentionCandidate{first, second}}, nil
		}, step: func(c gateway.RetentionCandidate, limit int) (gateway.RetentionResult, error) {
			if c.BindingID == first.BindingID {
				attempts++
				if attempts == 1 {
					failedAt = time.Now()
					return gateway.RetentionResult{Rows: 2}, errors.New("partial operation unavailable")
				}
				if healthy != 1 || time.Since(failedAt) < 30*time.Second {
					t.Fatal("partial error lost its retry or blocked the healthy candidate")
				}
			} else {
				healthy++
				if limit != p.BatchSize || time.Since(failedAt) < p.BatchPause {
					t.Fatalf("partial error did not close and pause its portion: limit=%d delay=%v", limit, time.Since(failedAt))
				}
			}
			return gateway.RetentionResult{Rows: 1, Done: true}, nil
		}}
		var log bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&log, nil))
		if err := New(s, []gateway.RetentionPolicy{p}, logger).Run(t.Context()); err != nil || attempts != 2 || healthy != 1 {
			t.Fatalf("err=%v attempts=%d healthy=%d", err, attempts, healthy)
		}
		found := false
		decoder := json.NewDecoder(&log)
		for decoder.More() {
			var entry struct {
				Message    string `json:"msg"`
				State      string `json:"state"`
				Rows       int    `json:"rows"`
				StoreCalls int    `json:"store_calls"`
				PauseMS    int64  `json:"pause_ms"`
			}
			if err := decoder.Decode(&entry); err != nil {
				t.Fatal(err)
			}
			if entry.Message == "retention_batch" && entry.State == "retry" {
				found = true
				if entry.Rows != 2 || entry.StoreCalls != 1 || entry.PauseMS != p.BatchPause.Milliseconds() {
					t.Fatalf("partial work was not accounted: %+v", entry)
				}
			}
		}
		if !found {
			t.Fatal("partial failed portion was not reported")
		}
	})
}
