package datly_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/datly/bootstrap/connector"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/retention"
	"github.com/viant/slack-ai-gateway/internal/storage"
	store "github.com/viant/slack-ai-gateway/internal/storage/datly"
	sqlitestore "github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
	sqliteproduct "github.com/viant/sqlx/metadata/product/sqlite"
	"github.com/viant/sqlx/metadata/registry"
	modernsqlite "modernc.org/sqlite"
)

// This opt-in load probe owns temporary SQLite files only. All setup SQL is
// fixture population; discovery, cleanup and foreground prompts use native paths.
// It reports a diagnostic sample, not a production SLA or percentile estimate.
func TestRetentionLoad(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the isolated retention load probe")
	}
	for _, history := range []int{10_000, 100_000} {
		t.Run(fmt.Sprintf("history_%d", history), func(t *testing.T) {
			base := newRetentionFixture(t, "sqlite")
			root, db, probe, integrationID := retentionLoadOpen(t)
			scoped := root.Scope(integrationID)
			worker := base.worker
			root.StartThreadOwnership()
			seed := storetest.Message("retention-load-seed", "retention-load-target", "alice")
			if _, err := retentionLoadPrompt(t.Context(), scoped, worker, seed); err != nil {
				t.Fatal(err)
			}
			var jobID, bindingID int64
			storetest.Must(t, db.QueryRow("SELECT id,conversation_binding_id FROM gateway_job WHERE slack_event_id=?", seed.EventID).Scan(&jobID, &bindingID))
			old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
			retentionLoadPopulate(t, db, integrationID, jobID, bindingID, history, old)
			policy := gateway.DefaultRetentionPolicy("retention-load")
			policy.Enabled = true
			// Stress foreground overlap more aggressively than the default 100 ms.
			policy.BatchPause = time.Millisecond
			retention := gateway.RetentionStore(root)
			baseline, err := retentionLoadForeground(t.Context(), scoped, worker, "baseline", probe)
			if err != nil {
				t.Logf("retention_sql_errors=%v operation=%s", probe.sqlErrors(), retentionLoadFailure(err))
				for _, query := range probe.failedQueries() {
					plan, planErr := retentionLoadExplain(t.Context(), db, query)
					t.Logf("retention_failed_query sql=%s args=%+v plan=%v error=%v", query.sql, query.args, plan, planErr)
				}
			}
			storetest.Must(t, err)
			for _, kind := range []gateway.RetentionKind{gateway.RetentionContent, gateway.RetentionConversation} {
				ctx := context.WithValue(t.Context(), retentionLoadLane{}, "discovery")
				cutoff := time.Now().Add(-policy.ContentRetention)
				if kind == gateway.RetentionConversation {
					cutoff = time.Now().Add(-policy.InactiveRetention)
				}
				beforeDiscovery := probe.snapshot("discovery")
				beforePlans := len(probe.discoveryQueries())
				started := time.Now()
				page, err := retention.RetentionCandidates(ctx, gateway.RetentionScan{Kind: kind, Name: policy.Name, Cutoff: cutoff, Limit: 8})
				storetest.Must(t, err)
				discoveryDuration := time.Since(started)
				discovery := probe.snapshot("discovery").minus(beforeDiscovery)
				if len(page.Candidates) == 0 || len(page.Candidates) > 8 || page.Candidates[0].Thread != seed.PhysicalThread() || kind == gateway.RetentionConversation && len(page.Candidates) != 1 {
					t.Fatalf("candidate scan did not isolate the old target: %+v", page)
				}
				if discovery.BodyColumns != 0 {
					t.Fatalf("candidate discovery projected %d payload columns", discovery.BodyColumns)
				}
				for _, query := range probe.discoveryQueries()[beforePlans:] {
					plan, err := retentionLoadExplain(t.Context(), db, query)
					storetest.Must(t, err)
					t.Logf("retention_explain history=%d kind=%s plan=%s", history, kind, strings.Join(plan, " | "))
				}
				candidate := page.Candidates[0]
				if kind == gateway.RetentionConversation {
					begun, err := retention.BeginRetention(ctx, candidate, []gateway.RetentionPolicy{policy}, time.Now())
					storetest.Must(t, err)
					if !begun {
						t.Fatal("eligible old thread was not retired")
					}
					lifetime := gateway.ForThread(scoped, candidate.Thread).(gateway.ThreadContextLifetime)
					storetest.Must(t, lifetime.RetireContext(ctx))
					storetest.Must(t, lifetime.DrainContext(ctx))
				}
				maintenanceStart := make(chan struct{})
				maintenanceDone := make(chan retentionLoadCleanup, 1)
				maintenanceLane := "maintenance-" + string(kind)
				beforeMaintenance := probe.snapshot(maintenanceLane)
				go func() {
					result := retentionLoadClean(t, db, t.Context(), retention, candidate, policy.BatchSize, policy.BatchPause, probe, maintenanceStart)
					maintenanceDone <- result
				}()
				select {
				case <-maintenanceStart:
				case <-t.Context().Done():
					t.Fatal(t.Context().Err())
				}
				foreground, foregroundErr := retentionLoadForeground(t.Context(), scoped, worker, string(kind), probe)
				cleanup := <-maintenanceDone
				if foregroundErr != nil || cleanup.err != nil {
					t.Logf("retention_sql_errors=%v maintenance=%+v unlabeled=%+v", probe.sqlErrors(), probe.snapshot(maintenanceLane), probe.snapshot("unlabeled"))
				}
				storetest.Must(t, foregroundErr)
				storetest.Must(t, cleanup.err)
				maintenance := probe.snapshot(maintenanceLane).minus(beforeMaintenance)
				if foreground.SQL != baseline.SQL {
					t.Errorf("foreground SQL changed under retention: baseline=%d during=%d", baseline.SQL, foreground.SQL)
				}
				if kind == gateway.RetentionContent {
					var remaining int
					storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_text IS NOT NULL", jobID).Scan(&remaining))
					var marked, promptNull, resultNull bool
					storetest.Must(t, db.QueryRow("SELECT content_purged_at IS NOT NULL,prompt_text IS NULL,gateway_execution_result_text IS NULL FROM gateway_job WHERE id=?", jobID).Scan(&marked, &promptNull, &resultNull))
					if remaining != 0 || !marked || !promptNull || !resultNull {
						t.Fatalf("body cleanup left content: remaining=%d marked=%v prompt=%v result=%v", remaining, marked, promptNull, resultNull)
					}
				} else {
					var remaining int
					storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=?", jobID).Scan(&remaining))
					var closed, marked bool
					storetest.Must(t, db.QueryRow("SELECT gateway_binding_state='closed',retention_deleted_at IS NOT NULL FROM conversation_binding WHERE id=?", bindingID).Scan(&closed, &marked))
					if remaining != 0 || !closed || !marked {
						t.Fatalf("full cleanup did not retain only the closed marker: jobs=%d closed=%v marked=%v", remaining, closed, marked)
					}
				}
				evidence := struct {
					History, Parts, BatchSize, Batches, MaxBatchRows int
					BatchPauseMS                                     int64
					Kind                                             gateway.RetentionKind
					DiscoveryMS, CleanupMS                           float64
					Discovery, Maintenance                           retentionLoadStats
					Baseline, Foreground                             retentionLoadForegroundResult
				}{history, 10_000, policy.BatchSize, cleanup.batches, cleanup.maxRows, policy.BatchPause.Milliseconds(), kind,
					float64(discoveryDuration.Microseconds()) / 1000, float64(cleanup.duration.Microseconds()) / 1000,
					discovery, maintenance, baseline, foreground}
				encoded, err := json.Marshal(evidence)
				storetest.Must(t, err)
				t.Logf("retention_load %s", encoded)
			}
		})
	}
}

// Unlike TestRetentionLoad, this probe includes the production scheduler. A
// short test-only initial interval avoids waiting three minutes; it still
// exceeds MaxRun so that the first window cannot reset its budget midway.
func TestRetentionWorkerLoad(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the isolated retention worker probe")
	}
	for _, kind := range []gateway.RetentionKind{gateway.RetentionContent, gateway.RetentionConversation} {
		t.Run(string(kind), func(t *testing.T) {
			backend := newRetentionFixture(t, "sqlite")
			root, db, probe, integrationID := retentionLoadOpen(t)
			root.StartThreadOwnership()
			scoped := root.Scope(integrationID)
			_, err := retentionLoadPrompt(t.Context(), scoped, backend.worker, storetest.Message("worker-warmup", "worker-warmup", "alice"))
			storetest.Must(t, err)
			before, err := retentionLoadForeground(t.Context(), scoped, backend.worker, "worker-baseline", probe)
			storetest.Must(t, err)
			jobs, parts := 100, 1
			age := 14 * 24 * time.Hour
			if kind == gateway.RetentionConversation {
				jobs, parts, age = 1, 5_000, 90*24*time.Hour
			}
			retentionWorkerLoadPopulate(t, db, integrationID, jobs, parts, time.Now().UTC().Add(-age).Truncate(time.Millisecond), kind)
			p := gateway.DefaultRetentionPolicy("retention-load")
			p.Enabled, p.Interval, p.MaxRun, p.BatchSize, p.BatchPause = true, 30*time.Second, 5*time.Second, 50, 100*time.Millisecond
			observer := &retentionWorkerLoadObserver{}
			handler := &retentionWorkerLoadHandler{done: make(chan struct{}), targetRows: 0, observer: observer, maxRunMS: p.MaxRun.Milliseconds()}
			if kind == gateway.RetentionContent {
				handler.targetRows = int64(jobs * (parts + 1))
			}
			maintenance := retention.New(&retentionWorkerLoadStore{Store: root, observer: observer}, []gateway.RetentionPolicy{p}, slog.New(handler))
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), retentionLoadLane{}, "worker-maintenance"))
			defer cancel()
			preparedAt := time.Now()
			storetest.Must(t, maintenance.Prepare(ctx))
			start := probe.snapshot("worker-maintenance")
			started := make(chan struct{}, 1)
			probe.mu.Lock()
			probe.started = started
			probe.mu.Unlock()
			type finished struct {
				err error
				at  time.Time
			}
			completed := make(chan finished, 1)
			go func() { err := maintenance.Run(ctx); completed <- finished{err, time.Now()} }()
			go func() {
				select {
				case <-handler.done:
					cancel()
				case <-time.After(p.Interval + p.MaxRun + 10*time.Second):
					cancel()
				case <-ctx.Done():
				}
			}()
			select {
			case <-started:
			case done := <-completed:
				t.Fatalf("worker stopped before maintenance: %v", done.err)
			case <-time.After(p.Interval + p.MaxRun + 9*time.Second):
				t.Fatal("worker did not start maintenance")
			}
			during, err := retentionLoadForeground(t.Context(), scoped, backend.worker, "worker-foreground", probe)
			storetest.Must(t, err)
			done := <-completed
			storetest.Must(t, done.err)
			stats := probe.snapshot("worker-maintenance").minus(start)
			if stats.MaxTransactionRows > int64(p.BatchSize) {
				t.Fatalf("native transaction changed %d rows, limit=%d", stats.MaxTransactionRows, p.BatchSize)
			}
			if during.SQL != before.SQL {
				t.Errorf("foreground SQL changed under worker: before=%d during=%d", before.SQL, during.SQL)
			}
			var remaining, purged, remainingParts int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*),COALESCE(SUM(content_purged_at IS NOT NULL),0) FROM gateway_job WHERE slack_event_id LIKE 'retention-worker-%'").Scan(&remaining, &purged))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message o JOIN gateway_job j ON j.id=o.job_id WHERE j.slack_event_id LIKE 'retention-worker-%' AND (?='conversation' OR o.slack_message_text IS NOT NULL)", kind).Scan(&remainingParts))
			var incompleteContent int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_job j WHERE j.slack_event_id LIKE 'retention-worker-%' AND j.content_purged_at IS NOT NULL AND (j.prompt_text IS NOT NULL OR j.gateway_execution_result_text IS NOT NULL OR EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_message_text IS NOT NULL))").Scan(&incompleteContent))
			if incompleteContent != 0 {
				t.Fatalf("worker left %d inconsistent content markers", incompleteContent)
			}
			handler.mu.Lock()
			stopReason, warnings, unexpectedWarnings := handler.reason, handler.warnings, handler.unexpectedWarnings
			events := append([]map[string]any(nil), handler.events...)
			handler.mu.Unlock()
			if stopReason == "" {
				t.Error("worker did not finish its first window before the watchdog")
			}
			sqlErrors := probe.sqlErrors()
			nativeFailures := observer.snapshot()
			expectedBudgetFailures := 0
			for _, failure := range nativeFailures {
				if stopReason == "budget" && failure.ExpiredContextCancellation {
					expectedBudgetFailures++
				} else {
					t.Errorf("unexpected native maintenance failure: %+v", failure)
				}
			}
			for _, issue := range sqlErrors {
				budgetCancellation := expectedBudgetFailures > 0 && (strings.Contains(issue, "context deadline exceeded") || strings.Contains(issue, "context canceled"))
				if !budgetCancellation {
					t.Errorf("unexpected worker SQL failure: %s", issue)
				}
			}
			if warnings != expectedBudgetFailures || unexpectedWarnings != 0 {
				t.Errorf("worker produced %d warnings (%d unexpected), expected %d proven native budget cancellations", warnings, unexpectedWarnings, expectedBudgetFailures)
			}
			evidence := struct {
				Kind                                   gateway.RetentionKind
				Jobs, PartsPerJob, CompletedJobs       int
				RemainingParts, BatchSize              int
				BatchPauseMS, MaxRunMS, TestIntervalMS int64
				FirstWindowMS                          float64
				StopReason                             string
				Warnings                               int
				Maintenance                            retentionLoadStats
				Baseline, Foreground                   retentionLoadForegroundResult
				SQLErrors                              []string
				NativeFailures                         []retentionWorkerLoadFailure
			}{kind, jobs, parts, purged, remainingParts, p.BatchSize, p.BatchPause.Milliseconds(), p.MaxRun.Milliseconds(), p.Interval.Milliseconds(),
				float64((done.at.Sub(preparedAt) - p.Interval).Microseconds()) / 1000, stopReason, warnings, stats, before, during, sqlErrors, nativeFailures}
			if kind == gateway.RetentionConversation {
				evidence.CompletedJobs = jobs - remaining
			}
			encoded, err := json.Marshal(evidence)
			storetest.Must(t, err)
			t.Logf("retention_worker_load %s", encoded)
			if warnings > 0 || stopReason == "" {
				encoded, err := json.Marshal(events)
				storetest.Must(t, err)
				t.Logf("retention_worker_events %s", encoded)
			}
		})
	}
}

// All data here belongs to this test's temporary database. Content-only jobs
// are younger than the full-purge threshold; full-purge jobs already have their
// content removed so that the two lanes do not race over the measured workload.
func retentionWorkerLoadPopulate(t *testing.T, db *sql.DB, integrationID int64, jobs, parts int, old time.Time, kind gateway.RetentionKind) {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	storetest.Must(t, err)
	defer tx.Rollback()
	for i := range jobs {
		key := fmt.Sprintf("retention-worker-%s-%d", kind, i)
		binding, err := tx.ExecContext(t.Context(), `INSERT INTO conversation_binding
(integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at)
VALUES (?,'C',?,?,'shared_channel','shared','shared','ready',?,?,?)`, integrationID, key, key, old, old, old)
		storetest.Must(t, err)
		bindingID, err := binding.LastInsertId()
		storetest.Must(t, err)
		var prompt, result, body, purged any = "fixture prompt", "fixture answer", "fixture part", nil
		if kind == gateway.RetentionConversation {
			prompt, result, body, purged = nil, nil, nil, old
		}
		job, err := tx.ExecContext(t.Context(), `INSERT INTO gateway_job
(integration_id,conversation_binding_id,slack_channel_id,slack_thread_root_message_id,slack_event_id,slack_prompt_author_id,slack_prompt_message_id,prompt_has_attachments,gateway_request_id,prompt_text,gateway_execution_result_text,gateway_execution_state,gateway_execution_outcome,slack_progress_state,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at,content_purged_at)
VALUES (?,?,'C',?,?,'alice',?,0,?,?,?,'completed','completed','settled',?,?,?,?,?)`, integrationID, bindingID, key, key, key, key, prompt, result, old, old, old, old, purged)
		storetest.Must(t, err)
		jobID, err := job.LastInsertId()
		storetest.Must(t, err)
		for part := range parts {
			_, err = tx.ExecContext(t.Context(), `INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,slack_message_id,created_at,updated_at) VALUES (?,?,?,'delivered','500.000001',?,?)`, jobID, part, body, old, old)
			storetest.Must(t, err)
		}
	}
	storetest.Must(t, tx.Commit())
}

// The observer only forwards the three native retention methods and records
// failures at their return boundary, before Worker.Run cancels each attempt.
// Scope keeps the same observer; promoted ForThread retains native ownership.
type retentionWorkerLoadStore struct {
	*store.Store
	observer *retentionWorkerLoadObserver
}

func (s *retentionWorkerLoadStore) Scope(id int64) storage.Store {
	return &retentionWorkerLoadStore{Store: s.Store.Scope(id).(*store.Store), observer: s.observer}
}
func (s *retentionWorkerLoadStore) RetentionCandidates(ctx context.Context, in gateway.RetentionScan) (gateway.RetentionPage, error) {
	out, err := s.Store.RetentionCandidates(ctx, in)
	s.observer.record(ctx, "RetentionCandidates", err)
	return out, err
}
func (s *retentionWorkerLoadStore) BeginRetention(ctx context.Context, in gateway.RetentionCandidate, policies []gateway.RetentionPolicy, at time.Time) (bool, error) {
	out, err := s.Store.BeginRetention(ctx, in, policies, at)
	s.observer.record(ctx, "BeginRetention", err)
	return out, err
}
func (s *retentionWorkerLoadStore) RetentionStep(ctx context.Context, in gateway.RetentionCandidate, limit int, at time.Time) (gateway.RetentionResult, error) {
	out, err := s.Store.RetentionStep(ctx, in, limit, at)
	s.observer.record(ctx, "RetentionStep", err)
	return out, err
}

type retentionWorkerLoadFailure struct {
	Operation, At, Deadline, ContextError, Error string
	ExpiredContextCancellation                   bool
}

type retentionWorkerLoadObserver struct {
	mu       sync.Mutex
	failures []retentionWorkerLoadFailure
}

func (o *retentionWorkerLoadObserver) record(ctx context.Context, operation string, err error) {
	if err == nil {
		return
	}
	now := time.Now()
	deadline, hasDeadline := ctx.Deadline()
	contextErr := ctx.Err()
	failure := retentionWorkerLoadFailure{Operation: operation, At: now.UTC().Format(time.RFC3339Nano), Error: retentionLoadFailure(err)}
	if hasDeadline {
		failure.Deadline = deadline.UTC().Format(time.RFC3339Nano)
	}
	if contextErr != nil {
		failure.ContextError = contextErr.Error()
	}
	expired := contextErr != nil || hasDeadline && !now.Before(deadline)
	failure.ExpiredContextCancellation = expired && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))
	o.mu.Lock()
	defer o.mu.Unlock()
	o.failures = append(o.failures, failure)
}
func (o *retentionWorkerLoadObserver) snapshot() []retentionWorkerLoadFailure {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]retentionWorkerLoadFailure(nil), o.failures...)
}

type retentionWorkerLoadHandler struct {
	mu                 sync.Mutex
	done               chan struct{}
	once               sync.Once
	targetRows         int64
	rows               int64
	reason             string
	warnings           int
	unexpectedWarnings int
	observedFailures   int
	events             []map[string]any
	observer           *retentionWorkerLoadObserver
	maxRunMS           int64
}

func (h *retentionWorkerLoadHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *retentionWorkerLoadHandler) Handle(_ context.Context, r slog.Record) error {
	var kind, state string
	var rows, workMS int64
	event := map[string]any{"at": r.Time.UTC().Format(time.RFC3339Nano), "message": r.Message, "level": r.Level.String()}
	r.Attrs(func(a slog.Attr) bool {
		event[a.Key] = a.Value.Any()
		switch a.Key {
		case "kind":
			kind = a.Value.String()
		case "state":
			state = a.Value.String()
		case "rows":
			rows = a.Value.Int64()
		case "work_ms":
			workMS = a.Value.Int64()
		}
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, event)
	provenBudgetWarning := false
	if r.Level >= slog.LevelWarn {
		h.warnings++
		if h.observer != nil {
			failures := h.observer.snapshot()
			provenBudgetWarning = len(failures) == h.observedFailures+1 && failures[len(failures)-1].ExpiredContextCancellation && state == "retry" && workMS >= h.maxRunMS
			event["native_failure_count"] = len(failures)
			event["proven_budget_cancellation"] = provenBudgetWarning
			h.observedFailures = len(failures)
		}
		if !provenBudgetWarning {
			h.unexpectedWarnings++
		}
	}
	if kind == string(gateway.RetentionContent) {
		h.rows += rows
	}
	budgetFinished := state == "budget"
	if provenBudgetWarning {
		budgetFinished = true
	}
	if budgetFinished || h.targetRows > 0 && h.rows >= h.targetRows {
		h.reason = "budget"
		if !budgetFinished {
			h.reason = "complete"
		}
		h.once.Do(func() { close(h.done) })
	}
	return nil
}
func (h *retentionWorkerLoadHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *retentionWorkerLoadHandler) WithGroup(string) slog.Handler      { return h }

type retentionLoadLane struct{}

type retentionLoadStats struct {
	SQL, Queries, Transactions, RowsRead, RowsChanged, BodyColumns int64
	MaxTransactionRows                                             int64
	MaxTransactionMS                                               float64
}

func (s retentionLoadStats) minus(before retentionLoadStats) retentionLoadStats {
	s.SQL -= before.SQL
	s.Queries -= before.Queries
	s.Transactions -= before.Transactions
	s.RowsRead -= before.RowsRead
	s.RowsChanged -= before.RowsChanged
	s.BodyColumns -= before.BodyColumns
	return s
}

type retentionLoadProbe struct {
	mu      sync.Mutex
	lanes   map[string]retentionLoadStats
	queries []retentionLoadQuery
	failed  []retentionLoadQuery
	errors  []string
	started chan struct{}
}

type retentionLoadQuery struct {
	sql  string
	args []driver.NamedValue
}

func (p *retentionLoadProbe) lane(ctx context.Context) string {
	if lane, ok := ctx.Value(retentionLoadLane{}).(string); ok {
		return lane
	}
	return "unlabeled"
}
func (p *retentionLoadProbe) update(lane string, fn func(*retentionLoadStats)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.lanes[lane]
	fn(&s)
	p.lanes[lane] = s
}
func (p *retentionLoadProbe) snapshot(lane string) retentionLoadStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lanes[lane]
}
func (p *retentionLoadProbe) discoveryQueries() []retentionLoadQuery {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]retentionLoadQuery(nil), p.queries...)
}
func (p *retentionLoadProbe) sqlErrors() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.errors...)
}
func (p *retentionLoadProbe) failedQueries() []retentionLoadQuery {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]retentionLoadQuery(nil), p.failed...)
}
func (p *retentionLoadProbe) failedQuery(query retentionLoadQuery, err error) {
	if err == nil || err == driver.ErrSkip || err == io.EOF {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.failed) < 10 {
		p.failed = append(p.failed, query)
	}
}
func (p *retentionLoadProbe) recordError(query string, err error) {
	if err == nil || err == driver.ErrSkip {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.errors) < 10 {
		p.errors = append(p.errors, fmt.Sprintf("%s: %v", query[:min(len(query), 180)], err))
	}
}
func (p *retentionLoadProbe) exec(ctx context.Context, query string, result driver.Result, err error) {
	if err == driver.ErrSkip {
		return
	}
	p.recordError(query, err)
	var changed int64
	if err == nil && result != nil {
		text := retry022SQL(query)
		if strings.HasPrefix(text, "update ") || strings.HasPrefix(text, "delete from ") || strings.HasPrefix(text, "insert into ") {
			changed, _ = result.RowsAffected()
		}
	}
	p.update(p.lane(ctx), func(s *retentionLoadStats) { s.SQL++; s.RowsChanged += changed })
	p.mu.Lock()
	started := p.started
	p.mu.Unlock()
	if changed > 0 && started != nil && p.lane(ctx) == "worker-maintenance" {
		select {
		case started <- struct{}{}:
		default:
		}
	}
}
func (p *retentionLoadProbe) rows(ctx context.Context, query string, args []driver.NamedValue, rows driver.Rows, err error) (driver.Rows, error) {
	if err == driver.ErrSkip {
		return rows, err
	}
	p.recordError(query, err)
	p.failedQuery(retentionLoadQuery{query, append([]driver.NamedValue(nil), args...)}, err)
	lane := p.lane(ctx)
	if lane == "discovery" {
		text := strings.ToLower(strings.TrimSpace(query))
		if strings.HasPrefix(text, "select") && (strings.Contains(text, "gateway_job") || strings.Contains(text, "conversation_binding")) {
			p.mu.Lock()
			p.queries = append(p.queries, retentionLoadQuery{query, append([]driver.NamedValue(nil), args...)})
			p.mu.Unlock()
		}
	}
	p.update(lane, func(s *retentionLoadStats) { s.SQL++; s.Queries++ })
	if err != nil {
		return nil, err
	}
	for _, column := range rows.Columns() {
		switch strings.ToLower(column) {
		case "prompt_text", "gateway_execution_result_text", "slack_message_text", "backend_protocol_messages", "backend_protocol_state", "session_value":
			p.update(lane, func(s *retentionLoadStats) { s.BodyColumns++ })
		}
	}
	return retentionLoadRows{Rows: rows, probe: p, lane: lane, query: retentionLoadQuery{query, append([]driver.NamedValue(nil), args...)}}, nil
}

var retentionLoadDriverNumber atomic.Uint64

type retentionLoadDriver struct{ probe *retentionLoadProbe }

func (d retentionLoadDriver) Open(dsn string) (driver.Conn, error) {
	c, err := (&modernsqlite.Driver{}).Open(dsn)
	if err != nil {
		return nil, err
	}
	return &retentionLoadConn{Conn: c, probe: d.probe}, nil
}

type retentionLoadConn struct {
	driver.Conn
	probe *retentionLoadProbe
}

func (c *retentionLoadConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	started := time.Now()
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	lane := c.probe.lane(ctx)
	return &retentionLoadTx{Tx: tx, probe: c.probe, lane: lane, started: started, rowsAtStart: c.probe.snapshot(lane).RowsChanged}, nil
}
func (c *retentionLoadConn) Prepare(query string) (driver.Stmt, error) {
	s, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return retentionLoadStatement{Stmt: s, conn: c, query: query}, nil
}
func (c *retentionLoadConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if preparer, ok := c.Conn.(driver.ConnPrepareContext); ok {
		s, err := preparer.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return retentionLoadStatement{Stmt: s, conn: c, query: query}, nil
	}
	return c.Prepare(query)
}
func (c *retentionLoadConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	r, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	c.probe.exec(ctx, query, r, err)
	return r, err
}
func (c *retentionLoadConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	return c.probe.rows(ctx, query, args, r, err)
}

type retentionLoadTx struct {
	driver.Tx
	probe       *retentionLoadProbe
	lane        string
	started     time.Time
	rowsAtStart int64
	once        sync.Once
}

func (tx *retentionLoadTx) finish() {
	tx.once.Do(func() {
		ms := float64(time.Since(tx.started).Microseconds()) / 1000
		tx.probe.update(tx.lane, func(s *retentionLoadStats) {
			s.Transactions++
			s.MaxTransactionMS = max(s.MaxTransactionMS, ms)
			s.MaxTransactionRows = max(s.MaxTransactionRows, s.RowsChanged-tx.rowsAtStart)
		})
	})
}
func (tx *retentionLoadTx) Commit() error   { defer tx.finish(); return tx.Tx.Commit() }
func (tx *retentionLoadTx) Rollback() error { defer tx.finish(); return tx.Tx.Rollback() }

type retentionLoadStatement struct {
	driver.Stmt
	conn  *retentionLoadConn
	query string
}

func (s retentionLoadStatement) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	var r driver.Result
	var err error
	if executor, ok := s.Stmt.(driver.StmtExecContext); ok {
		r, err = executor.ExecContext(ctx, args)
	} else {
		values := make([]driver.Value, len(args))
		for i, value := range args {
			values[i] = value.Value
		}
		r, err = s.Stmt.Exec(values)
	}
	s.conn.probe.exec(ctx, s.query, r, err)
	return r, err
}
func (s retentionLoadStatement) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	var r driver.Rows
	var err error
	if query, ok := s.Stmt.(driver.StmtQueryContext); ok {
		r, err = query.QueryContext(ctx, args)
	} else {
		values := make([]driver.Value, len(args))
		for i, value := range args {
			values[i] = value.Value
		}
		r, err = s.Stmt.Query(values)
	}
	return s.conn.probe.rows(ctx, s.query, args, r, err)
}

type retentionLoadRows struct {
	driver.Rows
	probe *retentionLoadProbe
	lane  string
	query retentionLoadQuery
}

func (r retentionLoadRows) Next(values []driver.Value) error {
	err := r.Rows.Next(values)
	if err == nil {
		r.probe.update(r.lane, func(s *retentionLoadStats) { s.RowsRead++ })
	} else if err != io.EOF {
		r.probe.recordError("rows.Next", err)
		r.probe.failedQuery(r.query, err)
	}
	return err
}
func (r retentionLoadRows) ColumnTypeDatabaseTypeName(i int) string {
	if rows, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return rows.ColumnTypeDatabaseTypeName(i)
	}
	return ""
}
func (r retentionLoadRows) ColumnTypeScanType(i int) reflect.Type {
	if rows, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return rows.ColumnTypeScanType(i)
	}
	return reflect.TypeFor[any]()
}
func (r retentionLoadRows) ColumnTypeLength(i int) (int64, bool) {
	if rows, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return rows.ColumnTypeLength(i)
	}
	return 0, false
}
func (r retentionLoadRows) ColumnTypeNullable(i int) (bool, bool) {
	if rows, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return rows.ColumnTypeNullable(i)
	}
	return false, false
}
func (r retentionLoadRows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	if rows, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return rows.ColumnTypePrecisionScale(i)
	}
	return 0, 0, false
}

func retentionLoadOpen(t *testing.T) (*store.Store, *sql.DB, *retentionLoadProbe, int64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "retention-load.sqlite")
	prepared, err := sqlitestore.Open(t.Context(), path, true)
	storetest.Must(t, err)
	storetest.Must(t, prepared.Migrate(t.Context()))
	storetest.Must(t, prepared.Close())
	probe := &retentionLoadProbe{lanes: make(map[string]retentionLoadStats)}
	typ := reflect.TypeFor[retentionLoadDriver]()
	storetest.Must(t, registry.RegisterDriver(*sqliteproduct.SQLite3(), typ.PkgPath(), typ.Name()))
	name := fmt.Sprintf("gateway_retention_load_%d", retentionLoadDriverNumber.Add(1))
	sql.Register(name, retentionLoadDriver{probe})
	dsn := path + "?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_txlock=immediate"
	root, err := store.Open(t.Context(), connector.Config{Name: "slack", Driver: name, DSN: dsn, MaxOpenConns: 1, MaxIdleConns: 1})
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, root.Close()) })
	db, err := sql.Open("sqlite", dsn)
	storetest.Must(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { storetest.Must(t, db.Close()) })
	identity := testIdentity("retention-load", "A")
	registerNativeIntegrations(t, root, &identity)
	return root, db, probe, identity.ID
}

func retentionLoadPopulate(t *testing.T, db *sql.DB, integrationID, jobID, bindingID int64, history int, old time.Time) {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	storetest.Must(t, err)
	defer tx.Rollback()
	jobs, err := tx.PrepareContext(t.Context(), `INSERT INTO gateway_job(integration_id,slack_channel_id,slack_thread_root_message_id,slack_event_id,slack_prompt_author_id,slack_prompt_message_id,prompt_has_attachments,gateway_request_id,gateway_execution_state,gateway_execution_outcome,slack_progress_state,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at,content_purged_at)
VALUES (?,'C',?,?,'alice',?,0,?,'completed','completed','settled',?,?,?,?,NULL)`)
	storetest.Must(t, err)
	for i := range history {
		key := fmt.Sprintf("retention-load-history-%d", i)
		_, err = jobs.ExecContext(t.Context(), integrationID, key, key, key, key, old, old, old, old)
		storetest.Must(t, err)
	}
	storetest.Must(t, jobs.Close())
	parts, err := tx.PrepareContext(t.Context(), `INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,slack_message_id,created_at,updated_at) VALUES (?,?,'fixture body','delivered','500.000001',?,?)`)
	storetest.Must(t, err)
	for i := 1; i < 10_000; i++ {
		_, err = parts.ExecContext(t.Context(), jobID, i, old, old)
		storetest.Must(t, err)
	}
	storetest.Must(t, parts.Close())
	_, err = tx.ExecContext(t.Context(), "UPDATE gateway_job SET created_at=?,gateway_execution_updated_at=?,gateway_status_updated_at=?,gateway_execution_finished_at=? WHERE id=?", old, old, old, old, jobID)
	storetest.Must(t, err)
	_, err = tx.ExecContext(t.Context(), "UPDATE slack_outgoing_message SET created_at=?,updated_at=? WHERE job_id=?", old, old, jobID)
	storetest.Must(t, err)
	_, err = tx.ExecContext(t.Context(), "UPDATE conversation_binding SET created_at=?,updated_at=?,last_activity_at=? WHERE id=?", old, old, old, bindingID)
	storetest.Must(t, err)
	storetest.Must(t, tx.Commit())
}

type retentionLoadForegroundResult struct {
	Prompts                      int
	SQL                          int64
	MedianMS, MaxMS, MaxIntakeMS float64
}

func retentionLoadForeground(ctx context.Context, scoped gateway.Store, worker gateway.Worker, prefix string, probe *retentionLoadProbe) (retentionLoadForegroundResult, error) {
	before := probe.snapshot("foreground")
	type result struct {
		elapsed, intake time.Duration
		err             error
	}
	done := make(chan result, 5)
	for i := range 5 {
		go func() {
			ctx := context.WithValue(ctx, retentionLoadLane{}, "foreground")
			key := fmt.Sprintf("retention-load-%s-%d", prefix, i)
			started := time.Now()
			intake, err := retentionLoadPrompt(ctx, scoped, worker, storetest.Message(key, key, "alice"))
			done <- result{time.Since(started), intake, err}
		}()
	}
	values := make([]float64, 0, 5)
	var out retentionLoadForegroundResult
	var firstErr error
	for range 5 {
		r := <-done
		if firstErr == nil {
			firstErr = r.err
		}
		values = append(values, float64(r.elapsed.Microseconds())/1000)
		out.MaxIntakeMS = max(out.MaxIntakeMS, float64(r.intake.Microseconds())/1000)
	}
	sort.Float64s(values)
	out.Prompts, out.SQL = len(values), probe.snapshot("foreground").SQL-before.SQL
	out.MedianMS, out.MaxMS = values[len(values)/2], values[len(values)-1]
	return out, firstErr
}

func retentionLoadPrompt(ctx context.Context, scoped gateway.Store, worker gateway.Worker, m gateway.Message) (time.Duration, error) {
	m.StatusMode = gateway.StatusHybrid
	bound := gateway.ForThread(scoped, m.PhysicalThread())
	started := time.Now()
	accepted, err := (gateway.Intake{Store: bound, StatusMode: gateway.StatusHybrid, Route: storetest.Route("A", "T", "C")}).Accept(ctx, m)
	intake := time.Since(started)
	if err != nil {
		return intake, err
	}
	if !accepted.Accepted || accepted.Duplicate {
		return intake, fmt.Errorf("foreground intake=%+v", accepted)
	}
	finishStatuses := func() error {
		for i := range 8 {
			now := time.Now()
			s, err := bound.ClaimStatus(ctx, now, "urgent")
			if err != nil || s == nil {
				return err
			}
			r := gateway.StatusResult{State: "settled", Acknowledged: true}
			if s.Target == gateway.StatusTargetAgentSession {
				r.AgentStatus, r.SessionStatus = s.SessionState, s.SessionState
			} else {
				r.SlackTS = s.SlackTS
				if r.SlackTS == "" {
					r.SlackTS = fmt.Sprintf("501.%06d", i+1)
				}
			}
			if !s.Terminal {
				r.State, r.NextRefreshAt = "ready", now.Add(time.Hour)
			}
			if err := bound.FinishStatus(ctx, *s, r, now); err != nil {
				return err
			}
		}
		return fmt.Errorf("foreground status did not settle")
	}
	if err = finishStatuses(); err != nil {
		return intake, err
	}
	worker.Store = bound
	worked, err := worker.Step(ctx)
	if err != nil {
		return intake, err
	}
	if !worked {
		return intake, fmt.Errorf("foreground worker did not claim its prompt")
	}
	responses := 0
	for {
		d, err := bound.ClaimDelivery(ctx)
		if err != nil {
			return intake, err
		}
		if d == nil {
			break
		}
		if d.Kind == gateway.DeliveryResponse && d.Text == "The mouse helped the baker." {
			responses++
		}
		if err = bound.Delivered(ctx, d.ID, "502.000001"); err != nil {
			return intake, err
		}
	}
	if responses != 1 {
		return intake, fmt.Errorf("foreground received %d expected backend responses", responses)
	}
	return intake, finishStatuses()
}

type retentionLoadCleanup struct {
	batches, maxRows int
	duration         time.Duration
	err              error
}

func retentionLoadClean(t *testing.T, db *sql.DB, ctx context.Context, retention gateway.RetentionStore, candidate gateway.RetentionCandidate, limit int, pause time.Duration, probe *retentionLoadProbe, started chan<- struct{}) (out retentionLoadCleanup) {
	lane := "maintenance-" + string(candidate.Kind)
	ctx = context.WithValue(ctx, retentionLoadLane{}, lane)
	begin := time.Now()
	defer func() { out.duration = time.Since(begin) }()
	close(started)
	for out.batches < 500 {
		before := probe.snapshot(lane)
		result, err := retention.RetentionStep(ctx, candidate, limit, time.Now())
		if err != nil {
			out.err = err
			return
		}
		out.batches++
		out.maxRows = max(out.maxRows, result.Rows)
		actual := probe.snapshot(lane).RowsChanged - before.RowsChanged
		if out.batches <= 2 {
			var remaining int
			countErr := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_text IS NOT NULL", candidate.JobID).Scan(&remaining)
			t.Logf("retention_batch kind=%s batch=%d result=%+v affected_rows=%d remaining_bodies=%d count_error=%v", candidate.Kind, out.batches, result, actual, remaining, countErr)
		}
		if result.Rows < 0 || result.Rows > limit || actual > int64(limit) {
			out.err = fmt.Errorf("batch exceeded row budget: reported=%d actual=%d limit=%d", result.Rows, actual, limit)
			return
		}
		if result.Done {
			return
		}
		select {
		case <-ctx.Done():
			out.err = ctx.Err()
			return
		case <-time.After(pause):
		}
	}
	out.err = fmt.Errorf("cleanup did not finish within the fixture's 500 batch bound")
	return
}

var _ driver.Rows = retentionLoadRows{}

func retentionLoadFailure(err error) string {
	var issue *gateway.StorageError
	if errors.As(err, &issue) {
		// This probe owns every credential-free query and argument in its database.
		return fmt.Sprintf("%s state=%s cause=%v", issue.Operation, issue.TransactionState, issue.Cause)
	}
	return fmt.Sprint(err)
}

func retentionLoadExplain(ctx context.Context, db *sql.DB, query retentionLoadQuery) ([]string, error) {
	args := make([]any, len(query.args))
	for i, value := range query.args {
		if value.Name == "" {
			args[i] = value.Value
		} else {
			args[i] = sql.Named(value.Name, value.Value)
		}
	}
	rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query.sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			return nil, err
		}
		plan = append(plan, detail)
	}
	return plan, rows.Err()
}
