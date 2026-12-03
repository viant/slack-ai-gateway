package datly_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/retention"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// The SQL audit intentionally omits pacing. This separate opt-in integration
// probe checks the unchanged production worker and foreground SDK together.
func TestRetentionMySQLIndexWorker(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL worker probe")
	}
	for _, variant := range mysqlIndexVariants {
		t.Run(variant.Name, func(t *testing.T) {
			root, db, probe := mysqlIndexOpen(t, storetest.MySQLDSN(t))
			mysqlIndexApplyVariant(t, db, variant)
			data := mysqlIndexSeed(t, root, db, "control")
			mysqlIndexAnalyze(t, db)
			root.StartThreadOwnership()
			protectedBefore := mysqlIndexProtectedDigest(t, db)
			backend := newRetentionFixture(t, "sqlite")
			scoped := root.Scope(data.IntegrationIDs[0])
			_, err := retentionLoadPrompt(t.Context(), scoped, backend.worker, storetest.Message("mysql-worker-warm", "mysql-worker-warm", "alice"))
			storetest.Must(t, err)
			before, err := retentionLoadForeground(t.Context(), scoped, backend.worker, "mysql-worker-before", probe.retentionLoadProbe)
			storetest.Must(t, err)
			policy := gateway.DefaultRetentionPolicy(data.Integrations[0].Name)
			policy.Enabled, policy.Interval, policy.MaxRun, policy.BatchSize, policy.BatchPause = true, 30*time.Second, 5*time.Second, 50, 100*time.Millisecond
			observer := &retentionWorkerLoadObserver{}
			handler := &retentionWorkerLoadHandler{done: make(chan struct{}), observer: observer, maxRunMS: policy.MaxRun.Milliseconds()}
			maintenance := retention.New(&retentionWorkerLoadStore{Store: root, observer: observer}, []gateway.RetentionPolicy{policy}, slog.New(handler))
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), retentionLoadLane{}, "worker-maintenance"))
			defer cancel()
			storetest.Must(t, maintenance.Prepare(ctx))
			initial := probe.snapshot("worker-maintenance")
			started := make(chan struct{}, 1)
			probe.mu.Lock()
			probe.started = started
			probe.mu.Unlock()
			completed := make(chan error, 1)
			go func() { completed <- maintenance.Run(ctx) }()
			go func() {
				select {
				case <-handler.done:
					cancel()
				case <-time.After(policy.Interval + policy.MaxRun + 10*time.Second):
					cancel()
				case <-ctx.Done():
				}
			}()
			select {
			case <-started:
			case err := <-completed:
				t.Fatalf("MySQL worker stopped before maintenance: %v", err)
			case <-ctx.Done():
				t.Fatal("MySQL worker did not start its first maintenance window")
			}
			during, err := retentionLoadForeground(t.Context(), scoped, backend.worker, "mysql-worker-during", probe.retentionLoadProbe)
			storetest.Must(t, err)
			storetest.Must(t, <-completed)
			handler.mu.Lock()
			reason, warnings, unexpected := handler.reason, handler.warnings, handler.unexpectedWarnings
			events := append([]map[string]any(nil), handler.events...)
			handler.mu.Unlock()
			if reason != "budget" || unexpected != 0 {
				t.Errorf("worker stop=%q unexpected warnings=%d", reason, unexpected)
			}
			failures := observer.snapshot()
			for _, failure := range failures {
				if !failure.ExpiredContextCancellation {
					t.Errorf("unexpected maintenance failure: %+v", failure)
				}
			}
			if warnings != len(failures) {
				t.Errorf("maintenance warnings=%d recorded failures=%d", warnings, len(failures))
			}
			for _, issue := range probe.sqlErrors() {
				if len(failures) == 0 || !(strings.Contains(issue, "context canceled") || strings.Contains(issue, "context deadline exceeded")) {
					t.Errorf("unexpected SQL failure: %s", issue)
				}
			}
			stats := probe.snapshot("worker-maintenance").minus(initial)
			if stats.MaxTransactionRows > 50 {
				t.Errorf("maintenance transaction changed %d rows", stats.MaxTransactionRows)
			}
			if before.SQL != during.SQL {
				t.Errorf("foreground SQL changed: before=%d during=%d", before.SQL, during.SQL)
			}
			if mysqlIndexProtectedDigest(t, db) != protectedBefore {
				t.Error("worker or foreground modified protected background rows")
			}
			var inconsistent int
			storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM gateway_job j WHERE j.content_purged_at IS NOT NULL AND (j.prompt_text IS NOT NULL OR j.gateway_execution_result_text IS NOT NULL OR EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_message_text IS NOT NULL))`).Scan(&inconsistent))
			if inconsistent != 0 {
				t.Errorf("worker left %d inconsistent content markers", inconsistent)
			}
			encoded, err := json.Marshal(struct {
				Variant              mysqlIndexVariant
				Maintenance          retentionLoadStats
				Baseline, Foreground retentionLoadForegroundResult
				Warnings             int
				Failures             []retentionWorkerLoadFailure
				Events               []map[string]any
			}{variant, stats, before, during, warnings, failures, events})
			storetest.Must(t, err)
			t.Logf("mysql_retention_index_worker %s", encoded)
		})
	}
}
