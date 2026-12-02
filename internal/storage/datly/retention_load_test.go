package datly_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

type retentionLoadLane struct{}

type retentionLoadStats struct {
	SQL, Queries, Transactions, RowsRead, RowsChanged, BodyColumns int64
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
	return &retentionLoadTx{Tx: tx, probe: c.probe, lane: c.probe.lane(ctx), started: started}, nil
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
	probe   *retentionLoadProbe
	lane    string
	started time.Time
	once    sync.Once
}

func (tx *retentionLoadTx) finish() {
	tx.once.Do(func() {
		ms := float64(time.Since(tx.started).Microseconds()) / 1000
		tx.probe.update(tx.lane, func(s *retentionLoadStats) { s.Transactions++; s.MaxTransactionMS = max(s.MaxTransactionMS, ms) })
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
