package datly_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/viant/datly/bootstrap/connector"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/standalone"
	"github.com/viant/datly/standalone/config"
	workread "github.com/viant/slack-ai-gateway/internal/datly/operations/work"
	rr "github.com/viant/slack-ai-gateway/internal/datly/retention/read"
	sessionread "github.com/viant/slack-ai-gateway/internal/datly/sessions/read"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	store "github.com/viant/slack-ai-gateway/internal/storage/datly"
	"github.com/viant/slack-ai-gateway/internal/storetest"
	mysqlproduct "github.com/viant/sqlx/metadata/product/mysql"
	"github.com/viant/sqlx/metadata/registry"
)

// The instrumentation is the same forwarding connection/statement/row probe
// used by the SQLite retention tests. Only the actual driver differs.
type mysqlIndexProbe struct {
	*retentionLoadProbe
	driverName, dsn string
}

type mysqlIndexDriver struct{ probe *retentionLoadProbe }

func (d mysqlIndexDriver) Open(dsn string) (driver.Conn, error) {
	c, err := (&mysqldriver.MySQLDriver{}).Open(dsn)
	if err != nil {
		return nil, err
	}
	return &retentionLoadConn{Conn: c, probe: d.probe}, nil
}

func mysqlIndexOpen(t *testing.T, dsn string) (*store.Store, *sql.DB, *mysqlIndexProbe) {
	t.Helper()
	p := &retentionLoadProbe{lanes: make(map[string]retentionLoadStats)}
	typ := reflect.TypeFor[mysqlIndexDriver]()
	storetest.Must(t, registry.RegisterDriver(*mysqlproduct.MySQL5(), typ.PkgPath(), typ.Name()))
	name := fmt.Sprintf("gateway_mysql_index_%d", retentionLoadDriverNumber.Add(1))
	sql.Register(name, mysqlIndexDriver{p})
	root, err := store.Open(t.Context(), connector.Config{Name: "slack", Driver: name, DSN: dsn,
		MaxOpenConns: 10, MaxIdleConns: 4, ConnMaxLifetimeMs: 300000})
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, root.Close()) })
	db, err := sql.Open("mysql", dsn)
	storetest.Must(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { storetest.Must(t, db.Close()) })
	var version string
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
	if !strings.HasPrefix(version, "8.0.") {
		t.Fatalf("index comparison requires the pinned MySQL 8.0 fixture, got %s", version)
	}
	return root, db, &mysqlIndexProbe{retentionLoadProbe: p, driverName: name, dsn: dsn}
}

type mysqlIndexLatency struct {
	Samples                         int
	MedianMS, P95MS, MaxMS, TotalMS float64
	SQL, RowsChanged, RowsReturned  int64
}

type mysqlIndexPlan struct {
	Operation  string
	SQL        string
	Parameters []any
	Analyze    []string
}

type mysqlIndexMeasurement struct {
	Operations       map[string]mysqlIndexLatency
	Plans            []mysqlIndexPlan
	IndexPages       map[string]int64
	SQLCalibration   map[string]uint64
	AuxiliaryRows    map[string]int
	NativeSQL        int64
	MaxTransactionMS float64
	MaxRetentionRows int64
}

func mysqlIndexDurations(values []time.Duration) mysqlIndexLatency {
	copy := append([]time.Duration(nil), values...)
	sort.Slice(copy, func(i, j int) bool { return copy[i] < copy[j] })
	if len(copy) == 0 {
		return mysqlIndexLatency{}
	}
	ms := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e6 }
	median := ms(copy[len(copy)/2])
	if len(copy)%2 == 0 {
		median = (ms(copy[len(copy)/2-1]) + median) / 2
	}
	var total time.Duration
	for _, value := range copy {
		total += value
	}
	return mysqlIndexLatency{Samples: len(copy), MedianMS: median,
		P95MS: ms(copy[(95*len(copy)+99)/100-1]), MaxMS: ms(copy[len(copy)-1]), TotalMS: ms(total)}
}

func mysqlIndexOperation(t *testing.T, p *mysqlIndexProbe, result *mysqlIndexMeasurement, name string, samples int, fn func(context.Context, int) error) {
	t.Helper()
	ctx := context.WithValue(t.Context(), retentionLoadLane{}, name)
	before := p.snapshot(name)
	values := make([]time.Duration, 0, samples)
	for i := range samples {
		start := time.Now()
		if err := fn(ctx, i); err != nil {
			t.Fatalf("native MySQL index operation %s sample %d: %s", name, i, retentionLoadFailure(err))
		}
		values = append(values, time.Since(start))
	}
	stats := p.snapshot(name).minus(before)
	latency := mysqlIndexDurations(values)
	latency.SQL, latency.RowsChanged, latency.RowsReturned = stats.SQL, stats.RowsChanged, stats.RowsRead
	result.Operations[name] = latency
	result.NativeSQL += stats.SQL
	result.MaxTransactionMS = max(result.MaxTransactionMS, stats.MaxTransactionMS)
}

func mysqlIndexPolicies(data mysqlIndexDataset) []gateway.RetentionPolicy {
	result := make([]gateway.RetentionPolicy, len(data.Integrations))
	for i, identity := range data.Integrations {
		result[i] = gateway.DefaultRetentionPolicy(identity.Name)
		result[i].Enabled = true
	}
	return result
}

func mysqlIndexCandidateScope(root *store.Store, c gateway.RetentionCandidate) gateway.Store {
	return gateway.ForThread(root.Scope(c.IntegrationID), c.Thread)
}

// Read-only component invocation follows the existing metadata-reader fixture.
// The producer's generated SQL is unchanged. Its pool is closed before native
// write/SDK measurements so it cannot add concurrent application capacity.
func mysqlIndexReadMeasurements(t *testing.T, _ *store.Store, db *sql.DB, p *mysqlIndexProbe, data mysqlIndexDataset, history gateway.RetentionCandidate, result *mysqlIndexMeasurement) {
	t.Helper()
	server, err := standalone.New(t.Context(), standalone.Options{RequireLinked: true,
		Holders: []any{&rr.ReaderComponent{}, &workread.ReaderComponent{}, &sessionread.ReaderComponent{}},
		Config: &config.Config{BaseDir: t.TempDir(), Connector: "slack",
			Connectors: []connector.Config{{Name: "slack", Driver: p.driverName, DSN: p.dsn, MaxOpenConns: 10, MaxIdleConns: 4, ConnMaxLifetimeMs: 300000}},
			GoBootstrap: &config.Packages{LinkedOnly: true, Packages: []string{
				reflect.TypeFor[rr.ReaderComponent]().PkgPath(), reflect.TypeFor[workread.ReaderComponent]().PkgPath(), reflect.TypeFor[sessionread.ReaderComponent]().PkgPath(),
			}}}})
	storetest.Must(t, err)
	defer func() { storetest.Must(t, server.Shutdown(context.Background())) }()
	storetest.Must(t, server.Reload(t.Context(), 1))
	input := func(mode string, c gateway.RetentionCandidate) *rr.Input {
		in := &rr.Input{}
		in.SetMode(mode)
		in.SetName(c.IntegrationName)
		in.SetAppID(c.Thread.AppID)
		in.SetWorkspaceID(c.Thread.WorkspaceID)
		in.SetChannelID(c.Thread.ChannelID)
		in.SetRootID(c.Thread.RootTS)
		in.SetID(0)
		in.SetJobID(c.JobID)
		in.SetAfterID(0)
		in.SetAfterAt(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC))
		in.SetCutoff(data.AsOf.Add(-7 * 24 * time.Hour))
		in.SetNow(data.AsOf)
		in.SetLimit(50)
		return in
	}
	invoke := func(ctx context.Context, target dexec.ComponentTarget, in any) (int, error) {
		value, err := server.InvokeComponent(ctx, dexec.ComponentRequest{Target: target, Input: in})
		if err != nil {
			return 0, err
		}
		switch out := value.(type) {
		case *rr.Output:
			if request, ok := in.(*rr.Input); ok && request.Mode == "other_bindings" {
				if len(out.Data) != 1 || out.Data[0].Id == nil || int64(*out.Data[0].Id) != history.BindingID+1 {
					return 0, fmt.Errorf("native binding reference check did not select only the empty historical binding")
				}
			}
			return len(out.Data), nil
		case *workread.Output:
			return len(out.Data), nil
		case *sessionread.Output:
			if len(out.Data) > 0 && len(out.Data[0].GatewayJobs) == 0 {
				return 0, fmt.Errorf("known publication lost its native job projection")
			}
			return len(out.Data), nil
		default:
			return 0, fmt.Errorf("unexpected native reader output %T", value)
		}
	}
	rtarget := dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[rr.ReaderComponent]().PkgPath(), Name: "reader"}, Route: spec.RouteRef{Method: "GET", Path: "/internal/gateway/retention"}}
	parts := data.SoftTargets[101]
	if data.ExtremeTarget.Kind == gateway.RetentionContent {
		parts = data.ExtremeTarget
	}
	type readCase struct {
		name     string
		target   dexec.ComponentTarget
		input    any
		positive bool
	}
	reference := input("other_bindings", history)
	reference.SetID(history.BindingID)
	cases := []readCase{
		{"reader_content_parts", rtarget, input("content_parts", parts), true},
		{"reader_binding_reference", rtarget, reference, true},
	}
	hardTarget := data.HardTargets[0]
	if data.ExtremeTarget.Kind == gateway.RetentionConversation {
		hardTarget = data.ExtremeTarget
	}
	cases = append(cases,
		readCase{"reader_context_outgoing", rtarget, input("outgoing", hardTarget), true},
		readCase{"reader_context_jobs_with_children", rtarget, input("jobs", hardTarget), false},
		readCase{"reader_context_owners", rtarget, input("owners", hardTarget), true})
	stale := &workread.Input{}
	stale.SetMode("stale_thread")
	stale.SetNow(data.AsOf)
	stale.SetCutoff(data.AsOf)
	stale.SetIntegrationID(int(data.ClosedTarget.IntegrationID))
	stale.SetAppID(data.ClosedTarget.Thread.AppID)
	stale.SetWorkspaceID(data.ClosedTarget.Thread.WorkspaceID)
	stale.SetChannelID(data.ClosedTarget.Thread.ChannelID)
	stale.SetSlackThreadRootMessageID(data.ClosedTarget.Thread.RootTS)
	stale.SetFixedThread(true)
	cases = append(cases, readCase{"reader_stale_thread", dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[workread.ReaderComponent]().PkgPath(), Name: "reader"}, Route: spec.RouteRef{Method: "GET", Path: "/internal/gateway/operations/work"}}, stale, true})
	var source, integrationID int64
	var channel, thread string
	storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT initial_integration_id,status_source_job_id,slack_channel_id,slack_thread_root_message_id FROM slack_agent_session_publication ORDER BY id LIMIT 1`).Scan(&integrationID, &source, &channel, &thread))
	var publication gateway.RetentionCandidate
	for _, c := range data.ProtectedTargets {
		if c.JobID == source {
			publication = c
			break
		}
	}
	if publication.JobID == 0 {
		t.Fatal("deterministic publication lacks its protected source job")
	}
	session := &sessionread.Input{}
	session.SetMode("key")
	session.SetIntegrationID(int(integrationID))
	session.SetAppID(publication.Thread.AppID)
	session.SetWorkspaceID(publication.Thread.WorkspaceID)
	session.SetChannelID(channel)
	session.SetSlackThreadRootMessageID(thread)
	session.SetPhysicalThread(true)
	session.SetNow(data.AsOf)
	cases = append(cases, readCase{"reader_session_jobs", dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[sessionread.ReaderComponent]().PkgPath(), Name: "reader"}, Route: spec.RouteRef{Method: "GET", Path: "/internal/gateway/sessions"}}, session, true})
	for _, tc := range cases {
		before := len(p.discoveryQueries())
		capture := context.WithValue(t.Context(), retentionLoadLane{}, "discovery")
		n, err := invoke(capture, tc.target, tc.input)
		storetest.Must(t, err)
		if tc.positive && n == 0 || !tc.positive && n != 0 {
			t.Fatalf("read-only case %s has unexpected warm population: %d rows", tc.name, n)
		}
		mysqlIndexOperation(t, p, result, tc.name, 100, func(ctx context.Context, _ int) error {
			actual, err := invoke(ctx, tc.target, tc.input)
			if err == nil && actual != n {
				return fmt.Errorf("native read-only population changed: got %d want %d", actual, n)
			}
			return err
		})
		queries := p.discoveryQueries()[before:]
		mysqlIndexReplay(t, db, tc.name, queries, result)
	}
}

func mysqlIndexReplay(t *testing.T, db *sql.DB, name string, queries []retentionLoadQuery, result *mysqlIndexMeasurement) {
	t.Helper()
	seen := map[string]bool{}
	for _, q := range queries {
		lower := strings.ToLower(q.sql)
		if strings.Contains(lower, "information_schema") || strings.Contains(lower, "limit 0") || strings.Contains(lower, "where 1=0") {
			continue
		}
		shape := mysqlIndexShape(q.sql)
		if seen[shape] {
			continue
		}
		seen[shape] = true
		args := make([]any, len(q.args))
		for i := range q.args {
			args[i] = q.args[i].Value
		}
		var timings []time.Duration
		var expected int64 = -1
		for i := range 100 {
			start := time.Now()
			rows, err := db.QueryContext(t.Context(), q.sql, args...)
			storetest.Must(t, err)
			var count int64
			columns, err := rows.Columns()
			storetest.Must(t, err)
			values, pointers := make([]sql.RawBytes, len(columns)), make([]any, len(columns))
			for j := range values {
				pointers[j] = &values[j]
			}
			for rows.Next() {
				storetest.Must(t, rows.Scan(pointers...))
				count++
			}
			storetest.Must(t, rows.Err())
			storetest.Must(t, rows.Close())
			timings = append(timings, time.Since(start))
			if i == 0 {
				expected = count
			} else if count != expected {
				t.Fatalf("captured native SQL population changed during replay: %d versus %d", count, expected)
			}
		}
		key := fmt.Sprintf("sql_%s_%x", strings.TrimPrefix(name, "reader_"), sha256.Sum256([]byte(shape)))
		key = key[:min(len(key), len(name)+4+16)]
		latency := mysqlIndexDurations(timings)
		latency.SQL, latency.RowsReturned = 100, expected*100
		result.Operations[key] = latency
	}
}

func mysqlIndexMessage(c gateway.RetentionCandidate, event string) gateway.Message {
	m := storetest.Message(event, c.Thread.RootTS, "alice")
	m.AppID, m.WorkspaceID, m.ChannelID = c.Thread.AppID, c.Thread.WorkspaceID, c.Thread.ChannelID
	m.Surface = gateway.SurfaceChannel
	if strings.HasPrefix(m.ChannelID, "D") {
		m.Surface = gateway.SurfaceDirectMessage
	}
	m.StatusMode = gateway.StatusMessage
	return m
}

func mysqlIndexMeasure(t *testing.T, root *store.Store, db *sql.DB, p *mysqlIndexProbe, data mysqlIndexDataset, fullSDK bool) mysqlIndexMeasurement {
	t.Helper()
	result := mysqlIndexMeasurement{Operations: map[string]mysqlIndexLatency{}, IndexPages: map[string]int64{}}
	result.SQLCalibration = mysqlIndexCalibrate(t, p)
	// Keep this small historical-assignment graph separate from the deterministic
	// base manifest. It exercises both outcomes of the native binding reference
	// anti-join rather than measuring an empty outer candidate set.
	history := mysqlIndexSeedHistory(t, db, data)
	result.AuxiliaryRows = map[string]int{"integration": 2, "conversation_binding": 3, "gateway_job": 100, "slack_outgoing_message": 100}
	mysqlIndexAnalyze(t, db)
	indexRows, err := db.QueryContext(t.Context(), `SELECT CONCAT(table_name,'.',index_name),stat_value FROM mysql.innodb_index_stats WHERE database_name=DATABASE() AND stat_name='size' ORDER BY table_name,index_name`)
	storetest.Must(t, err)
	for indexRows.Next() {
		var name string
		var pages int64
		storetest.Must(t, indexRows.Scan(&name, &pages))
		result.IndexPages[name] = pages
	}
	storetest.Must(t, indexRows.Err())
	storetest.Must(t, indexRows.Close())
	root.StartThreadOwnership()
	policies := mysqlIndexPolicies(data)
	if len(data.Integrations) == 0 || len(data.SoftTargets) < 110 || len(data.HardTargets) < 5 || len(data.RecentTargets) == 0 {
		t.Fatal("index measurement requires the complete deterministic dataset")
	}
	// Capture the real generated SQL on warm read-only paths. Timed operations
	// use different labels so the recorder does not retain duplicate query text.
	warm := context.WithValue(t.Context(), retentionLoadLane{}, "discovery")
	for _, kind := range []gateway.RetentionKind{gateway.RetentionContent, gateway.RetentionConversation} {
		cutoff := data.AsOf.Add(-7 * 24 * time.Hour)
		if kind == gateway.RetentionConversation {
			cutoff = data.AsOf.Add(-60 * 24 * time.Hour)
		}
		scan := gateway.RetentionScan{Kind: kind, Name: data.Integrations[0].Name, Cutoff: cutoff, Limit: 50}
		page, err := root.RetentionCandidates(warm, scan)
		storetest.Must(t, err)
		if len(page.Candidates) == 0 {
			t.Fatalf("empty %s candidate warmup", kind)
		}
		mysqlIndexOperation(t, p, &result, "read_"+string(kind)+"_candidates", 100, func(ctx context.Context, _ int) error {
			page, err := root.RetentionCandidates(ctx, scan)
			if err == nil && len(page.Candidates) == 0 {
				return fmt.Errorf("eligible candidate population disappeared")
			}
			return err
		})
	}
	lookup := data.RecentTargets[0]
	bound := mysqlIndexCandidateScope(root, lookup)
	_, err = bound.GetBinding(warm, gateway.ThreadKey{WorkspaceID: lookup.Thread.WorkspaceID, ChannelID: lookup.Thread.ChannelID, RootTS: lookup.Thread.RootTS})
	storetest.Must(t, err)
	mysqlIndexOperation(t, p, &result, "read_binding", 100, func(ctx context.Context, _ int) error {
		binding, err := bound.GetBinding(ctx, gateway.ThreadKey{WorkspaceID: lookup.Thread.WorkspaceID, ChannelID: lookup.Thread.ChannelID, RootTS: lookup.Thread.RootTS})
		if err == nil && binding == nil {
			return fmt.Errorf("known binding disappeared")
		}
		return err
	})

	// Read-only SQL replay/EXPLAIN helpers add index-sensitive native generated
	// SELECTs here before any eligible fixture row is changed.
	mysqlIndexReadMeasurements(t, root, db, p, data, history, &result)
	// EXPLAIN ANALYZE executes the SELECT: it must see the same still-intact
	// population as the read measurements, never a target already purged below.
	mysqlIndexCapturePlans(t, db, p, &result)

	closed := mysqlIndexCandidateScope(root, data.ClosedTarget)
	_, err = closed.Enqueue(warm, mysqlIndexMessage(data.ClosedTarget, "index-closed-warm"))
	storetest.Must(t, err)
	mysqlIndexOperation(t, p, &result, "enqueue_closed_thread", 100, func(ctx context.Context, i int) error {
		inserted, err := closed.Enqueue(ctx, mysqlIndexMessage(data.ClosedTarget, fmt.Sprintf("index-closed-%03d", i)))
		if err == nil && !inserted {
			return fmt.Errorf("new closure prompt was not recorded")
		}
		return err
	})

	mysqlIndexNativeWrites(t, root, p, data, &result)
	if fullSDK {
		backend := newRetentionFixture(t, "sqlite")
		scoped := root.Scope(data.IntegrationIDs[0])
		_, err := retentionLoadPrompt(warm, scoped, backend.worker, storetest.Message("index-sdk-warm", "index-sdk-warm", "alice"))
		storetest.Must(t, err)
		mysqlIndexOperation(t, p, &result, "sdk_hybrid", 100, func(ctx context.Context, i int) error {
			key := fmt.Sprintf("index-sdk-%03d", i)
			_, err := retentionLoadPrompt(ctx, scoped, backend.worker, storetest.Message(key, key, "alice"))
			return err
		})
	}

	mysqlIndexOperation(t, p, &result, "soft_cleanup", 100, func(ctx context.Context, i int) error {
		r, err := root.RetentionStep(ctx, data.SoftTargets[i], 50, data.AsOf)
		if err == nil && (!r.Done || r.Rows < 1 || r.Rows > 50) {
			return fmt.Errorf("short soft batch was not bounded and complete: %+v", r)
		}
		result.MaxRetentionRows = max(result.MaxRetentionRows, int64(r.Rows))
		return err
	})
	var hardValues []time.Duration
	beforeHard := p.snapshot("hard_cleanup")
	hardContext := context.WithValue(t.Context(), retentionLoadLane{}, "hard_cleanup")
	for _, original := range data.HardTargets {
		if len(hardValues) >= 100 {
			break
		}
		begun, err := root.BeginRetention(hardContext, original, policies, data.AsOf)
		storetest.Must(t, err)
		if !begun {
			t.Fatal("old coherent context did not qualify for hard cleanup")
		}
		c := original
		c.Kind = gateway.RetentionResume
		for {
			start := time.Now()
			r, err := root.RetentionStep(hardContext, c, 50, data.AsOf)
			hardValues = append(hardValues, time.Since(start))
			storetest.Must(t, err)
			if r.Rows < 0 || r.Rows > 50 || !r.Done && r.Rows == 0 {
				t.Fatalf("hard batch exceeded row budget or stalled: %+v", r)
			}
			result.MaxRetentionRows = max(result.MaxRetentionRows, int64(r.Rows))
			if r.Done {
				break
			}
		}
	}
	stats := p.snapshot("hard_cleanup").minus(beforeHard)
	hard := mysqlIndexDurations(hardValues)
	hard.SQL, hard.RowsChanged, hard.RowsReturned = stats.SQL, stats.RowsChanged, stats.RowsRead
	result.Operations["hard_cleanup"] = hard
	result.NativeSQL += hard.SQL
	result.MaxTransactionMS = max(result.MaxTransactionMS, stats.MaxTransactionMS)
	if hard.Samples < 100 {
		t.Fatalf("insufficient hard cleanup samples: %d", hard.Samples)
	}
	if data.ExtremeTarget.JobID != 0 || data.ExtremeTarget.BindingID != 0 {
		mysqlIndexExtremeCleanup(t, root, p, data, &result)
	}
	if failures := p.sqlErrors(); len(failures) != 0 {
		t.Fatalf("index comparison observed native SQL failures: %v", failures)
	}
	return result
}

// Calibrate the reused driver probe against ten real binary-protocol prepared
// executions and MySQL's per-connection counters. The monitor has no selected
// database, so its own queries are excluded from the owned-schema totals.
func mysqlIndexCalibrate(t *testing.T, p *mysqlIndexProbe) map[string]uint64 {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(p.dsn)
	storetest.Must(t, err)
	cfg.DBName = ""
	monitor, err := sql.Open("mysql", cfg.FormatDSN())
	storetest.Must(t, err)
	defer monitor.Close()
	monitor.SetMaxOpenConns(1)
	wrapped, err := sql.Open(p.driverName, p.dsn)
	storetest.Must(t, err)
	defer wrapped.Close()
	wrapped.SetMaxOpenConns(1)
	wrapped.SetMaxIdleConns(1)
	connection, err := wrapped.Conn(t.Context())
	storetest.Must(t, err)
	defer connection.Close()
	var connectionID uint64
	storetest.Must(t, connection.QueryRowContext(t.Context(), "SELECT CONNECTION_ID()").Scan(&connectionID))
	statement, err := connection.PrepareContext(t.Context(), "SELECT ? AS index_probe_calibration")
	storetest.Must(t, err)
	defer statement.Close()
	preparedExecutions := func() uint64 {
		var name string
		var count uint64
		storetest.Must(t, connection.QueryRowContext(t.Context(), "SHOW SESSION STATUS LIKE 'Com_stmt_execute'").Scan(&name, &count))
		if name != "Com_stmt_execute" {
			t.Fatalf("unexpected prepared execution counter %q", name)
		}
		return count
	}
	read := func() map[string]uint64 {
		rows, err := monitor.QueryContext(t.Context(), `SELECT v.VARIABLE_NAME,CAST(v.VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.threads t JOIN performance_schema.status_by_thread v USING(THREAD_ID) WHERE t.PROCESSLIST_ID=? AND v.VARIABLE_NAME IN ('Questions','Com_stmt_execute')`, connectionID)
		storetest.Must(t, err)
		defer rows.Close()
		out := map[string]uint64{}
		for rows.Next() {
			var name string
			var count uint64
			storetest.Must(t, rows.Scan(&name, &count))
			out[name] = count
		}
		storetest.Must(t, rows.Err())
		return out
	}
	// Com_xxx is not exposed by every server's status_by_thread table. Read
	// that counter on the pinned session; put SHOW outside the Questions span.
	preparedBefore := preparedExecutions()
	before := read()
	ctx := context.WithValue(t.Context(), retentionLoadLane{}, "index_sql_calibration")
	probeBefore := p.snapshot("index_sql_calibration")
	for value := int64(1); value <= 10; value++ {
		var actual int64
		storetest.Must(t, statement.QueryRowContext(ctx, value).Scan(&actual))
		if actual != value {
			t.Fatalf("forwarded native driver changed prepared value: got %d want %d", actual, value)
		}
	}
	after := read()
	preparedAfter := preparedExecutions()
	observed := p.snapshot("index_sql_calibration").SQL - probeBefore.SQL
	if observed != 10 || preparedAfter != preparedBefore+10 || after["Questions"] != before["Questions"]+10 {
		t.Fatalf("prepared SQL counter calibration failed: forwarded=%d questions=%d..%d executions=%d..%d", observed, before["Questions"], after["Questions"], preparedBefore, preparedAfter)
	}
	return map[string]uint64{"known_prepared_queries": 10, "forwarded_queries": uint64(observed), "Questions": after["Questions"] - before["Questions"], "Com_stmt_execute": preparedAfter - preparedBefore}
}

func mysqlIndexNativeWrites(t *testing.T, root *store.Store, p *mysqlIndexProbe, data mysqlIndexDataset, result *mysqlIndexMeasurement) {
	t.Helper()
	type sample struct {
		bound gateway.Store
		job   *gateway.GatewayJob
	}
	items := make([]sample, 100)
	first := data.Integrations[0]
	for i := range items {
		key := fmt.Sprintf("index-write-%03d", i)
		m := storetest.Message(key, key, "alice")
		m.AppID, m.WorkspaceID = first.AppID, first.WorkspaceID
		m.StatusMode = gateway.StatusMessage
		items[i].bound = gateway.ForThread(root.Scope(first.ID), m.PhysicalThread())
	}
	mysqlIndexOperation(t, p, result, "enqueue", len(items), func(ctx context.Context, i int) error {
		key := fmt.Sprintf("index-write-%03d", i)
		m := storetest.Message(key, key, "alice")
		m.AppID, m.WorkspaceID = first.AppID, first.WorkspaceID
		m.StatusMode = gateway.StatusMessage
		inserted, err := items[i].bound.Enqueue(ctx, m)
		if err == nil && !inserted {
			return fmt.Errorf("fresh prompt was not inserted")
		}
		return err
	})
	for i := range items {
		job, err := items[i].bound.ClaimJob(t.Context())
		storetest.Must(t, err)
		if job == nil {
			t.Fatal("newly inserted prompt was not claimable")
		}
		items[i].job = job
	}
	mysqlIndexOperation(t, p, result, "bind_job", len(items), func(ctx context.Context, i int) error {
		_, err := items[i].bound.BindJob(ctx, items[i].job.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
		return err
	})
	mysqlIndexOperation(t, p, result, "complete_job", len(items), func(ctx context.Context, i int) error {
		return items[i].bound.Complete(ctx, items[i].job.ID, items[i].job.GatewayRequestID, "fixture native answer", []gateway.ReplyPart{{Text: "fixture native answer", Format: gateway.ReplyPlain}})
	})
	deliveries := make([]*gateway.SlackOutgoingMessage, len(items))
	for i := range items {
		outgoing, err := items[i].bound.ClaimDelivery(t.Context())
		storetest.Must(t, err)
		if outgoing == nil {
			t.Fatal("completed prompt did not have a response to deliver")
		}
		deliveries[i] = outgoing
	}
	mysqlIndexOperation(t, p, result, "deliver_message", len(items), func(ctx context.Context, i int) error {
		return items[i].bound.Delivered(ctx, deliveries[i].ID, "700.000001")
	})
}

func mysqlIndexExtremeCleanup(t *testing.T, root *store.Store, p *mysqlIndexProbe, data mysqlIndexDataset, result *mysqlIndexMeasurement) {
	t.Helper()
	c := data.ExtremeTarget
	ctx := context.WithValue(t.Context(), retentionLoadLane{}, "extreme_cleanup")
	if c.Kind == gateway.RetentionConversation {
		begun, err := root.BeginRetention(ctx, c, mysqlIndexPolicies(data), data.AsOf)
		storetest.Must(t, err)
		if !begun {
			t.Fatal("extreme old context did not qualify")
		}
		c.Kind = gateway.RetentionResume
	}
	before := p.snapshot("extreme_cleanup")
	var durations []time.Duration
	for n := 0; ; n++ {
		if n > 2000 {
			t.Fatal("extreme cleanup did not finish within its bounded fixture")
		}
		start := time.Now()
		r, err := root.RetentionStep(ctx, c, 50, data.AsOf)
		durations = append(durations, time.Since(start))
		storetest.Must(t, err)
		if r.Rows < 0 || r.Rows > 50 || !r.Done && r.Rows == 0 {
			t.Fatalf("extreme batch exceeded limit or stalled: %+v", r)
		}
		result.MaxRetentionRows = max(result.MaxRetentionRows, int64(r.Rows))
		if r.Done {
			break
		}
	}
	stats := p.snapshot("extreme_cleanup").minus(before)
	latency := mysqlIndexDurations(durations)
	latency.SQL, latency.RowsChanged, latency.RowsReturned = stats.SQL, stats.RowsChanged, stats.RowsRead
	result.Operations["extreme_cleanup"] = latency
	result.NativeSQL += stats.SQL
	result.MaxTransactionMS = max(result.MaxTransactionMS, stats.MaxTransactionMS)
}

var mysqlIndexSchemaPattern = regexp.MustCompile(`saigt_[0-9a-f]{16}`)

func mysqlIndexShape(query string) string {
	return mysqlIndexSchemaPattern.ReplaceAllString(strings.Join(strings.Fields(query), " "), "<owned-fixture>")
}

func mysqlIndexCapturePlans(t *testing.T, db *sql.DB, p *mysqlIndexProbe, result *mysqlIndexMeasurement) {
	t.Helper()
	seen := map[string]bool{}
	for _, q := range p.discoveryQueries() {
		lower := strings.ToLower(q.sql)
		if strings.Contains(lower, "information_schema") || strings.Contains(lower, "limit 0") || strings.Contains(lower, "where 1=0") {
			continue
		}
		shape := mysqlIndexShape(q.sql)
		if seen[shape] {
			continue
		}
		seen[shape] = true
		args := make([]any, len(q.args))
		for i := range q.args {
			args[i] = q.args[i].Value
		}
		rows, err := db.QueryContext(t.Context(), "EXPLAIN ANALYZE "+q.sql, args...)
		storetest.Must(t, err)
		plan := mysqlIndexPlan{Operation: fmt.Sprintf("generated_%x", sha256.Sum256([]byte(shape)))[:26], SQL: q.sql, Parameters: args}
		for rows.Next() {
			var line string
			storetest.Must(t, rows.Scan(&line))
			plan.Analyze = append(plan.Analyze, line)
		}
		storetest.Must(t, rows.Err())
		storetest.Must(t, rows.Close())
		result.Plans = append(result.Plans, plan)
	}
}
