package datly_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/viant/datly/bootstrap/connector"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/standalone"
	"github.com/viant/datly/standalone/config"
	sessionread "github.com/viant/slack-ai-gateway/internal/datly/sessions/read"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	store "github.com/viant/slack-ai-gateway/internal/storage/datly"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const mysqlIndexReviewJobs = 10000

// This separate audit covers the completed-job needs_review UNION branch. The
// ordinary publication fixture exercises its pointer branches, which can find
// at most two of these jobs and cannot prove the review branch's cost.
func TestRetentionMySQLIndexReviewAudit(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL review index audit")
	}
	if os.Getenv("SLACK_AI_GATEWAY_MYSQL_TEST_DSN") == "" {
		t.Skip("set SLACK_AI_GATEWAY_MYSQL_TEST_DSN for an isolated administrative connection")
	}
	asOf := time.Now().UTC().Truncate(time.Millisecond)
	measurements := map[string][]mysqlIndexMeasurement{}
	digest := ""
	rounds := 3
	for round := 1; round <= rounds; round++ {
		t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
			for position := range mysqlIndexVariants {
				variant := mysqlIndexVariants[(position+round-1)%len(mysqlIndexVariants)]
				t.Run(variant.Name, func(t *testing.T) {
					started := time.Now()
					root, db, probe := mysqlIndexOpen(t, storetest.MySQLDSN(t))
					mysqlIndexApplyVariant(t, db, variant)
					data := mysqlIndexSeedAt(t, root, db, "main", asOf)
					target := mysqlIndexSeedReview(t, db, &data)
					if digest != "" && digest != data.Digest {
						t.Fatalf("review dataset differs across variants: expected=%s actual=%s", digest, data.Digest)
					}
					digest = data.Digest
					mysqlIndexAnalyze(t, db)
					measurement := mysqlIndexMeasureReview(t, root, db, probe, data, target)
					measurements[variant.Name] = append(measurements[variant.Name], measurement)
					result := struct {
						Scale                 string
						Round                 int
						Variant               mysqlIndexVariant
						AsOf                  time.Time
						Bindings, Jobs, Parts int
						Digest                string
						Server                map[string]any
						Measurement           mysqlIndexMeasurement
						TotalMS               float64
						HostLoad              string
					}{"review_large", round, variant, asOf, data.Bindings, data.Jobs, data.Parts, data.Digest,
						mysqlIndexServer(t, db), measurement, float64(time.Since(started).Microseconds()) / 1000, mysqlIndexHostLoad()}
					encoded, err := json.Marshal(result)
					storetest.Must(t, err)
					t.Logf("mysql_retention_index_audit %s", encoded)
				})
			}
		})
		if round == 3 && mysqlIndexNoisy(measurements) {
			rounds = 5
			t.Log("mysql_retention_index_audit_noise: adding review rounds 4 and 5 because repeated p95 differs by more than 20% and 2ms")
		}
	}
	if rounds == 5 && mysqlIndexNoisy(measurements) {
		t.Log("mysql_retention_index_audit_inconclusive: review measurement noise requires retaining affected indexes")
	}
}

// The main distribution stays unchanged. This explicitly reported auxiliary
// graph adds one review binding with 10,000 completed jobs, delivered-only
// response parts and one publication pointing to its first and last jobs.
func mysqlIndexSeedReview(t *testing.T, db *sql.DB, data *mysqlIndexDataset) gateway.RetentionCandidate {
	t.Helper()
	identity := data.Integrations[0]
	const channel, thread = "C", "index-review-large"
	at := data.AsOf.Add(-30 * 24 * time.Hour)
	parent, err := db.ExecContext(t.Context(), `INSERT INTO conversation_binding
(integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at)
VALUES (?,?,?,'index-review-backend','shared_channel','shared','shared','needs_review',?,?,?)`, identity.ID, channel, thread, at, at, at)
	storetest.Must(t, err)
	bindingID, err := parent.LastInsertId()
	storetest.Must(t, err)
	var firstJobID, firstPartID int64
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COALESCE(MAX(id),0)+1 FROM gateway_job").Scan(&firstJobID))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COALESCE(MAX(id),0)+1 FROM slack_outgoing_message").Scan(&firstPartID))
	jobs := newMySQLIndexBatch(t, db, "gateway_job", "id,gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_text,prompt_has_attachments,gateway_execution_state,gateway_execution_outcome,gateway_execution_result_text,slack_progress_state,slack_progress_revision,slack_progress_sent_revision,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at")
	prompt, answer := strings.Repeat("p", 256), strings.Repeat("r", 1024)
	for n := 0; n < mysqlIndexReviewJobs; n++ {
		id := firstJobID + int64(n)
		finished := at.Add(time.Duration((n*37)%1000) * time.Millisecond)
		jobs.add(id, fmt.Sprintf("index-review-request-%05d", n), identity.ID, bindingID, fmt.Sprintf("index-review-event-%05d", n), channel, thread, fmt.Sprintf("1800000000.%06d", n), "alice", prompt, 0, "completed", "completed", answer, "settled", 1, 1, at, at, at, finished)
	}
	jobs.flush()
	parts := newMySQLIndexBatch(t, db, "slack_outgoing_message", "id,job_id,slack_message_index,slack_message_text,slack_delivery_state,slack_message_id,created_at,updated_at")
	for n := 0; n < mysqlIndexReviewJobs; n++ {
		parts.add(firstPartID+int64(n), firstJobID+int64(n), 0, strings.Repeat("b", 128), "delivered", fmt.Sprintf("1800000001.%06d", n), at, at)
	}
	parts.flush()
	_, err = db.ExecContext(t.Context(), `INSERT INTO slack_agent_session_publication
(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,slack_agent_desired_status,slack_agent_observed_status,slack_session_observed_status,slack_publication_revision,slack_publication_sent_revision,slack_publication_state,created_at,updated_at)
VALUES (?,?,?,?,?,'alice','suspended','suspended','suspended',1,1,'settled',?,?)`, identity.ID, channel, thread, firstJobID+mysqlIndexReviewJobs-1, firstJobID, at, at)
	storetest.Must(t, err)
	data.Name, data.Bindings, data.Jobs, data.Parts = "review_large", data.Bindings+1, data.Jobs+mysqlIndexReviewJobs, data.Parts+mysqlIndexReviewJobs
	data.Publications++
	data.Digest = mysqlIndexDatasetDigest(t, db)
	return gateway.RetentionCandidate{IntegrationName: identity.Name, IntegrationID: identity.ID, BindingID: bindingID, JobID: firstJobID, At: at,
		Thread: gateway.PhysicalThreadKey{AppID: identity.AppID, WorkspaceID: identity.WorkspaceID, ChannelID: channel, RootTS: thread}}
}

func mysqlIndexMeasureReview(t *testing.T, _ *store.Store, db *sql.DB, probe *mysqlIndexProbe, data mysqlIndexDataset, target gateway.RetentionCandidate) mysqlIndexMeasurement {
	t.Helper()
	result := mysqlIndexMeasurement{Operations: map[string]mysqlIndexLatency{}, IndexPages: map[string]int64{}, SQLCalibration: mysqlIndexCalibrate(t, probe)}
	rows, err := db.QueryContext(t.Context(), `SELECT CONCAT(table_name,'.',index_name),stat_value FROM mysql.innodb_index_stats WHERE database_name=DATABASE() AND stat_name='size' ORDER BY table_name,index_name`)
	storetest.Must(t, err)
	for rows.Next() {
		var name string
		var pages int64
		storetest.Must(t, rows.Scan(&name, &pages))
		result.IndexPages[name] = pages
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	server, err := standalone.New(t.Context(), standalone.Options{RequireLinked: true,
		Holders: []any{&sessionread.ReaderComponent{}},
		Config: &config.Config{BaseDir: t.TempDir(), Connector: "slack",
			Connectors:  []connector.Config{{Name: "slack", Driver: probe.driverName, DSN: probe.dsn, MaxOpenConns: 10, MaxIdleConns: 4, ConnMaxLifetimeMs: 300000}},
			GoBootstrap: &config.Packages{LinkedOnly: true, Packages: []string{reflect.TypeFor[sessionread.ReaderComponent]().PkgPath()}}}})
	storetest.Must(t, err)
	defer func() { storetest.Must(t, server.Shutdown(context.Background())) }()
	storetest.Must(t, server.Reload(t.Context(), 1))
	in := &sessionread.Input{}
	in.SetMode("key")
	in.SetIntegrationID(int(target.IntegrationID))
	in.SetPhysicalThread(true)
	in.SetAppID(target.Thread.AppID)
	in.SetWorkspaceID(target.Thread.WorkspaceID)
	in.SetChannelID(target.Thread.ChannelID)
	in.SetSlackThreadRootMessageID(target.Thread.RootTS)
	in.SetNow(data.AsOf)
	component := dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[sessionread.ReaderComponent]().PkgPath(), Name: "reader"}, Route: spec.RouteRef{Method: "GET", Path: "/internal/gateway/sessions"}}
	invoke := func(ctx context.Context) error {
		value, err := server.InvokeComponent(ctx, dexec.ComponentRequest{Target: component, Input: in})
		if err != nil {
			return err
		}
		out, ok := value.(*sessionread.Output)
		if !ok || len(out.Data) != 1 {
			return fmt.Errorf("review publication count/type changed: %T", value)
		}
		projection := out.Data[0]
		if projection.InitialIntegrationId != int(target.IntegrationID) || projection.SlackChannelId != target.Thread.ChannelID || projection.SlackThreadRootMessageId != target.Thread.RootTS || len(projection.GatewayJobs) != mysqlIndexReviewJobs {
			return fmt.Errorf("review query did not project its complete %d-job binding", mysqlIndexReviewJobs)
		}
		for n, job := range projection.GatewayJobs {
			if job.Id == nil || *job.Id != int(target.JobID)+n || job.BindingState != "needs_review" || job.GatewayExecutionState == nil || *job.GatewayExecutionState != "completed" || job.Pending == nil || *job.Pending != 0 || job.Bad == nil || *job.Bad != 0 {
				return fmt.Errorf("review projection lost its completed delivered-only branch at job %d", n)
			}
		}
		return nil
	}
	capture := context.WithValue(t.Context(), retentionLoadLane{}, "discovery")
	storetest.Must(t, invoke(capture))
	mysqlIndexOperation(t, probe, &result, "reader_session_jobs_review_large", 100, func(ctx context.Context, _ int) error { return invoke(ctx) })
	mysqlIndexReplay(t, db, "reader_session_jobs_review_large", probe.discoveryQueries(), &result)
	mysqlIndexCapturePlans(t, db, probe, &result)
	branchExecuted := false
	for _, plan := range result.Plans {
		if mysqlIndexReviewBranchExecuted(plan) {
			branchExecuted = true
		}
	}
	if !branchExecuted {
		encoded, err := json.Marshal(result.Plans)
		storetest.Must(t, err)
		t.Fatalf("EXPLAIN ANALYZE did not prove the second needs_review UNION branch executed: %s", encoded)
	}
	if failures := probe.sqlErrors(); len(failures) != 0 {
		t.Fatalf("review index comparison observed native SQL failures: %v", failures)
	}
	return result
}

var mysqlIndexReviewActual = regexp.MustCompile(`\brows=([0-9.eE+\-]+)\s+loops=([0-9.eE+\-]+)`)

// The producer's second UNION member is its binding.needs_review path. Checking
// that direct child's actual count avoids accepting an unrelated root/pub loop.
// The 10,000-job semantic assertion above independently excludes all other
// producer branches: no job is active, all parts are delivered, and the sole
// publication has only two job pointers.
func mysqlIndexReviewBranchExecuted(plan mysqlIndexPlan) bool {
	sqlText := strings.ReplaceAll(strings.ToLower(plan.SQL), "`", "")
	if !strings.Contains(strings.ReplaceAll(sqlText, " ", ""), "binding.gateway_binding_state='needs_review'") {
		return false
	}
	lines := strings.Split(strings.Join(plan.Analyze, "\n"), "\n")
	for n, line := range lines {
		if !strings.Contains(strings.ToLower(line), "union materialize") {
			continue
		}
		parentIndent := strings.Index(line, "->")
		childIndent := -1
		var children []string
		for _, following := range lines[n+1:] {
			indent := strings.Index(following, "->")
			if indent < 0 {
				continue
			}
			if indent <= parentIndent {
				break
			}
			if childIndent == -1 {
				childIndent = indent
			}
			if indent == childIndent {
				children = append(children, following)
			}
		}
		if len(children) != 5 {
			continue
		}
		actual := mysqlIndexReviewActual.FindStringSubmatch(children[1])
		if len(actual) != 3 {
			continue
		}
		rows, errRows := strconv.ParseFloat(actual[1], 64)
		loops, errLoops := strconv.ParseFloat(actual[2], 64)
		if errRows == nil && errLoops == nil && rows*loops >= mysqlIndexReviewJobs && loops > 0 {
			return true
		}
	}
	return false
}
