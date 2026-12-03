package datly_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type mysqlIndexVariant struct {
	Name         string
	DropBinding  bool
	DropOutgoing bool
}

var mysqlIndexVariants = []mysqlIndexVariant{
	{Name: "A"},
	{Name: "B", DropBinding: true},
	{Name: "C", DropOutgoing: true},
	{Name: "D", DropBinding: true, DropOutgoing: true},
}

// TestRetentionMySQLIndexAudit owns every database it changes. Dataset setup and
// assertion SQL are separate from the native operations being timed. Results
// are diagnostic decision inputs, never machine-speed-dependent CI assertions.
func TestRetentionMySQLIndexAudit(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the isolated MySQL index audit")
	}
	if os.Getenv("SLACK_AI_GATEWAY_MYSQL_TEST_DSN") == "" {
		t.Skip("set SLACK_AI_GATEWAY_MYSQL_TEST_DSN for an isolated administrative connection")
	}
	asOf := time.Now().UTC().Truncate(time.Millisecond)
	digests := map[string]string{}
	for _, scale := range []string{"control", "main", "extreme_binding", "extreme_parts_0", "extreme_parts_50", "extreme_parts_90"} {
		t.Run(scale, func(t *testing.T) {
			rounds := 3
			measurements := map[string][]mysqlIndexMeasurement{}
			if scale == "control" {
				rounds = 1
			}
			for round := 1; round <= rounds; round++ {
				t.Run(fmt.Sprintf("round_%d", round), func(t *testing.T) {
					for position := range mysqlIndexVariants {
						variant := mysqlIndexVariants[(position+round-1)%len(mysqlIndexVariants)]
						t.Run(variant.Name, func(t *testing.T) {
							started := time.Now()
							dsn := storetest.MySQLDSN(t)
							root, db, probe := mysqlIndexOpen(t, dsn)
							mysqlIndexApplyVariant(t, db, variant)
							data := mysqlIndexSeedAt(t, root, db, scale, asOf)
							if digest, ok := digests[scale]; ok && digest != data.Digest {
								t.Fatalf("dataset differs across variants: scale=%s expected=%s actual=%s", scale, digest, data.Digest)
							}
							digests[scale] = data.Digest
							mysqlIndexAnalyze(t, db)
							server := mysqlIndexServer(t, db)
							protectedBefore := mysqlIndexProtectedDigest(t, db)
							measurement := mysqlIndexMeasure(t, root, db, probe, data, scale == "main")
							if mysqlIndexProtectedDigest(t, db) != protectedBefore {
								t.Fatal("measurement modified protected jobs or their outgoing messages")
							}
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
							}{scale, round, variant, asOf, data.Bindings, data.Jobs, data.Parts, data.Digest,
								server, measurement, float64(time.Since(started).Microseconds()) / 1000, mysqlIndexHostLoad()}
							encoded, err := json.Marshal(result)
							storetest.Must(t, err)
							t.Logf("mysql_retention_index_audit %s", encoded)
						})
					}
				})
				if round == 3 && mysqlIndexNoisy(measurements) {
					rounds = 5
					t.Log("mysql_retention_index_audit_noise: adding rounds 4 and 5 because repeated p95 differs by more than 20% and 2ms")
				}
			}
			if rounds == 5 && mysqlIndexNoisy(measurements) {
				t.Log("mysql_retention_index_audit_inconclusive: remaining measurement noise requires retaining affected indexes")
			}
		})
	}
}

// Protected cohorts deliberately include pending, sending and uncertain
// deliveries. They must survive both cleanup and unrelated foreground work.
func mysqlIndexProtectedDigest(t *testing.T, db *sql.DB) string {
	t.Helper()
	h := sha256.New()
	for _, query := range []string{
		`SELECT COUNT(*),COALESCE(SUM(j.id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',j.id,j.gateway_execution_state,j.slack_progress_state,COALESCE(j.prompt_text,'<NULL>'),COALESCE(j.gateway_execution_result_text,'<NULL>'),COALESCE(CAST(j.content_purged_at AS CHAR),'<NULL>')))),0) FROM gateway_job j JOIN conversation_binding b ON b.id=j.conversation_binding_id WHERE j.slack_event_id LIKE 'index-event-%' AND (b.gateway_binding_state='needs_review' OR EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_delivery_state IN ('pending','sending','delivery_unknown')) OR EXISTS (SELECT 1 FROM slack_agent_session_publication p WHERE p.status_source_job_id=j.id AND p.slack_publication_state='ready'))`,
		`SELECT COUNT(*),COALESCE(SUM(o.id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',o.id,o.job_id,o.slack_delivery_state,COALESCE(o.slack_message_text,'<NULL>'),o.slack_message_id,o.updated_at))),0) FROM slack_outgoing_message o JOIN gateway_job j ON j.id=o.job_id JOIN conversation_binding b ON b.id=j.conversation_binding_id WHERE j.slack_event_id LIKE 'index-event-%' AND (b.gateway_binding_state='needs_review' OR EXISTS (SELECT 1 FROM slack_outgoing_message other WHERE other.job_id=j.id AND other.slack_delivery_state IN ('pending','sending','delivery_unknown')) OR EXISTS (SELECT 1 FROM slack_agent_session_publication p WHERE p.status_source_job_id=j.id AND p.slack_publication_state='ready'))`,
	} {
		var count, idSum, crcSum string
		storetest.Must(t, db.QueryRowContext(t.Context(), query).Scan(&count, &idSum, &crcSum))
		fmt.Fprintf(h, "%s/%s/%s\n", count, idSum, crcSum)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func mysqlIndexNoisy(measurements map[string][]mysqlIndexMeasurement) bool {
	for _, repeats := range measurements {
		if len(repeats) < 3 {
			continue
		}
		values := map[string][]float64{}
		for _, repeat := range repeats {
			for name, operation := range repeat.Operations {
				if operation.Samples >= 100 {
					values[name] = append(values[name], operation.P95MS)
				}
			}
		}
		for _, samples := range values {
			if len(samples) != len(repeats) {
				return true
			}
			sort.Float64s(samples)
			spread := samples[len(samples)-1] - samples[0]
			if spread > 2 && spread > samples[len(samples)/2]*0.2 {
				return true
			}
		}
	}
	return false
}

// Both retained and removed variants are made explicit so that this audit can
// still reproduce its baseline after a later provisioning schema omits a key.
func mysqlIndexApplyVariant(t *testing.T, db *sql.DB, v mysqlIndexVariant) {
	t.Helper()
	for _, key := range []struct {
		table, name, columns string
		drop                 bool
	}{
		{"gateway_job", "gateway_job_retention_binding", "conversation_binding_id,id", v.DropBinding},
		{"slack_outgoing_message", "slack_outgoing_message_retention", "job_id,id", v.DropOutgoing},
	} {
		var present int
		storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name=? AND index_name=?", key.table, key.name).Scan(&present))
		if key.drop && present != 0 {
			_, err := db.ExecContext(t.Context(), "ALTER TABLE "+key.table+" DROP INDEX "+key.name)
			storetest.Must(t, err)
		} else if !key.drop && present == 0 {
			_, err := db.ExecContext(t.Context(), "CREATE INDEX "+key.name+" ON "+key.table+"("+key.columns+")")
			storetest.Must(t, err)
		}
	}
	var foreignKeys int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT @@foreign_key_checks").Scan(&foreignKeys))
	if foreignKeys != 1 {
		t.Fatal("index audit requires foreign keys to remain enabled")
	}
}

func mysqlIndexAnalyze(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "ANALYZE TABLE integration,conversation_binding,gateway_job,slack_outgoing_message")
	storetest.Must(t, err)
	defer rows.Close()
	for rows.Next() {
		var table, operation, kind, message string
		storetest.Must(t, rows.Scan(&table, &operation, &kind, &message))
		if kind == "error" {
			t.Fatalf("ANALYZE TABLE failed: %s %s", table, message)
		}
	}
	storetest.Must(t, rows.Err())
}

func mysqlIndexServer(t *testing.T, db *sql.DB) map[string]any {
	t.Helper()
	var version string
	var bufferPool, pageSize int64
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT VERSION(),@@innodb_buffer_pool_size,@@innodb_page_size").Scan(&version, &bufferPool, &pageSize))
	return map[string]any{"version": version, "buffer_pool_bytes": bufferPool, "page_bytes": pageSize,
		"native_max_open_connections": 10, "native_max_idle_connections": 4}
}

func mysqlIndexHostLoad() string {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	load, err := exec.CommandContext(ctx, "uptime").Output()
	if err != nil {
		return "unavailable"
	}
	return strings.TrimSpace(string(load))
}
