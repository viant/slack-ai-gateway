package datly_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// This correctness companion does not turn a failed or noisy timing matrix into
// an index-removal result. It independently checks complete extreme cleanup and
// actual transaction row counts without repeating the global candidate scan.
func TestRetentionMySQLIndexExtremeContract(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" || os.Getenv("SLACK_AI_GATEWAY_MYSQL_TEST_DSN") == "" {
		t.Skip("set the retention load opt-in and an isolated administrative MySQL test DSN")
	}
	asOf := time.Now().UTC().Truncate(time.Millisecond)
	for _, scale := range []string{"extreme_binding", "extreme_parts_0", "extreme_parts_50", "extreme_parts_90"} {
		t.Run(scale, func(t *testing.T) {
			digest := ""
			for _, variant := range mysqlIndexVariants {
				t.Run(variant.Name, func(t *testing.T) {
					root, db, probe := mysqlIndexOpen(t, storetest.MySQLDSN(t))
					mysqlIndexApplyVariant(t, db, variant)
					data := mysqlIndexSeedAt(t, root, db, scale, asOf)
					if digest != "" && data.Digest != digest {
						t.Fatal("extreme correctness fixture differs across index variants")
					}
					digest = data.Digest
					mysqlIndexAnalyze(t, db)
					before := mysqlIndexProtectedDigest(t, db)
					root.StartThreadOwnership()
					measurement := mysqlIndexMeasurement{Operations: map[string]mysqlIndexLatency{}}
					mysqlIndexExtremeCleanup(t, root, probe, data, &measurement)
					observed := probe.snapshot("extreme_cleanup")
					if observed.Transactions == 0 || observed.RowsChanged == 0 {
						t.Fatal("extreme cleanup did not observe native mutation transactions")
					}
					if observed.MaxTransactionRows > 50 {
						t.Fatalf("extreme cleanup changed %d rows in one observed transaction", observed.MaxTransactionRows)
					}
					if before != mysqlIndexProtectedDigest(t, db) {
						t.Fatal("extreme cleanup modified protected background jobs or messages")
					}
					if issues := probe.sqlErrors(); len(issues) != 0 {
						t.Fatalf("extreme cleanup observed SQL errors: %v", issues)
					}
					var complete bool
					if data.ExtremeTarget.Kind == gateway.RetentionConversation {
						storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT gateway_binding_state='closed'
AND retention_deleted_at IS NOT NULL AND backend_conversation_id IS NULL
AND NOT EXISTS (SELECT 1 FROM gateway_job j WHERE j.conversation_binding_id=b.id)
FROM conversation_binding b WHERE b.id=?`, data.ExtremeTarget.BindingID).Scan(&complete))
					} else {
						storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT prompt_text IS NULL
AND gateway_execution_result_text IS NULL AND content_purged_at IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_message_text IS NOT NULL)
FROM gateway_job j WHERE j.id=?`, data.ExtremeTarget.JobID).Scan(&complete))
					}
					if !complete {
						t.Fatal("extreme cleanup did not finish its native graph")
					}
					result := struct {
						Scale                 string
						Variant               mysqlIndexVariant
						Bindings, Jobs, Parts int
						Digest                string
						Measurement           mysqlIndexMeasurement
						MaxTransactionRows    int64
					}{scale, variant, data.Bindings, data.Jobs, data.Parts, data.Digest, measurement, observed.MaxTransactionRows}
					encoded, err := json.Marshal(result)
					storetest.Must(t, err)
					t.Logf("mysql_retention_index_extreme_contract %s", encoded)
				})
			}
		})
	}
}
