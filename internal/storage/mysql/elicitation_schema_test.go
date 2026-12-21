package mysql

import (
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestElicitationMySQLUpgradeAndSkeemaAdoption(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		name := "upgrade"
		if prepared {
			name = "skeema"
		}
		t.Run(name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			fresh := baselineSchemaSnapshot(t, db)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			authenticationUpgradeExec(t, db,
				"CALL set_schema_version(6)",
				"UPDATE slack_outgoing_message SET parent_outgoing_message_id=901,markdown_split_depth=1 WHERE id=902",
				"INSERT INTO slack_delivery_attempt(id,outgoing_message_id,attempt_number,started_at,details,slack_request_id) VALUES(1101,901,1,'2026-12-17','fixture history','fixture-request')")
			if !prepared {
				authenticationUpgradeExec(t, db, "DROP TABLE gateway_elicitation", "ALTER TABLE slack_outgoing_message DROP COLUMN slack_message_blocks")
			}
			queries := []string{
				"SELECT " + markdown046LegacyColumns + ",parent_outgoing_message_id,markdown_split_depth FROM slack_outgoing_message ORDER BY id",
				"SELECT * FROM slack_delivery_resolution ORDER BY id",
				"SELECT * FROM slack_delivery_attempt ORDER BY id",
			}
			before := authenticationUpgradeDigest(t, db, queries...)
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("elicitation upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if authenticationUpgradeDigest(t, db, queries...) != before || baselineSchemaSnapshot(t, db) != fresh {
					t.Fatal("elicitation migration changed delivery history, lineage or schema shape")
				}
			}
			authenticationUpgradeExec(t, db,
				"INSERT INTO gateway_elicitation(job_id, backend_elicitation_id, request_json, schema_hash, invitation_index, created_at, updated_at) VALUES (501,'native-form','{}','hash',-1,NOW(3),NOW(3))",
				"DELETE FROM gateway_job WHERE id=501")
			var count int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_elicitation").Scan(&count))
			if count != 0 {
				t.Fatal("job deletion left an orphan elicitation")
			}
		})
	}
}
