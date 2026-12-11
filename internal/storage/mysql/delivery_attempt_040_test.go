package mysql

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func delivery040PriorDigest(t *testing.T, db *sql.DB) string {
	t.Helper()
	return leafCascadeBusiness(t, db) + attachmentPriorSchemaSnapshot(t, db) + authenticationUpgradeDigest(t, db,
		"SHOW CREATE TABLE gateway_job_attachment", "SELECT * FROM gateway_job_attachment ORDER BY id")
}

func TestDeliveryAttempt040MySQLUpgradeCreatesOrAdoptsWithoutChangingRows(t *testing.T) {
	for _, adopt := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing_%t", adopt), func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			if adopt {
				authenticationUpgradeExec(t, db, "INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at,details) VALUES(901,1,'2026-12-11 12:00:00.123','kept diagnostic 🙂')")
			} else {
				authenticationUpgradeExec(t, db, "DROP TABLE slack_delivery_attempt")
			}
			authenticationUpgradeExec(t, db, "CALL set_schema_version(3)")
			before := delivery040PriorDigest(t, db)
			var history string
			if adopt {
				history = authenticationUpgradeDigest(t, db, "SELECT * FROM slack_delivery_attempt ORDER BY id")
			}
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("delivery history upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if delivery040PriorDigest(t, db) != before {
					t.Fatal("upgrade changed pre-existing business rows or table definitions")
				}
				if adopt && authenticationUpgradeDigest(t, db, "SELECT * FROM slack_delivery_attempt ORDER BY id") != history {
					t.Fatal("adoption changed existing attempt history")
				}
			}
			var count int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM slack_delivery_attempt").Scan(&count))
			if count != map[bool]int{false: 0, true: 1}[adopt] {
				t.Fatal("migration invented historical attempts")
			}
		})
	}
}

func TestDeliveryAttempt040MySQLRejectsIncompatibleAdoption(t *testing.T) {
	for _, tc := range []struct{ name, mutation, category string }{
		{"code_capacity", "ALTER TABLE slack_delivery_attempt MODIFY error_code VARCHAR(64) NOT NULL DEFAULT ''", "columns"},
		{"outcome_default", "ALTER TABLE slack_delivery_attempt ALTER outcome SET DEFAULT 'confirmed'", "columns"},
		{"time_precision", "ALTER TABLE slack_delivery_attempt MODIFY started_at DATETIME NOT NULL", "columns"},
		{"auto_update", "ALTER TABLE slack_delivery_attempt MODIFY finished_at DATETIME(3) NULL ON UPDATE CURRENT_TIMESTAMP(3)", "columns"},
		{"nullable_detail", "ALTER TABLE slack_delivery_attempt MODIFY details TEXT NOT NULL", "columns"},
		{"collation", "ALTER TABLE slack_delivery_attempt MODIFY error_code VARCHAR(255) COLLATE utf8mb4_0900_ai_ci NOT NULL DEFAULT ''", "columns"},
		{"index_order", "ALTER TABLE slack_delivery_attempt ADD INDEX fixture_attempt_fk(outgoing_message_id), DROP INDEX slack_delivery_attempt_outgoing_attempt, ADD UNIQUE KEY slack_delivery_attempt_outgoing_attempt(attempt_number,outgoing_message_id)", "indexes"},
		{"missing_cascade", "ALTER TABLE slack_delivery_attempt DROP FOREIGN KEY slack_delivery_attempt_ibfk_1, ADD FOREIGN KEY(outgoing_message_id) REFERENCES slack_outgoing_message(id)", "foreign key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			authenticationUpgradeExec(t, db, tc.mutation, "CALL set_schema_version(3)")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible delivery attempt "+tc.category)
		})
	}
}
