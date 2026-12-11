package mysql

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const attempt041LegacyColumns = "id,outgoing_message_id,attempt_number,started_at,finished_at,outcome,error_code,error_category,http_status,duration_ms,details,slack_message_id"
const attempt041NewColumns = "operation,stage,error_origin,decision,max_attempts,retry_after_ms,next_attempt_at,payload_kind,payload_format,payload_characters,payload_bytes,payload_sha256,slack_request_id,application_version"

func delivery041Legacy(t *testing.T, db *sql.DB) {
	t.Helper()
	var changes []string
	changes = append(changes, "DROP INDEX slack_delivery_attempt_error_finished", "DROP INDEX slack_delivery_attempt_request")
	for _, column := range strings.Split(attempt041NewColumns, ",") {
		changes = append(changes, "DROP COLUMN "+column)
	}
	authenticationUpgradeExec(t, db, "ALTER TABLE slack_delivery_attempt "+strings.Join(changes, ", "))
}

func delivery041NoInventedHistory(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query("SELECT " + attempt041NewColumns + " FROM slack_delivery_attempt")
	storetest.Must(t, err)
	defer rows.Close()
	for rows.Next() {
		values := make([]any, 14)
		pointers := make([]any, len(values))
		for i := range values {
			pointers[i] = &values[i]
		}
		storetest.Must(t, rows.Scan(pointers...))
		for _, value := range values {
			if value != nil {
				t.Fatal("provisioning invented historical diagnostics")
			}
		}
	}
	storetest.Must(t, rows.Err())
}

func TestDeliveryAttempt041MySQLUpgradePreservesRowsAndAdoptsSkeemaShape(t *testing.T) {
	for _, shape := range []string{"legacy_v4", "skeema_v4", "skeema_v3"} {
		t.Run(shape, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			freshDefinition := baselineSchemaSnapshot(t, db)
			authenticationUpgradeExec(t, db, `INSERT INTO slack_delivery_attempt(id,outgoing_message_id,attempt_number,started_at,finished_at,outcome,error_code,error_category,http_status,duration_ms,details,slack_message_id)
 VALUES(77,901,1,'2026-12-11 12:00:00.123','2026-12-11 12:00:01.234','unknown','kept_code','kept_category',503,1111,'legacy diagnostic 🙂','')`,
				"ALTER TABLE slack_delivery_attempt AUTO_INCREMENT=3000")
			if shape == "legacy_v4" {
				delivery041Legacy(t, db)
			}
			version := 4
			if shape == "skeema_v3" {
				version = 3
			}
			authenticationUpgradeExec(t, db, fmt.Sprintf("CALL set_schema_version(%d)", version))
			prior := delivery040PriorDigest(t, db)
			history := authenticationUpgradeDigest(t, db, "SELECT "+attempt041LegacyColumns+" FROM slack_delivery_attempt ORDER BY id")
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("diagnostic history upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if delivery040PriorDigest(t, db) != prior || authenticationUpgradeDigest(t, db, "SELECT "+attempt041LegacyColumns+" FROM slack_delivery_attempt ORDER BY id") != history {
					t.Fatal("provisioning changed existing data or prior table definitions")
				}
				if baselineSchemaSnapshot(t, db) != freshDefinition {
					t.Fatal("fresh and upgraded physical definitions differ")
				}
				delivery041NoInventedHistory(t, db)
			}
			result, err := db.Exec("INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at) VALUES(901,2,'2026-12-11')")
			storetest.Must(t, err)
			id, err := result.LastInsertId()
			storetest.Must(t, err)
			if id != 3000 {
				t.Fatalf("attempt high water lost: %d", id)
			}
			_, err = db.Exec("DELETE FROM slack_outgoing_message WHERE id=901")
			storetest.Must(t, err)
			var count int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt").Scan(&count))
			if count != 0 {
				t.Fatal("history cascade was lost")
			}
		})
	}
}

func TestDeliveryAttempt041MySQLRejectsIncompatibleUpgradeBeforeChangingVersion(t *testing.T) {
	for _, tc := range []struct{ name, mutation, category string }{
		{"legacy_capacity", "ALTER TABLE slack_delivery_attempt MODIFY error_code VARCHAR(64) NOT NULL DEFAULT ''", "columns"},
		{"legacy_missing_cascade", "ALTER TABLE slack_delivery_attempt DROP FOREIGN KEY slack_delivery_attempt_ibfk_1, ADD FOREIGN KEY(outgoing_message_id) REFERENCES slack_outgoing_message(id)", "foreign key"},
		{"partial_extension", "ALTER TABLE slack_delivery_attempt DROP COLUMN application_version", "columns"},
		{"nullable", "ALTER TABLE slack_delivery_attempt MODIFY operation VARCHAR(64) NOT NULL", "columns"},
		{"default", "ALTER TABLE slack_delivery_attempt ALTER stage SET DEFAULT 'unknown'", "columns"},
		{"capacity", "ALTER TABLE slack_delivery_attempt MODIFY slack_request_id VARCHAR(128) NULL", "columns"},
		{"signed", "ALTER TABLE slack_delivery_attempt MODIFY payload_bytes BIGINT UNSIGNED NULL", "columns"},
		{"precision", "ALTER TABLE slack_delivery_attempt MODIFY next_attempt_at DATETIME NULL", "columns"},
		{"hash_type", "ALTER TABLE slack_delivery_attempt MODIFY payload_sha256 VARCHAR(64) NULL", "columns"},
		{"collation", "ALTER TABLE slack_delivery_attempt MODIFY payload_kind VARCHAR(128) COLLATE utf8mb4_0900_ai_ci NULL", "columns"},
		{"index_order", "ALTER TABLE slack_delivery_attempt DROP INDEX slack_delivery_attempt_error_finished, ADD INDEX slack_delivery_attempt_error_finished(finished_at,error_code,id)", "indexes"},
		{"index_prefix", "ALTER TABLE slack_delivery_attempt DROP INDEX slack_delivery_attempt_request, ADD INDEX slack_delivery_attempt_request(slack_request_id(64))", "indexes"},
		{"index_unique", "ALTER TABLE slack_delivery_attempt DROP INDEX slack_delivery_attempt_request, ADD UNIQUE KEY slack_delivery_attempt_request(slack_request_id)", "indexes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			if strings.HasPrefix(tc.name, "legacy_") {
				delivery041Legacy(t, db)
			}
			authenticationUpgradeExec(t, db, "INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at,details) VALUES(901,1,'2026-12-11','retained plain text')")
			if tc.name == "nullable" {
				authenticationUpgradeExec(t, db, "UPDATE slack_delivery_attempt SET operation='fixture'")
			}
			authenticationUpgradeExec(t, db, tc.mutation, "CALL set_schema_version(4)")
			history := authenticationUpgradeDigest(t, db, "SELECT * FROM slack_delivery_attempt")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible delivery attempt "+tc.category)
			if authenticationUpgradeDigest(t, db, "SELECT * FROM slack_delivery_attempt") != history {
				t.Fatal("rejected upgrade changed historical attempts")
			}
		})
	}
}
