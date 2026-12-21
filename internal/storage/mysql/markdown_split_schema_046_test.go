package mysql

import (
	"fmt"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const markdown046LegacyColumns = "id,job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at,slack_message_id,created_at,updated_at,slack_message_format"

func TestMarkdownSplit046MySQLUpgradePreservesRowsAndAdoptsSkeemaShape(t *testing.T) {
	for _, shape := range []string{"legacy_v5", "skeema_v5"} {
		t.Run(shape, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			freshDefinition := baselineSchemaSnapshot(t, db)
			authenticationUpgradeExec(t, db,
				"INSERT INTO slack_delivery_attempt(id,outgoing_message_id,attempt_number,started_at,details) VALUES(77,901,1,'2026-12-17','kept history')",
				"ALTER TABLE slack_outgoing_message AUTO_INCREMENT=3000",
				"DROP TABLE gateway_elicitation",
				"ALTER TABLE slack_outgoing_message DROP COLUMN slack_message_blocks")
			if shape == "legacy_v5" {
				authenticationUpgradeExec(t, db, "ALTER TABLE slack_outgoing_message DROP INDEX slack_outgoing_message_parent,DROP COLUMN parent_outgoing_message_id,DROP COLUMN markdown_split_depth")
			} else {
				authenticationUpgradeExec(t, db, "UPDATE slack_outgoing_message SET parent_outgoing_message_id=901,markdown_split_depth=2 WHERE id=902")
			}
			authenticationUpgradeExec(t, db, "CALL set_schema_version(5)")
			before := authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db,
				"SELECT "+markdown046LegacyColumns+" FROM slack_outgoing_message ORDER BY id",
				"SELECT * FROM slack_delivery_resolution ORDER BY id", "SELECT * FROM slack_delivery_attempt ORDER BY id")
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("split lineage upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				got := authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db,
					"SELECT "+markdown046LegacyColumns+" FROM slack_outgoing_message ORDER BY id",
					"SELECT * FROM slack_delivery_resolution ORDER BY id", "SELECT * FROM slack_delivery_attempt ORDER BY id")
				if got != before || baselineSchemaSnapshot(t, db) != freshDefinition {
					t.Fatal("additive lineage upgrade changed retained facts or differs from a fresh definition")
				}
			}
			var count int
			if shape == "legacy_v5" {
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE parent_outgoing_message_id IS NULL AND markdown_split_depth=0").Scan(&count))
				if count != 3 {
					t.Fatal("historical messages must remain roots with depth zero")
				}
			} else {
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE id=902 AND parent_outgoing_message_id=901 AND markdown_split_depth=2").Scan(&count))
				if count != 1 {
					t.Fatal("adoption changed an existing lineage")
				}
			}
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM information_schema.key_column_usage WHERE constraint_schema=DATABASE() AND table_name='slack_outgoing_message' AND column_name='parent_outgoing_message_id' AND referenced_table_name IS NOT NULL").Scan(&count))
			if count != 0 {
				t.Fatal("lineage must not add a self-referencing cascade")
			}
			var parent int64 = 901
			for depth := 1; depth <= 20; depth++ {
				result, err := db.Exec(`INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,parent_outgoing_message_id,markdown_split_depth,created_at,updated_at) VALUES(501,?,'split child','pending',?,?,'2026-12-17','2026-12-17')`, depth+1, parent, depth)
				storetest.Must(t, err)
				parent, err = result.LastInsertId()
				storetest.Must(t, err)
				if depth == 1 && parent != 3000 {
					t.Fatalf("outgoing identity high water lost: %d", parent)
				}
			}
			authenticationUpgradeExec(t, db, "DELETE FROM gateway_job WHERE id=501")
			storetest.Must(t, db.QueryRow("SELECT (SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=501)+(SELECT COUNT(*) FROM slack_delivery_attempt)+(SELECT COUNT(*) FROM slack_delivery_resolution WHERE id IN(1001,1002))").Scan(&count))
			if count != 0 {
				t.Fatal("job deletion did not cascade the complete deep lineage and history")
			}
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE id=903").Scan(&count))
			if count != 1 {
				t.Fatal("lineage deletion affected another job")
			}
		})
	}
}

func TestMarkdownSplit046MySQLRejectsIncompatibleUpgradeBeforeChangingVersion(t *testing.T) {
	for _, tc := range []struct{ name, mutation, category string }{
		{"partial", "ALTER TABLE slack_outgoing_message DROP COLUMN markdown_split_depth", "columns"},
		{"parent_signed", "ALTER TABLE slack_outgoing_message MODIFY parent_outgoing_message_id BIGINT UNSIGNED NULL", "columns"},
		{"parent_default", "ALTER TABLE slack_outgoing_message ALTER parent_outgoing_message_id SET DEFAULT 0", "columns"},
		{"depth_nullable", "ALTER TABLE slack_outgoing_message MODIFY markdown_split_depth INT NULL DEFAULT 0", "columns"},
		{"depth_default", "ALTER TABLE slack_outgoing_message ALTER markdown_split_depth SET DEFAULT 1", "columns"},
		{"index_column", "ALTER TABLE slack_outgoing_message DROP INDEX slack_outgoing_message_parent, ADD INDEX slack_outgoing_message_parent(job_id)", "index"},
		{"index_unique", "ALTER TABLE slack_outgoing_message DROP INDEX slack_outgoing_message_parent, ADD UNIQUE INDEX slack_outgoing_message_parent(parent_outgoing_message_id)", "index"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			authenticationUpgradeExec(t, db, tc.mutation, "CALL set_schema_version(5)")
			assertBaselineDefinitionRejected(t, db, cfg, fmt.Sprintf("Incompatible Markdown split %s", tc.category))
		})
	}
}
