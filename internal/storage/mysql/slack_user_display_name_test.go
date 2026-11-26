package mysql

import (
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackUserDisplayNameUpgradeAndReapplicationPreserveSessions(t *testing.T) {
	for _, layout := range []string{"version_five", "added_before_version_update", "current", "current_missing_column"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			if layout == "version_five" || layout == "current_missing_column" {
				authenticationUpgradeExec(t, db, "ALTER TABLE backend_user_session DROP COLUMN slack_user_display_name")
			}
			if layout == "version_five" || layout == "added_before_version_update" {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(5)")
			}
			authenticationUpgradeExec(t, db,
				"INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at) VALUES(701,101,'U-kept','linked-subject','opaque-native-session','ready',7,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')",
				"INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(801,701,501,7,REPEAT('a',64),'pending','2026-12-19 12:00:00.123','2026-11-19 12:01:00.456','2026-11-19 12:01:00.456')")
			name := ""
			if layout == "added_before_version_update" || layout == "current" {
				name = strings.Repeat("Display name Żółć 🙂 ", 100)
				_, err := db.ExecContext(t.Context(), "UPDATE backend_user_session SET slack_user_display_name=? WHERE id=701", name)
				storetest.Must(t, err)
			}
			before := sessionValueSnapshot(t, db, "session_value")
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("Slack display name upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if sessionValueSnapshot(t, db, "session_value") != before {
					t.Fatal("display metadata upgrade changed sessions, revisions, attempts or business rows")
				}
				var actual string
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT slack_user_display_name FROM backend_user_session WHERE id=701").Scan(&actual))
				if actual != name {
					t.Fatal("display metadata was lost or an old account was given an invented name")
				}
				var columns, indexed int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='slack_user_display_name' AND data_type='text' AND is_nullable='NO'").Scan(&columns))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='slack_user_display_name'").Scan(&indexed))
				if columns != 1 || indexed != 0 {
					t.Fatal("display metadata must be unindexed, non-null TEXT")
				}
				for _, edge := range []struct{ table, column string }{{"slack_outgoing_message", "job_id"}, {"slack_delivery_resolution", "outgoing_message_id"}} {
					_, deletion, _ := leafCascadeDefinition(t, db, edge.table, edge.column)
					if deletion != "CASCADE" {
						t.Fatal("display metadata upgrade changed a delivery cascade")
					}
				}
			}
		})
	}
}

func TestSlackUserDisplayNameRejectsMalformedColumnBeforeUpgrades(t *testing.T) {
	for _, version := range []int{2, 5, 6, 7} {
		for _, definition := range []string{"VARCHAR(255) NOT NULL DEFAULT ''", "TEXT NULL DEFAULT ('')", "TEXT NOT NULL DEFAULT ('unexpected')", "TEXT NOT NULL"} {
			t.Run(fmt.Sprintf("version_%d/%s", version, definition), func(t *testing.T) {
				db, cfg := authenticationUpgradeFixture(t)
				authenticationUpgradeSeed(t, db)
				authenticationUpgradeExec(t, db, "ALTER TABLE backend_user_session MODIFY COLUMN slack_user_display_name "+definition, fmt.Sprintf("CALL set_schema_version(%d)", version))
				layout := "SELECT column_name,column_type,is_nullable,column_default FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' ORDER BY ordinal_position"
				before := leafCascadeBusiness(t, db) + authenticationUpgradeDigest(t, db, layout)
				output, err := applyGatewayDefinition(t, cfg)
				if err == nil || !strings.Contains(string(output), "Incompatible gateway Slack user display name column") {
					t.Fatalf("invalid display metadata layout accepted: %v %s", err, output)
				}
				var installed int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&installed))
				if installed != version || leafCascadeBusiness(t, db)+authenticationUpgradeDigest(t, db, layout) != before {
					t.Fatal("invalid display metadata changed the schema, version or business rows")
				}
			})
		}
	}
}
