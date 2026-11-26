package mysql

import (
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestLoginAttemptSessionIndexUpgradeAndReapplication(t *testing.T) {
	for _, layout := range []string{"fresh", "version_six", "current_missing_index"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db,
				"INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at) VALUES(701,101,'U-kept','linked-subject','native-session','ready',7,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')",
				"INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(801,701,501,7,REPEAT('a',64),'pending','2026-12-19 12:00:00.123','2026-11-19 12:01:00.456','2026-11-19 12:01:00.456')")
			if layout != "fresh" {
				// Keep a valid supporting FK index while reconstructing an older
				// layout that did not yet have the session/revision access path.
				authenticationUpgradeExec(t, db, "CREATE INDEX fixture_session_fk ON backend_login_attempt(backend_user_session_id)", "DROP INDEX backend_login_attempt_session ON backend_login_attempt")
			}
			if layout == "version_six" {
				authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job DROP COLUMN gateway_job_kind", "CALL set_schema_version(6)")
			}
			jobColumns := gatewayJobPreKindColumns(t, db)
			queries := []string{"SELECT * FROM integration ORDER BY id", "SELECT * FROM conversation_binding ORDER BY id", "SELECT " + jobColumns + " FROM gateway_job ORDER BY id", "SELECT * FROM backend_user_session ORDER BY id", "SELECT * FROM backend_login_attempt ORDER BY id"}
			before := authenticationUpgradeDigest(t, db, queries...)
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("session attempt index upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if authenticationUpgradeDigest(t, db, queries...) != before {
					t.Fatal("adding the session attempt index changed stored business/authentication data")
				}
				var columns string
				var usable, jobIndexes int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index),SUM(non_unique=1 AND sub_part IS NULL AND is_visible='YES' AND collation='A') FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND index_name='backend_login_attempt_session'").Scan(&columns, &usable))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND seq_in_index=1 AND column_name='job_id'").Scan(&jobIndexes))
				if columns != "backend_user_session_id,session_revision,id" || usable != 3 || jobIndexes == 0 {
					t.Fatalf("invalid session access path or lost job FK index: columns=%s usable=%d jobIndexes=%d", columns, usable, jobIndexes)
				}
			}
		})
	}
}

func TestLoginAttemptSessionIndexRejectsMalformedBeforeUpgrades(t *testing.T) {
	for _, version := range []int{2, 6, 7} {
		for _, definition := range []string{
			"INDEX backend_login_attempt_session(session_revision,backend_user_session_id,id)",
			"INDEX backend_login_attempt_session(backend_user_session_id,session_revision)",
			"UNIQUE INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id)",
			"INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id) INVISIBLE",
			"INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id DESC)",
		} {
			t.Run(fmt.Sprintf("version_%d/%s", version, definition), func(t *testing.T) {
				db, cfg := authenticationUpgradeFixture(t)
				authenticationUpgradeSeed(t, db)
				authenticationUpgradeExec(t, db, "CREATE INDEX fixture_session_fk ON backend_login_attempt(backend_user_session_id)", "DROP INDEX backend_login_attempt_session ON backend_login_attempt", "ALTER TABLE backend_login_attempt ADD "+definition, fmt.Sprintf("CALL set_schema_version(%d)", version))
				layout := "SELECT table_name,column_name,column_type,is_nullable,column_default FROM information_schema.columns WHERE table_schema=DATABASE() ORDER BY table_name,ordinal_position"
				indexes := "SELECT table_name,index_name,seq_in_index,column_name,non_unique,is_visible,collation FROM information_schema.statistics WHERE table_schema=DATABASE() ORDER BY table_name,index_name,seq_in_index"
				before := authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db, layout, indexes)
				output, err := applyGatewayDefinition(t, cfg)
				if err == nil || !strings.Contains(string(output), "Incompatible gateway login attempt session index") {
					t.Fatalf("malformed session attempt index accepted: %v %s", err, output)
				}
				var installed int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&installed))
				if installed != version || authenticationUpgradeBusiness(t, db)+authenticationUpgradeDigest(t, db, layout, indexes) != before {
					t.Fatal("malformed index validation changed stored rows, layout or version")
				}
			})
		}
	}
}
