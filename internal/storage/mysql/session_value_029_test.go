package mysql

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func sessionValueSnapshot(t *testing.T, db *sql.DB, column string) string {
	t.Helper()
	return authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db,
		"SELECT id,integration_id,slack_user_id,backend_principal_id,"+column+" AS session_value,session_state,session_revision,created_at,updated_at FROM backend_user_session ORDER BY id",
		"SELECT * FROM backend_login_attempt ORDER BY id")
}

func TestSessionValue029RenameAndReapplicationPreserveRows(t *testing.T) {
	for _, layout := range []string{"version_four", "renamed_before_version_update", "current"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			column := "session_value"
			if layout == "version_four" {
				authenticationUpgradeExec(t, db, "ALTER TABLE backend_user_session RENAME COLUMN session_value TO session_ciphertext")
				column = "session_ciphertext"
			}
			if layout != "current" {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(4)")
			}
			authenticationUpgradeExec(t, db,
				"INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,"+column+",session_state,session_revision,created_at,updated_at) VALUES(701,101,'U-kept','linked-subject','v1:opaque/native-session-🙂','ready',7,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')",
				"INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(801,701,501,7,REPEAT('a',64),'pending','2026-12-19 12:00:00.123','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')")
			before := sessionValueSnapshot(t, db, column)
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("session column update failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if sessionValueSnapshot(t, db, "session_value") != before {
					t.Fatal("column rename changed session values, revisions, attempts or business rows")
				}
				var current, obsolete int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='session_value' AND data_type='longtext' AND is_nullable='NO'").Scan(&current))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='session_ciphertext'").Scan(&obsolete))
				if current != 1 || obsolete != 0 {
					t.Fatal("session value column shape is not current")
				}
			}
		})
	}
}

func TestSessionValue029RejectsAmbiguousOrMalformedColumn(t *testing.T) {
	for _, statement := range []string{
		"ALTER TABLE backend_user_session ADD COLUMN session_ciphertext LONGTEXT NOT NULL DEFAULT ('')",
		"ALTER TABLE backend_user_session DROP COLUMN session_value",
		"ALTER TABLE backend_user_session MODIFY COLUMN session_value VARCHAR(255) NOT NULL DEFAULT ''",
	} {
		t.Run(statement, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db, statement, "CALL set_schema_version(4)")
			before := authenticationUpgradeBusiness(t, db)
			layout := "SELECT column_name,column_type,is_nullable FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' ORDER BY ordinal_position"
			shape := authenticationUpgradeDigest(t, db, layout)
			output, err := applyGatewayDefinition(t, cfg)
			if err == nil || !strings.Contains(string(output), "Incompatible gateway authentication session table") {
				t.Fatalf("invalid session value layout accepted: %v %s", err, output)
			}
			var version int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
			if version != 4 || authenticationUpgradeBusiness(t, db) != before || authenticationUpgradeDigest(t, db, layout) != shape {
				t.Fatal("failed session layout validation changed schema, version or business rows")
			}
		})
	}
}
