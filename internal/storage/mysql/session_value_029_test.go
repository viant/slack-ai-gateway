package mysql

import (
	"database/sql"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func sessionValueSnapshot(t *testing.T, db *sql.DB, column string) string {
	t.Helper()
	return authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db,
		"SELECT id,integration_id,slack_user_id,backend_principal_id,"+column+" AS session_value,session_state,session_revision,created_at,updated_at FROM backend_user_session ORDER BY id",
		"SELECT * FROM backend_login_attempt ORDER BY id")
}

func TestSessionValueBaselinePreservesNativeSessions(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	authenticationUpgradeSeedAccount(t, db)
	var current, obsolete int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='session_value' AND data_type='longtext' AND is_nullable='NO'").Scan(&current))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='session_ciphertext'").Scan(&obsolete))
	if current != 1 || obsolete != 0 {
		t.Fatal("baseline must store only the native session_value column")
	}
	before := sessionValueSnapshot(t, db, "session_value") + baselineSchemaSnapshot(t, db)
	for range 2 {
		if output, err := applyGatewayDefinition(t, cfg); err != nil {
			t.Fatalf("native session reapplication failed: %v %s", err, output)
		}
		authenticationUpgradeCurrent(t, db)
		if sessionValueSnapshot(t, db, "session_value")+baselineSchemaSnapshot(t, db) != before {
			t.Fatal("reapplication changed native session values, revisions, attempts or table definitions")
		}
	}
}
