package mysql

import (
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestLoginAttemptSessionIndexBaselineAndReapplication(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	authenticationUpgradeSeedAccount(t, db)
	var columns string
	var usable, jobIndexes int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index),SUM(non_unique=1 AND sub_part IS NULL AND is_visible='YES' AND collation='A') FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND index_name='backend_login_attempt_session'").Scan(&columns, &usable))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND seq_in_index=1 AND column_name='job_id'").Scan(&jobIndexes))
	if columns != "backend_user_session_id,session_revision,id" || usable != 3 || jobIndexes == 0 {
		t.Fatalf("invalid baseline session/job access paths: columns=%s usable=%d jobIndexes=%d", columns, usable, jobIndexes)
	}
	before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
	if output, err := applyGatewayDefinition(t, cfg); err != nil {
		t.Fatalf("index reapplication failed: %v %s", err, output)
	}
	authenticationUpgradeCurrent(t, db)
	if leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
		t.Fatal("version-one reapplication changed the index or authentication data")
	}
}

func TestLoginAttemptSessionIndexBaselineRejectsMalformedIndex(t *testing.T) {
	for _, definition := range []string{
		"INDEX backend_login_attempt_session(session_revision,backend_user_session_id,id)",
		"INDEX backend_login_attempt_session(backend_user_session_id,session_revision)",
		"UNIQUE INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id)",
		"INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id) INVISIBLE",
		"INDEX backend_login_attempt_session(backend_user_session_id,session_revision,id DESC)",
	} {
		t.Run(definition, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db, "CREATE INDEX fixture_session_fk ON backend_login_attempt(backend_user_session_id)", "DROP INDEX backend_login_attempt_session ON backend_login_attempt", "ALTER TABLE backend_login_attempt ADD "+definition)
			authenticationUpgradeExec(t, db, "DELETE FROM schema_version")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible gateway login attempt session index")
		})
	}
}
