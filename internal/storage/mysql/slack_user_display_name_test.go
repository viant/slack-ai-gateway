package mysql

import (
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackUserDisplayNameBaselinePreservesSessions(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	authenticationUpgradeSeedAccount(t, db)
	var name string
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT slack_user_display_name FROM backend_user_session WHERE id=701").Scan(&name))
	if name != "" {
		t.Fatal("an account without profile metadata must have an empty display name")
	}
	name = strings.Repeat("Display name Żółć 🙂 ", 100)
	_, err := db.ExecContext(t.Context(), "UPDATE backend_user_session SET slack_user_display_name=? WHERE id=701", name)
	storetest.Must(t, err)
	var columns, indexed int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='slack_user_display_name' AND data_type='text' AND is_nullable='NO'").Scan(&columns))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='slack_user_display_name'").Scan(&indexed))
	if columns != 1 || indexed != 0 {
		t.Fatal("display metadata must be unindexed, non-null TEXT")
	}
	before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
	for range 2 {
		if output, err := applyGatewayDefinition(t, cfg); err != nil {
			t.Fatalf("display-name reapplication failed: %v %s", err, output)
		}
		authenticationUpgradeCurrent(t, db)
		if leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
			t.Fatal("reapplication changed display names, sessions, revisions, attempts or physical schema")
		}
	}
}

func TestSlackUserDisplayNameBaselineRejectsMalformedColumn(t *testing.T) {
	for _, definition := range []string{"VARCHAR(255) NOT NULL DEFAULT ''", "TEXT NULL DEFAULT ('')", "TEXT NOT NULL DEFAULT ('unexpected')", "TEXT NOT NULL"} {
		t.Run(definition, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db, "ALTER TABLE backend_user_session MODIFY COLUMN slack_user_display_name "+definition)
			authenticationUpgradeExec(t, db, "DELETE FROM schema_version")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible gateway Slack user display name column")
		})
	}
}
