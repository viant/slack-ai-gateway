package mysql

import (
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestGatewayJobKindBaselineDefaultsAndPreservesClassifications(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	// Prompt text alone does not classify a stored request as an account control.
	authenticationUpgradeExec(t, db, "UPDATE gateway_job SET prompt_text='!account logout' WHERE id=501")
	var prompts, columns, checks int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job WHERE gateway_job_kind='prompt'").Scan(&prompts))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name='gateway_job_kind' AND data_type='varchar' AND character_maximum_length=128 AND is_nullable='NO' AND BINARY column_default=BINARY 'prompt'").Scan(&columns))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema=DATABASE() AND table_name='gateway_job' AND constraint_type='CHECK'").Scan(&checks))
	if prompts != 2 || columns != 1 || checks != 0 {
		t.Fatalf("unexpected baseline job classification: prompts=%d columns=%d checks=%d", prompts, columns, checks)
	}
	for _, kind := range []string{"account_login", "account_logout", "account_status", "account_invalid", "future_kind"} {
		_, err := db.ExecContext(t.Context(), "UPDATE gateway_job SET gateway_job_kind=? WHERE id=501", kind)
		storetest.Must(t, err)
	}
	before := authenticationUpgradeBusiness(t, db) + baselineSchemaSnapshot(t, db)
	if output, err := applyGatewayDefinition(t, cfg); err != nil {
		t.Fatalf("classified-job reapplication failed: %v %s", err, output)
	}
	authenticationUpgradeCurrent(t, db)
	if authenticationUpgradeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
		t.Fatal("reapplication reclassified a job or changed an existing definition")
	}
}

func TestGatewayJobKindBaselineRejectsMalformedColumn(t *testing.T) {
	for _, definition := range []string{"VARCHAR(64) NOT NULL DEFAULT 'prompt'", "VARCHAR(128) NULL DEFAULT 'prompt'", "VARCHAR(128) NOT NULL DEFAULT 'Prompt'", "VARCHAR(128) NOT NULL DEFAULT ''", "VARCHAR(128) NOT NULL", "TEXT NOT NULL DEFAULT ('prompt')"} {
		t.Run(definition, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job MODIFY COLUMN gateway_job_kind "+definition)
			authenticationUpgradeExec(t, db, "DELETE FROM schema_version")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible gateway job kind column")
		})
	}
}
