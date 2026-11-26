package mysql

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func gatewayJobPreKindColumns(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT column_name FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name<>'gateway_job_kind' ORDER BY ordinal_position")
	storetest.Must(t, err)
	var columns []string
	for rows.Next() {
		var name string
		storetest.Must(t, rows.Scan(&name))
		columns = append(columns, "`"+name+"`")
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	return strings.Join(columns, ",")
}

func TestGatewayJobKindUpgradeAndReapplicationPreserveJobs(t *testing.T) {
	for _, layout := range []string{"version_six", "added_before_version_update", "current", "current_missing_column"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			if layout == "version_six" || layout == "current_missing_column" {
				authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job DROP COLUMN gateway_job_kind")
			}
			if layout == "version_six" || layout == "added_before_version_update" {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(6)")
			}
			authenticationUpgradeSeed(t, db)
			// Classification is never inferred from text stored by an old binary.
			authenticationUpgradeExec(t, db, "UPDATE gateway_job SET prompt_text='!account logout' WHERE id=501")
			oldJobColumns := gatewayJobPreKindColumns(t, db)
			businessQueries := []string{"SELECT * FROM integration ORDER BY id", "SELECT * FROM conversation_binding ORDER BY id", "SELECT " + oldJobColumns + " FROM gateway_job ORDER BY id"}
			before := authenticationUpgradeDigest(t, db, businessQueries...)
			for range 2 {
				if output, err := applyGatewayDefinition(t, cfg); err != nil {
					t.Fatalf("job kind upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if authenticationUpgradeDigest(t, db, businessQueries...) != before {
					t.Fatal("job classification upgrade changed historical job or binding data")
				}
				var prompts, columns, checks int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job WHERE gateway_job_kind='prompt'").Scan(&prompts))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name='gateway_job_kind' AND data_type='varchar' AND character_maximum_length=128 AND is_nullable='NO' AND BINARY column_default=BINARY 'prompt'").Scan(&columns))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema=DATABASE() AND table_name='gateway_job' AND constraint_type='CHECK'").Scan(&checks))
				if prompts != 2 || columns != 1 || checks != 0 {
					t.Fatalf("unexpected job classification: prompts=%d columns=%d checks=%d", prompts, columns, checks)
				}
				for _, edge := range []struct{ table, column string }{{"slack_outgoing_message", "job_id"}, {"slack_delivery_resolution", "outgoing_message_id"}} {
					_, deletion, _ := leafCascadeDefinition(t, db, edge.table, edge.column)
					if deletion != "CASCADE" {
						t.Fatal("job kind upgrade changed a delivery cascade")
					}
				}
			}
			for _, kind := range []string{"account_login", "account_logout", "account_status", "account_invalid", "future_kind"} {
				_, err := db.ExecContext(t.Context(), "UPDATE gateway_job SET gateway_job_kind=? WHERE id=501", kind)
				storetest.Must(t, err)
			}
			if output, err := applyGatewayDefinition(t, cfg); err != nil {
				t.Fatalf("reapplying classified jobs failed: %v %s", err, output)
			}
			var kept string
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT gateway_job_kind FROM gateway_job WHERE id=501").Scan(&kept))
			if kept != "future_kind" {
				t.Fatal("reapplication reclassified an existing job")
			}
		})
	}
}

func TestGatewayJobKindRejectsMalformedColumnBeforeUpgrades(t *testing.T) {
	for _, version := range []int{2, 6, 7} {
		for _, definition := range []string{"VARCHAR(64) NOT NULL DEFAULT 'prompt'", "VARCHAR(128) NULL DEFAULT 'prompt'", "VARCHAR(128) NOT NULL DEFAULT 'Prompt'", "VARCHAR(128) NOT NULL DEFAULT ''", "VARCHAR(128) NOT NULL", "TEXT NOT NULL DEFAULT ('prompt')"} {
			t.Run(fmt.Sprintf("version_%d/%s", version, definition), func(t *testing.T) {
				db, cfg := authenticationUpgradeFixture(t)
				authenticationUpgradeSeed(t, db)
				authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job MODIFY COLUMN gateway_job_kind "+definition, fmt.Sprintf("CALL set_schema_version(%d)", version))
				layout := "SELECT table_name,column_name,column_type,is_nullable,column_default FROM information_schema.columns WHERE table_schema=DATABASE() ORDER BY table_name,ordinal_position"
				before := authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db, layout)
				output, err := applyGatewayDefinition(t, cfg)
				if err == nil || !strings.Contains(string(output), "Incompatible gateway job kind column") {
					t.Fatalf("invalid job classification layout accepted: %v %s", err, output)
				}
				var installed int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&installed))
				if installed != version || authenticationUpgradeBusiness(t, db)+authenticationUpgradeDigest(t, db, layout) != before {
					t.Fatal("invalid job classification changed the schema, version or business rows")
				}
			})
		}
	}
}
