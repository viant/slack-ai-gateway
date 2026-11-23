package mysql

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	driver "github.com/go-sql-driver/mysql"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func leafCascadeDefinition(t *testing.T, db *sql.DB, table, column string) (name, deletion, update string) {
	t.Helper()
	storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT k.constraint_name,r.delete_rule,r.update_rule FROM information_schema.key_column_usage k JOIN information_schema.referential_constraints r ON r.constraint_schema=k.constraint_schema AND r.table_name=k.table_name AND r.constraint_name=k.constraint_name WHERE k.constraint_schema=DATABASE() AND k.table_name=? AND k.column_name=? AND k.referenced_table_name IS NOT NULL`, table, column).Scan(&name, &deletion, &update))
	return
}

func leafCascadeFixtureRule(t *testing.T, db *sql.DB, table, column, parent, name, update string) {
	t.Helper()
	old, _, _ := leafCascadeDefinition(t, db, table, column)
	quote := func(value string) string { return "`" + strings.ReplaceAll(value, "`", "``") + "`" }
	constraint := ""
	if name != "" {
		constraint = "CONSTRAINT " + quote(name) + " "
	}
	authenticationUpgradeExec(t, db, "ALTER TABLE "+quote(table)+" DROP FOREIGN KEY "+quote(old)+", ADD "+constraint+"FOREIGN KEY ("+quote(column)+") REFERENCES "+quote(parent)+" (id) ON DELETE RESTRICT ON UPDATE "+update)
}

func leafCascadeSeedMessages(t *testing.T, db *sql.DB) {
	t.Helper()
	for n := 1; n <= 3; n++ {
		job, part := 501, n-1
		if n == 3 {
			job, part = 502, 0
		}
		_, err := db.ExecContext(t.Context(), `INSERT INTO slack_outgoing_message(id,job_id,slack_message_index,slack_message_text,slack_delivery_state,created_at,updated_at) VALUES(?,?,?,'fixture answer','delivered','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')`, 900+n, job, part)
		storetest.Must(t, err)
		_, err = db.ExecContext(t.Context(), `INSERT INTO slack_delivery_resolution(id,outgoing_message_id,resolution_action,slack_message_id,duplicate_delivery_risk_accepted,created_at) VALUES(?,?,'delivered','fixture-message',0,'2026-11-19 12:01:00.456')`, 1000+n, 900+n)
		storetest.Must(t, err)
	}
}

func leafCascadeBusiness(t *testing.T, db *sql.DB) string {
	t.Helper()
	return authenticationUpgradeBusiness(t, db) + authenticationUpgradeDigest(t, db,
		"SELECT * FROM slack_outgoing_message ORDER BY id", "SELECT * FROM slack_delivery_resolution ORDER BY id",
		"SELECT * FROM backend_user_session ORDER BY id", "SELECT * FROM backend_login_attempt ORDER BY id",
		"SELECT * FROM slack_agent_session_publication ORDER BY id")
}

func TestLeafCascade028FreshUpgradeAndReapplication(t *testing.T) {
	for _, installed := range []string{"fresh", "version_three_restrict", "version_three_generated_restrict", "version_three_cascade"} {
		t.Run(installed, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			if installed == "version_three_restrict" {
				leafCascadeFixtureRule(t, db, "slack_outgoing_message", "job_id", "gateway_job", "kept`message_parent", "CASCADE")
				leafCascadeFixtureRule(t, db, "slack_delivery_resolution", "outgoing_message_id", "slack_outgoing_message", "kept_resolution_parent", "RESTRICT")
			}
			if installed == "version_three_generated_restrict" {
				leafCascadeFixtureRule(t, db, "slack_outgoing_message", "job_id", "gateway_job", "", "RESTRICT")
				leafCascadeFixtureRule(t, db, "slack_delivery_resolution", "outgoing_message_id", "slack_outgoing_message", "", "RESTRICT")
			}
			if installed != "fresh" {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(3)")
			}
			messageName, _, messageUpdate := leafCascadeDefinition(t, db, "slack_outgoing_message", "job_id")
			resolutionName, _, resolutionUpdate := leafCascadeDefinition(t, db, "slack_delivery_resolution", "outgoing_message_id")
			before := leafCascadeBusiness(t, db)
			for replay := 0; replay < 2; replay++ {
				output, err := applyGatewayDefinition(t, cfg)
				if err != nil {
					t.Fatalf("leaf cascade upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if leafCascadeBusiness(t, db) != before {
					t.Fatal("leaf cascade upgrade changed rows or identifiers")
				}
				for _, edge := range []struct{ table, column, name, update string }{
					{"slack_outgoing_message", "job_id", messageName, messageUpdate},
					{"slack_delivery_resolution", "outgoing_message_id", resolutionName, resolutionUpdate},
				} {
					name, deletion, update := leafCascadeDefinition(t, db, edge.table, edge.column)
					if deletion != "CASCADE" || update != edge.update {
						t.Fatalf("leaf FK actions changed incorrectly: %s/%s/%s", name, deletion, update)
					}
					if (replay > 0 || !strings.HasSuffix(installed, "_restrict")) && name != edge.name {
						t.Fatal("an already-cascading FK was unnecessarily rebuilt")
					}
					if edge.table == "slack_outgoing_message" {
						messageName = name
					} else {
						resolutionName = name
					}
				}
			}
			// These are explicit test-fixture deletions, not a production purger.
			authenticationUpgradeExec(t, db, "DELETE FROM slack_outgoing_message WHERE id=901")
			var count int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM slack_delivery_resolution WHERE id=1001").Scan(&count))
			if count != 0 {
				t.Fatal("removing an outgoing message did not cascade its resolution")
			}
			authenticationUpgradeExec(t, db, "DELETE FROM gateway_job WHERE id=501")
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=501)+(SELECT COUNT(*) FROM slack_delivery_resolution WHERE id IN (1001,1002))").Scan(&count))
			if count != 0 {
				t.Fatal("removing a job did not cascade its outgoing message and resolution")
			}
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM gateway_job WHERE id=502)+(SELECT COUNT(*) FROM slack_outgoing_message WHERE id=903)+(SELECT COUNT(*) FROM slack_delivery_resolution WHERE id=1003)").Scan(&count))
			if count != 3 {
				t.Fatal("leaf cascades affected an unrelated job")
			}
		})
	}
}

func TestLeafCascade028OtherJobReferencesRemainRestrictive(t *testing.T) {
	for _, blocker := range []string{"login_attempt", "session_publication"} {
		t.Run(blocker, func(t *testing.T) {
			db, _ := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeSeedMessages(t, db)
			if blocker == "login_attempt" {
				authenticationUpgradeExec(t, db,
					"INSERT INTO backend_user_session(id,integration_id,slack_user_id,created_at,updated_at) VALUES(701,101,'U-kept','2026-11-19 12:00:00.123','2026-11-19 12:00:00.123')",
					"INSERT INTO backend_login_attempt(backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(701,501,0,REPEAT('a',64),'pending','2026-11-19 12:10:00.123','2026-11-19 12:00:00.123','2026-11-19 12:00:00.123')")
			} else {
				authenticationUpgradeExec(t, db, "INSERT INTO slack_agent_session_publication(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,created_at,updated_at) VALUES(101,'C','root-1',501,501,'U1','2026-11-19 12:00:00.123','2026-11-19 12:00:00.123')")
			}
			before := leafCascadeBusiness(t, db)
			_, err := db.ExecContext(t.Context(), "DELETE FROM gateway_job WHERE id=501")
			var native *driver.MySQLError
			if !errors.As(err, &native) || native.Number != 1451 {
				t.Fatalf("protected job deletion was not rejected: %T", err)
			}
			if leafCascadeBusiness(t, db) != before {
				t.Fatal("blocked job deletion partially cascaded or changed unrelated data")
			}
		})
	}
}

func TestLeafCascade028RejectsMalformedReferencesBeforeAnyAlter(t *testing.T) {
	for _, malformed := range []string{"wrong_parent", "ambiguous"} {
		t.Run(malformed, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			leafCascadeFixtureRule(t, db, "slack_outgoing_message", "job_id", "gateway_job", "kept_first_restrict", "RESTRICT")
			if malformed == "wrong_parent" {
				leafCascadeFixtureRule(t, db, "slack_delivery_resolution", "outgoing_message_id", "gateway_job", "wrong_parent", "RESTRICT")
			} else {
				authenticationUpgradeExec(t, db, "ALTER TABLE slack_delivery_resolution ADD CONSTRAINT duplicate_parent FOREIGN KEY(outgoing_message_id) REFERENCES slack_outgoing_message(id)")
			}
			authenticationUpgradeExec(t, db, "CALL set_schema_version(3)")
			before := leafCascadeBusiness(t, db)
			output, err := applyGatewayDefinition(t, cfg)
			if err == nil || !strings.Contains(string(output), "Incompatible gateway leaf foreign key") {
				t.Fatalf("malformed FK was accepted: err=%v output=%s", err, output)
			}
			var version int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
			name, deletion, _ := leafCascadeDefinition(t, db, "slack_outgoing_message", "job_id")
			if version != 3 || name != "kept_first_restrict" || deletion != "RESTRICT" || leafCascadeBusiness(t, db) != before {
				t.Fatalf("failed FK validation altered an earlier edge or rows: version=%d", version)
			}
		})
	}
}
