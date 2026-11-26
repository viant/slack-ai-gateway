package mysql

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	driver "github.com/go-sql-driver/mysql"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func authenticationUpgradeFixture(t *testing.T) (*sql.DB, *driver.Config) {
	t.Helper()
	dsn := fixtureDSN(t)
	cfg, err := driver.ParseDSN(dsn)
	storetest.Must(t, err)
	db, err := sql.Open("mysql", dsn)
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, db.Close()) })
	return db, cfg
}

func authenticationUpgradeExec(t *testing.T, db *sql.DB, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		_, err := db.ExecContext(t.Context(), statement)
		storetest.Must(t, err)
	}
}

func authenticationUpgradeSeed(t *testing.T, db *sql.DB) {
	t.Helper()
	for n := 1; n <= 2; n++ {
		_, err := db.ExecContext(t.Context(), `INSERT INTO integration(id,name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,created_at,updated_at)
VALUES(?,?,1,?,'T','agently','https://fixture.invalid','steward',?,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')`, 100+n, fmt.Sprintf("kept-%d", n), fmt.Sprintf("A%d", n), fmt.Sprintf("legacy-principal-%d", n))
		storetest.Must(t, err)
		_, err = db.ExecContext(t.Context(), `INSERT INTO conversation_binding(id,integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at)
VALUES(?,?,'C',?,?,'shared_channel',?,?,'ready','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456','2026-11-19 12:01:00.456')`, 300+n, 100+n, fmt.Sprintf("root-%d", n), fmt.Sprintf("backend-conversation-%d", n), fmt.Sprintf("legacy-principal-%d", n), fmt.Sprintf("legacy-principal-%d", n))
		storetest.Must(t, err)
		_, err = db.ExecContext(t.Context(), `INSERT INTO gateway_job(id,gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_text,prompt_has_attachments,gateway_execution_state,backend_submission_started_at,backend_observation_uncertain_since,created_at,gateway_execution_updated_at,gateway_status_updated_at)
VALUES(?,?,?, ?,?,'C',?,?,?,'Kept Unicode prompt 🙂',0,'querying','2026-11-19 12:01:00.456','2026-11-19 12:02:00.789','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456','2026-11-19 12:01:00.456')`, 500+n, fmt.Sprintf("gateway-request-%d", n), 100+n, 300+n, fmt.Sprintf("event-%d", n), fmt.Sprintf("root-%d", n), fmt.Sprintf("prompt-%d", n), fmt.Sprintf("U%d", n))
		storetest.Must(t, err)
	}
}

// Hash every selected fixture value without printing prompts or credentials.
func authenticationUpgradeDigest(t *testing.T, db *sql.DB, queries ...string) string {
	t.Helper()
	hash := sha256.New()
	for _, query := range queries {
		rows, err := db.QueryContext(t.Context(), query)
		storetest.Must(t, err)
		columns, err := rows.Columns()
		storetest.Must(t, err)
		for rows.Next() {
			values := make([]sql.RawBytes, len(columns))
			pointers := make([]any, len(values))
			for n := range values {
				pointers[n] = &values[n]
			}
			storetest.Must(t, rows.Scan(pointers...))
			for n, value := range values {
				_, err = fmt.Fprintf(hash, "%s:%t:%d:", columns[n], value == nil, len(value))
				storetest.Must(t, err)
				_, err = hash.Write(value)
				storetest.Must(t, err)
			}
		}
		storetest.Must(t, rows.Err())
		storetest.Must(t, rows.Close())
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func authenticationUpgradeBusiness(t *testing.T, db *sql.DB) string {
	t.Helper()
	return authenticationUpgradeDigest(t, db,
		"SELECT id,name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,created_at,updated_at FROM integration ORDER BY id",
		"SELECT * FROM conversation_binding ORDER BY id", "SELECT * FROM gateway_job ORDER BY id")
}

func authenticationUpgradeCurrent(t *testing.T, db *sql.DB) {
	t.Helper()
	var version, tables int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ('backend_user_session','backend_login_attempt')").Scan(&tables))
	if version != 7 || tables != 2 {
		t.Fatalf("incomplete authentication upgrade: version=%d tables=%d", version, tables)
	}
	var defaultMode, nullable string
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT column_default,is_nullable FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='backend_identity_mode'").Scan(&defaultMode, &nullable))
	if defaultMode != "shared" || nullable != "NO" {
		t.Fatalf("unexpected identity default/nullability: %s/%s", defaultMode, nullable)
	}
}

func authenticationCanonicalTable(t *testing.T, table string) string {
	t.Helper()
	definition, err := os.ReadFile("../../../script/mysql/schema_versioned.ddl")
	storetest.Must(t, err)
	start := strings.Index(string(definition), "CREATE TABLE IF NOT EXISTS "+table+" (")
	if start < 0 {
		t.Fatalf("canonical table %s absent", table)
	}
	remaining := string(definition[start:])
	end := strings.Index(remaining, ";\n")
	if end < 0 {
		t.Fatalf("canonical table %s terminator absent", table)
	}
	return remaining[:end+1]
}

func TestSchema028FreshAndCurrentReapplication(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t) // Fresh fixture applies canonical DDL.
	authenticationUpgradeCurrent(t, db)
	authenticationUpgradeSeed(t, db)
	before := authenticationUpgradeBusiness(t, db)
	output, err := applyGatewayDefinition(t, cfg)
	if err != nil {
		t.Fatalf("current schema reapplication failed: %v %s", err, output)
	}
	authenticationUpgradeCurrent(t, db)
	if authenticationUpgradeBusiness(t, db) != before {
		t.Fatal("reapplying the current schema changed business rows")
	}
}

func TestSchema028PreAuthenticationVersionTwoUpgradePreservesRows(t *testing.T) {
	for _, partial := range []string{"absent", "column_only", "session_table_only", "column_and_session_table", "all_prerelease_objects", "current_version_partial"} {
		t.Run(partial, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeExec(t, db,
				"DROP TABLE backend_login_attempt", "DROP TABLE backend_user_session",
				"ALTER TABLE integration DROP COLUMN backend_identity_mode", "CALL set_schema_version(2)")
			authenticationUpgradeSeed(t, db)
			columnPresent := partial == "column_only" || partial == "column_and_session_table" || partial == "all_prerelease_objects" || partial == "current_version_partial"
			sessionPresent := partial == "session_table_only" || partial == "column_and_session_table" || partial == "all_prerelease_objects" || partial == "current_version_partial"
			if columnPresent {
				authenticationUpgradeExec(t, db, "ALTER TABLE integration ADD COLUMN backend_identity_mode VARCHAR(128) NOT NULL DEFAULT 'shared' AFTER backend_principal_id",
					"UPDATE integration SET backend_identity_mode='slack_user' WHERE id=101")
			}
			var sessionBefore, attemptBefore string
			if sessionPresent {
				authenticationUpgradeExec(t, db, authenticationCanonicalTable(t, "backend_user_session"),
					"INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at) VALUES(701,101,'U-kept','linked-subject','synthetic protected fixture','ready',7,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')")
				sessionBefore = authenticationUpgradeDigest(t, db, "SELECT * FROM backend_user_session ORDER BY id")
			}
			if partial == "all_prerelease_objects" {
				authenticationUpgradeExec(t, db, authenticationCanonicalTable(t, "backend_login_attempt"),
					"INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(801,701,501,7,REPEAT('a',64),'pending','2026-11-19 12:10:00.123','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')")
				attemptBefore = authenticationUpgradeDigest(t, db, "SELECT * FROM backend_login_attempt ORDER BY id")
			}
			if partial == "current_version_partial" {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(3)")
			}
			before := authenticationUpgradeBusiness(t, db)
			for range 2 { // First upgrade, then idempotent current-version replay.
				output, err := applyGatewayDefinition(t, cfg)
				if err != nil {
					t.Fatalf("additive authentication upgrade failed: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
				if authenticationUpgradeBusiness(t, db) != before {
					t.Fatal("authentication upgrade changed stable integration, binding or job data")
				}
				for _, table := range []string{"integration", "conversation_binding", "gateway_job"} {
					var count int
					storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count))
					if count != 2 {
						t.Fatalf("%s row count changed: %d", table, count)
					}
				}
				var first, second string
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT backend_identity_mode FROM integration WHERE id=101").Scan(&first))
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT backend_identity_mode FROM integration WHERE id=102").Scan(&second))
				wantFirst := "shared"
				if columnPresent {
					wantFirst = "slack_user"
				}
				if first != wantFirst || second != "shared" {
					t.Fatal("upgrade replaced an existing identity mode or failed to default old assignments to shared")
				}
				if sessionPresent && authenticationUpgradeDigest(t, db, "SELECT * FROM backend_user_session ORDER BY id") != sessionBefore {
					t.Fatal("upgrade changed an existing account link")
				}
				if attemptBefore != "" && authenticationUpgradeDigest(t, db, "SELECT * FROM backend_login_attempt ORDER BY id") != attemptBefore {
					t.Fatal("upgrade changed an existing login attempt")
				}
			}
		})
	}
}

func TestSchema028RejectsFutureAndIncompatibleBeforeAdditions(t *testing.T) {
	for _, future := range []bool{true, false} {
		name := "renamed_legacy_table"
		if future {
			name = "future_version"
		}
		t.Run(name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeExec(t, db,
				"DROP TABLE backend_login_attempt", "DROP TABLE backend_user_session",
				"ALTER TABLE integration DROP COLUMN backend_identity_mode", "CALL set_schema_version(2)")
			authenticationUpgradeSeed(t, db)
			wantVersion, wantError := 2, "Incompatible gateway schema"
			if future {
				authenticationUpgradeExec(t, db, "CALL set_schema_version(8)")
				wantVersion, wantError = 8, "Installed gateway schema is newer"
			} else {
				authenticationUpgradeExec(t, db, "CREATE TABLE integrations(id BIGINT PRIMARY KEY)")
			}
			before := authenticationUpgradeBusiness(t, db)
			output, err := applyGatewayDefinition(t, cfg)
			if err == nil || !strings.Contains(string(output), wantError) {
				t.Fatalf("unsupported schema accepted: err=%v output=%s", err, output)
			}
			if authenticationUpgradeBusiness(t, db) != before {
				t.Fatal("failed upgrade changed business rows")
			}
			var version, additions int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='backend_identity_mode')+(SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ('backend_user_session','backend_login_attempt'))").Scan(&additions))
			if version != wantVersion || additions != 0 {
				t.Fatal("failed schema validation performed an authentication upgrade")
			}
		})
	}
}

func TestSchema028RejectsMalformedAuthenticationBeforeAdditions(t *testing.T) {
	for _, layout := range []string{"wrong_mode_type", "wrong_mode_default", "malformed_session", "malformed_attempt"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeExec(t, db,
				"DROP TABLE backend_login_attempt", "DROP TABLE backend_user_session",
				"ALTER TABLE integration DROP COLUMN backend_identity_mode", "CALL set_schema_version(2)")
			authenticationUpgradeSeed(t, db)
			var unchangedQuery string
			switch layout {
			case "wrong_mode_type":
				authenticationUpgradeExec(t, db, "ALTER TABLE integration ADD COLUMN backend_identity_mode INT NOT NULL DEFAULT 0")
				unchangedQuery = "SELECT data_type FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='backend_identity_mode'"
			case "wrong_mode_default":
				authenticationUpgradeExec(t, db, "ALTER TABLE integration ADD COLUMN backend_identity_mode VARCHAR(128) NOT NULL DEFAULT 'Shared'")
				unchangedQuery = "SELECT column_default FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='backend_identity_mode'"
			case "malformed_session":
				authenticationUpgradeExec(t, db, "CREATE TABLE backend_user_session(id BIGINT PRIMARY KEY AUTO_INCREMENT)")
				unchangedQuery = "SELECT column_name FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' ORDER BY ordinal_position"
			case "malformed_attempt":
				authenticationUpgradeExec(t, db, authenticationCanonicalTable(t, "backend_user_session"), authenticationCanonicalTable(t, "backend_login_attempt"))
			}
			if layout == "malformed_attempt" {
				// Create the correct parent first, then remove one required child
				// column. No application data is copied or repaired by the DDL.
				unchangedQuery = "SELECT column_name FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' ORDER BY ordinal_position"
				authenticationUpgradeExec(t, db, "ALTER TABLE backend_login_attempt DROP COLUMN oauth_state_hash")
			}
			before := authenticationUpgradeBusiness(t, db)
			layoutBefore := authenticationUpgradeDigest(t, db, unchangedQuery)
			output, err := applyGatewayDefinition(t, cfg)
			if err == nil || !strings.Contains(string(output), "Incompatible gateway authentication") {
				t.Fatalf("malformed authentication schema accepted: err=%v output=%s", err, output)
			}
			var version int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
			if version != 2 || authenticationUpgradeBusiness(t, db) != before || authenticationUpgradeDigest(t, db, unchangedQuery) != layoutBefore {
				t.Fatal("failed authentication upgrade changed data, layout or version")
			}
		})
	}
}
