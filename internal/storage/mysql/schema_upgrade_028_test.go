package mysql

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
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
		"SELECT * FROM integration ORDER BY id",
		"SELECT * FROM conversation_binding ORDER BY id", "SELECT * FROM gateway_job ORDER BY id")
}

func authenticationUpgradeCurrent(t *testing.T, db *sql.DB) {
	t.Helper()
	var version, tables int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ('integration','conversation_binding','gateway_job','gateway_job_attachment','gateway_elicitation','slack_outgoing_message','slack_delivery_resolution','slack_delivery_attempt','slack_agent_session_publication','backend_user_session','backend_login_attempt')").Scan(&tables))
	if version != 7 || tables != 11 {
		t.Fatalf("incomplete baseline: version=%d tables=%d", version, tables)
	}
	var defaultMode, nullable string
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT column_default,is_nullable FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='backend_identity_mode'").Scan(&defaultMode, &nullable))
	if defaultMode != "shared" || nullable != "NO" {
		t.Fatalf("unexpected identity default/nullability: %s/%s", defaultMode, nullable)
	}
}

func authenticationUpgradeSeedAccount(t *testing.T, db *sql.DB) {
	t.Helper()
	authenticationUpgradeExec(t, db,
		"INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at) VALUES(701,101,'U-kept','linked-subject','opaque/native-session-🙂','ready',7,'2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')",
		"INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(801,701,501,7,REPEAT('a',64),'pending','2026-12-19 12:00:00.123','2026-11-19 12:01:00.456','2026-11-19 12:01:00.456')")
}

// Compare physical definitions, including generated constraint names. A current
// version may recreate its provisioning routines, but must not alter its tables.
func baselineSchemaSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	return authenticationUpgradeDigest(t, db,
		"SELECT table_name,column_name,ordinal_position,column_type,is_nullable,column_default,extra,character_set_name,collation_name FROM information_schema.columns WHERE table_schema=DATABASE() ORDER BY table_name,ordinal_position",
		"SELECT table_name,index_name,non_unique,seq_in_index,column_name,sub_part,collation,index_type,is_visible FROM information_schema.statistics WHERE table_schema=DATABASE() ORDER BY table_name,index_name,seq_in_index",
		"SELECT table_name,constraint_name,column_name,ordinal_position,referenced_table_schema,referenced_table_name,referenced_column_name FROM information_schema.key_column_usage WHERE constraint_schema=DATABASE() ORDER BY table_name,constraint_name,ordinal_position",
		"SELECT table_name,constraint_name,update_rule,delete_rule FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE() ORDER BY table_name,constraint_name")
}

func TestSchemaBaselineFreshAndVersionOneReapplication(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t) // The owned fixture bootstraps from an empty database.
	authenticationUpgradeCurrent(t, db)
	authenticationUpgradeSeed(t, db)
	authenticationUpgradeSeedAccount(t, db)
	leafCascadeSeedMessages(t, db)
	authenticationUpgradeExec(t, db, "INSERT INTO slack_agent_session_publication(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,created_at,updated_at) VALUES(101,'C','root-1',501,501,'U1','2026-11-19 12:00:00.123','2026-11-19 12:01:00.456')")
	before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
	for range 2 {
		if output, err := applyGatewayDefinition(t, cfg); err != nil {
			t.Fatalf("baseline reapplication failed: %v %s", err, output)
		}
		authenticationUpgradeCurrent(t, db)
		if leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
			t.Fatal("version-one reapplication changed business/authentication data or physical schema")
		}
	}
}

func TestSchemaBaselineLeavesUnknownVersionsUnchanged(t *testing.T) {
	for _, ahead := range []int{1, 5} {
		t.Run(fmt.Sprintf("current_plus_%d", ahead), func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			var current int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&current))
			version := current + ahead
			authenticationUpgradeExec(t, db, fmt.Sprintf("CALL set_schema_version(%d)", version))
			before := authenticationUpgradeBusiness(t, db) + baselineSchemaSnapshot(t, db)
			if output, err := applyGatewayDefinition(t, cfg); err != nil {
				t.Fatalf("unknown-version reapplication failed: %v %s", err, output)
			}
			var actual int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&actual))
			if actual != version || authenticationUpgradeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
				t.Fatal("unknown-version reapplication changed data, tables or version")
			}
		})
	}
}

func TestSchemaBaselineRetriesCompatibleIntegrationPrefix(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	// Reconstruct an interrupted bootstrap after its compatible first table.
	// All DDL here affects only the database owned by this native fixture.
	authenticationUpgradeExec(t, db,
		"DROP TABLE gateway_elicitation", "DROP TABLE gateway_job_attachment",
		"DROP TABLE backend_login_attempt", "DROP TABLE backend_user_session",
		"DROP TABLE slack_agent_session_publication", "DROP TABLE slack_delivery_attempt", "DROP TABLE slack_delivery_resolution",
		"DROP TABLE slack_outgoing_message", "DROP TABLE gateway_job", "DROP TABLE conversation_binding",
		"DELETE FROM schema_version")
	before := authenticationUpgradeDigest(t, db, "SELECT * FROM integration ORDER BY id")
	for range 2 {
		if output, err := applyGatewayDefinition(t, cfg); err != nil {
			t.Fatalf("compatible partial bootstrap failed: %v %s", err, output)
		}
		authenticationUpgradeCurrent(t, db)
		if authenticationUpgradeDigest(t, db, "SELECT * FROM integration ORDER BY id") != before {
			t.Fatal("partial bootstrap changed existing integration rows")
		}
	}
}

func assertBaselineDefinitionRejected(t *testing.T, db *sql.DB, cfg *driver.Config, message string) {
	t.Helper()
	var version int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
	before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
	output, err := applyGatewayDefinition(t, cfg)
	if err == nil || !strings.Contains(string(output), message) {
		t.Fatalf("malformed baseline definition accepted: err=%v output=%s", err, output)
	}
	var actual int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&actual))
	if actual != version || leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
		t.Fatal("failed baseline validation changed data, physical schema or version")
	}
}
