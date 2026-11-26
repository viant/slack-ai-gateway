package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const deliveryLeafSeed = `
INSERT INTO integration(id,name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,created_at,updated_at)
 VALUES(7,'kept',1,'A','T','agently','https://backend.example.test','steward','principal','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123');
INSERT INTO gateway_job(id,integration_id,slack_channel_id,slack_thread_root_message_id,slack_event_id,slack_prompt_author_id,slack_prompt_message_id,prompt_text,prompt_has_attachments,gateway_request_id,gateway_execution_state,created_at,gateway_execution_updated_at,gateway_status_updated_at)
 VALUES(42,7,'D','thread-42','event-42','alice','1.000001','kept prompt 🙂',0,'request-42','completed','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123'),
 (43,7,'D','thread-43','event-43','bob','2.000001','unrelated prompt',0,'request-43','completed','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123');
INSERT INTO slack_outgoing_message(id,job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at,slack_message_id,created_at,updated_at,slack_message_format)
 VALUES(66,42,0,'kept response 🙂','response','delivered',3,'2026-01-01 00:00:01.234','3.000001','2026-01-01 00:00:00.123','2026-01-01 00:00:02.345','markdown'),
 (67,42,-1,'kept notice','authentication_notice','failed',1,NULL,'','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123','plain'),
 (68,43,0,'unrelated response','response','delivered',1,NULL,'4.000001','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123','plain');
INSERT INTO slack_delivery_resolution(id,outgoing_message_id,resolution_action,slack_message_id,duplicate_delivery_risk_accepted,created_at)
 VALUES(88,66,'delivered','3.000001',0,'2026-01-01 00:00:00.123'),
 (89,68,'retry','',1,'2026-01-01 00:00:00.123');
UPDATE sqlite_sequence SET seq=999 WHERE name='slack_outgoing_message';
UPDATE sqlite_sequence SET seq=1999 WHERE name='slack_delivery_resolution';`

func versionTwoDeliveryFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "version-two.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	list, err := migrationList()
	storetest.Must(t, err)
	for _, m := range list[:2] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01 00:00:00.123')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed)
	storetest.Must(t, err)
	storetest.Must(t, db.Close())
	return path
}

func deliveryRows(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
	storetest.Must(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	storetest.Must(t, err)
	var result []string
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		storetest.Must(t, rows.Scan(targets...))
		for i, v := range values {
			if b, ok := v.([]byte); ok {
				values[i] = string(b)
			}
		}
		result = append(result, fmt.Sprint(values))
	}
	storetest.Must(t, rows.Err())
	return result
}

func assertDeliveryCascades(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`SELECT m.name,f."from",f."table",f.on_delete FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) f WHERE m.type='table' ORDER BY m.name,f.id`)
	storetest.Must(t, err)
	defer rows.Close()
	cascades := map[string]bool{}
	for rows.Next() {
		var table, column, parent, action string
		storetest.Must(t, rows.Scan(&table, &column, &parent, &action))
		key := table + "." + column + "->" + parent
		if key == "slack_outgoing_message.job_id->gateway_job" || key == "slack_delivery_resolution.outgoing_message_id->slack_outgoing_message" {
			if action != "CASCADE" {
				t.Fatalf("leaf relationship %s is %s", key, action)
			}
			cascades[key] = true
		} else if action != "NO ACTION" && action != "RESTRICT" {
			t.Fatalf("non-leaf relationship cascades: %s %s", key, action)
		}
	}
	storetest.Must(t, rows.Err())
	if len(cascades) != 2 {
		t.Fatalf("expected exactly two leaf cascades, got %v", cascades)
	}
}

func TestDeliveryCascadeMigrationPreservesVersionTwoDataAndIndexes(t *testing.T) {
	ctx := context.Background()
	path := versionTwoDeliveryFixture(t)
	s, err := Open(ctx, path, false)
	storetest.Must(t, err)
	defer s.Close()
	db := fixtureDB(t, s)
	before := map[string][]string{}
	for _, table := range []string{"integration", "gateway_job", "slack_outgoing_message", "slack_delivery_resolution", "schema_migrations"} {
		if table == "gateway_job" {
			before[table] = gatewayJobPreKindRows(t, db)
			continue
		}
		before[table] = deliveryRows(t, db, "SELECT * FROM "+table+" ORDER BY 1")
	}
	if err = s.CheckSchema(ctx); err == nil {
		t.Fatal("version two silently accepted without explicit migrate")
	}
	storetest.Must(t, s.Migrate(ctx))
	for table, want := range before {
		if table == "gateway_job" {
			if got := gatewayJobPreKindRows(t, db); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s changed during leaf rebuild: got %v want %v", table, got, want)
			}
			continue
		}
		query := "SELECT * FROM " + table
		if table == "schema_migrations" {
			query += " WHERE version<=2"
		}
		if got := deliveryRows(t, db, query+" ORDER BY 1"); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s changed during leaf rebuild: got %v want %v", table, got, want)
		}
	}
	assertDeliveryCascades(t, db)
	for _, index := range []struct{ name, columns string }{
		{"slack_outgoing_message_pending", "slack_delivery_state,slack_delivery_next_attempt_at,id"},
		{"slack_outgoing_message_job_state", "job_id,slack_delivery_state,id"},
		{"slack_outgoing_message_cooldown", "slack_delivery_state,slack_delivery_next_attempt_at,job_id"},
		{"slack_delivery_resolution_outgoing", "outgoing_message_id"},
	} {
		var got string
		storetest.Must(t, db.QueryRow("SELECT GROUP_CONCAT(name,',') FROM (SELECT name FROM pragma_index_info(?) ORDER BY seqno)", index.name).Scan(&got))
		if got != index.columns {
			t.Fatalf("index %s columns %s", index.name, got)
		}
	}
	var foreignKeys int
	storetest.Must(t, db.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys))
	if foreignKeys != 1 {
		t.Fatal("migration disabled foreign keys")
	}
	check, err := db.Query("PRAGMA foreign_key_check")
	storetest.Must(t, err)
	if check.Next() {
		t.Fatal("migration left foreign-key violations")
	}
	storetest.Must(t, check.Close())
	var seq int
	for name, want := range map[string]int{"slack_outgoing_message": 999, "slack_delivery_resolution": 1999} {
		storetest.Must(t, db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name=?", name).Scan(&seq))
		if seq != want {
			t.Fatalf("%s high-water=%d want %d", name, seq, want)
		}
	}
	list, err := migrationList()
	storetest.Must(t, err)
	var versions int
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions))
	if versions != len(list) {
		t.Fatalf("versions=%d want %d", versions, len(list))
	}
	var checksum string
	storetest.Must(t, db.QueryRow("SELECT checksum FROM schema_migrations WHERE version=3").Scan(&checksum))
	if checksum != list[2].checksum {
		t.Fatal("leaf migration checksum differs")
	}
	storetest.Must(t, s.Migrate(ctx))
	storetest.Must(t, s.CheckSchema(ctx))
	_, err = db.Exec("DELETE FROM gateway_job WHERE id=42")
	storetest.Must(t, err)
	for _, test := range []struct {
		table string
		id    int
	}{{"gateway_job", 43}, {"slack_outgoing_message", 68}, {"slack_delivery_resolution", 89}} {
		got := deliveryRows(t, db, "SELECT id FROM "+test.table+" ORDER BY id")
		if !reflect.DeepEqual(got, []string{fmt.Sprintf("[%d]", test.id)}) {
			t.Fatalf("delete crossed graph boundary: %s %v", test.table, got)
		}
	}
	result, err := db.Exec("INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_delivery_state,created_at,updated_at) VALUES(43,1,'pending','2026-01-01','2026-01-01')")
	storetest.Must(t, err)
	next, err := result.LastInsertId()
	storetest.Must(t, err)
	if next != 1000 {
		t.Fatalf("deleted IDs may be reused: next=%d", next)
	}
	_, err = db.Exec("INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_delivery_state,created_at,updated_at) VALUES(43,1,'pending','2026-01-01','2026-01-01')")
	if err == nil {
		t.Fatal("rebuild lost job/message uniqueness")
	}
	result, err = db.Exec("INSERT INTO slack_delivery_resolution(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at) VALUES(1000,'retry',1,'2026-01-01')")
	storetest.Must(t, err)
	next, err = result.LastInsertId()
	storetest.Must(t, err)
	if next != 2000 {
		t.Fatalf("resolution high-water lost: next=%d", next)
	}
}

func TestDeliveryCascadeRetainsRestrictiveLoginAndPublicationReferences(t *testing.T) {
	for _, blocker := range []string{"login_attempt", "publication"} {
		t.Run(blocker, func(t *testing.T) {
			path := versionTwoDeliveryFixture(t)
			ctx := context.Background()
			s, err := Open(ctx, path, false)
			storetest.Must(t, err)
			defer s.Close()
			storetest.Must(t, s.Migrate(ctx))
			db := fixtureDB(t, s)
			if blocker == "login_attempt" {
				_, err = db.Exec(`INSERT INTO backend_user_session(id,integration_id,slack_user_id,created_at,updated_at) VALUES(9,7,'alice','2026-01-01','2026-01-01');
INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at) VALUES(10,9,42,0,'private-ticket-hash','pending','2027-01-01','2026-01-01','2026-01-01');`)
			} else {
				_, err = db.Exec(`INSERT INTO slack_agent_session_publication(id,initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,created_at,updated_at) VALUES(10,7,'D','thread-42',42,42,'alice','2026-01-01','2026-01-01')`)
			}
			storetest.Must(t, err)
			_, err = db.Exec("DELETE FROM gateway_job WHERE id=42")
			if err == nil {
				t.Fatal("non-leaf reference did not block deletion")
			}
			for _, table := range []string{"gateway_job", "slack_outgoing_message", "slack_delivery_resolution"} {
				want := map[string]int{"gateway_job": 2, "slack_outgoing_message": 3, "slack_delivery_resolution": 2}[table]
				var got int
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&got))
				if got != want {
					t.Fatalf("failed delete changed %s: %d", table, got)
				}
			}
			_, err = db.Exec("DELETE FROM integration WHERE id=7")
			if err == nil {
				t.Fatal("integration deletion unexpectedly cascaded")
			}
		})
	}
}

func TestDeliveryCascadeMigrationRollbackAndChecksumGuards(t *testing.T) {
	for _, failure := range []string{"conflicting_rebuild_table", "initial_checksum", "recorded_missing_cascade"} {
		t.Run(failure, func(t *testing.T) {
			path := versionTwoDeliveryFixture(t)
			ctx := context.Background()
			s, err := Open(ctx, path, false)
			storetest.Must(t, err)
			defer s.Close()
			db := fixtureDB(t, s)
			before := deliveryRows(t, db, "SELECT * FROM slack_outgoing_message ORDER BY id")
			wantVersions := 2
			if failure == "initial_checksum" {
				_, err = db.Exec("UPDATE schema_migrations SET checksum='older-incompatible-plan028-layout' WHERE version=1")
			} else if failure == "recorded_missing_cascade" {
				list, listErr := migrationList()
				storetest.Must(t, listErr)
				_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(3,?,'2026-01-01')", list[2].checksum)
				storetest.Must(t, err)
				// Keep all later schema changes current so only the falsely
				// recorded cascade migration is rejected by CheckSchema.
				for _, m := range list[3:] {
					_, err = db.Exec(m.sql)
					storetest.Must(t, err)
					_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01')", m.version, m.checksum)
					storetest.Must(t, err)
				}
				wantVersions = len(list)
			} else {
				_, err = db.Exec("CREATE TABLE slack_delivery_resolution_rebuilt(id INTEGER)")
			}
			storetest.Must(t, err)
			if err = s.Migrate(ctx); err == nil {
				t.Fatal("incompatible migration state accepted")
			}
			if got := deliveryRows(t, db, "SELECT * FROM slack_outgoing_message ORDER BY id"); !reflect.DeepEqual(got, before) {
				t.Fatal("failed migration changed old rows")
			}
			var count int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&count))
			if count != wantVersions {
				t.Fatalf("failed migration recorded version: %d", count)
			}
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name='slack_outgoing_message_rebuilt'").Scan(&count))
			if count != 0 {
				t.Fatal("failed migration left replacement parent")
			}
			rows, err := db.Query("SELECT sql FROM sqlite_master WHERE name='slack_outgoing_message'")
			storetest.Must(t, err)
			defer rows.Close()
			if !rows.Next() {
				t.Fatal("old table lost")
			}
			var definition string
			storetest.Must(t, rows.Scan(&definition))
			if strings.Contains(definition, "CASCADE") {
				t.Fatal("failed migration changed old relationship")
			}
		})
	}
}
