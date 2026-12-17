package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func delivery040Prior(t *testing.T, empty bool) (string, map[string][]string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "version-one.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	list, err := migrationList()
	storetest.Must(t, err)
	_, err = db.Exec(list[0].sql)
	storetest.Must(t, err)
	_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(1,?,'2026-01-01')", list[0].checksum)
	storetest.Must(t, err)
	_, err = db.Exec(deliveryLeafSeed)
	storetest.Must(t, err)
	if empty {
		_, err = db.Exec("DELETE FROM slack_delivery_resolution; DELETE FROM slack_outgoing_message")
		storetest.Must(t, err)
	}
	before := map[string][]string{}
	for _, table := range []string{"integration", "gateway_job", "slack_outgoing_message", "slack_delivery_resolution"} {
		columns := "*"
		if table == "slack_outgoing_message" {
			columns = markdown046LegacyColumns
		}
		before[table] = deliveryRows(t, db, "SELECT "+columns+" FROM "+table+" ORDER BY 1")
	}
	storetest.Must(t, db.Close())
	return path, before
}

func TestDeliveryAttempt040SQLiteUpgradePreservesRowsAndSequence(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "populated", true: "empty_high_water"}[empty], func(t *testing.T) {
			path, before := delivery040Prior(t, empty)
			s, err := Open(t.Context(), path, false)
			storetest.Must(t, err)
			if err = s.CheckSchema(t.Context()); err == nil {
				t.Fatal("version one was accepted without explicit migration")
			}
			storetest.Must(t, s.Migrate(t.Context()))
			storetest.Must(t, s.Close())
			s, err = Open(t.Context(), path, false)
			storetest.Must(t, err)
			defer s.Close()
			storetest.Must(t, s.CheckSchema(t.Context()))
			storetest.Must(t, s.Migrate(t.Context()))
			db := fixtureDB(t, s)
			for table, want := range before {
				columns := "*"
				if table == "slack_outgoing_message" {
					columns = markdown046LegacyColumns
				}
				if got := deliveryRows(t, db, "SELECT "+columns+" FROM "+table+" ORDER BY 1"); !reflect.DeepEqual(got, want) {
					t.Fatalf("migration changed %s: got %v want %v", table, got, want)
				}
			}
			assertDeliveryCascades(t, db)
			var enabled, versions int
			storetest.Must(t, db.QueryRow("PRAGMA foreign_keys").Scan(&enabled))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions))
			if enabled != 1 || versions != 4 || len(deliveryRows(t, db, "PRAGMA foreign_key_check")) != 0 {
				t.Fatal("migration lost FK enforcement or complete version history")
			}
			result, err := db.Exec("INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_delivery_state,created_at,updated_at) VALUES(43,100,'pending','2026-01-01','2026-01-01')")
			storetest.Must(t, err)
			id, err := result.LastInsertId()
			storetest.Must(t, err)
			if id != 1000 {
				t.Fatalf("outbox high water lost: %d", id)
			}
			result, err = db.Exec("INSERT INTO slack_delivery_resolution(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at) VALUES(1000,'retry',1,'2026-01-01')")
			storetest.Must(t, err)
			id, err = result.LastInsertId()
			storetest.Must(t, err)
			if id != 2000 {
				t.Fatalf("resolution high water lost: %d", id)
			}
			_, err = db.Exec("INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at) VALUES(1000,1,'2026-01-01')")
			storetest.Must(t, err)
			var outcome, code, category, message string
			var finished, status, duration, details any
			storetest.Must(t, db.QueryRow("SELECT outcome,error_code,error_category,slack_message_id,finished_at,http_status,duration_ms,details FROM slack_delivery_attempt").Scan(&outcome, &code, &category, &message, &finished, &status, &duration, &details))
			if outcome != "started" || code != "" || category != "" || message != "" || finished != nil || status != nil || duration != nil || details != nil {
				t.Fatal("attempt defaults invented observations")
			}
			for _, kind := range []string{"response_truncated", "delivery_failure_notice"} {
				_, err = db.Exec("UPDATE slack_outgoing_message SET slack_message_kind=? WHERE id=1000", kind)
				storetest.Must(t, err)
			}
			for _, state := range []string{"abandoned", "skipped"} {
				_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state=? WHERE id=1000", state)
				storetest.Must(t, err)
			}
			_, err = db.Exec("INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at) VALUES(1000,1,'2026-01-01')")
			if err == nil {
				t.Fatal("duplicate attempt accepted")
			}
			_, err = db.Exec("DELETE FROM slack_outgoing_message WHERE id=1000")
			storetest.Must(t, err)
			if len(deliveryRows(t, db, "SELECT id FROM slack_delivery_attempt")) != 0 || len(deliveryRows(t, db, "SELECT id FROM slack_delivery_resolution WHERE id=2000")) != 0 {
				t.Fatal("outbox deletion did not cascade its owned history")
			}
		})
	}
}

func TestDeliveryAttempt040SQLiteMigrationFailureRollsBackRebuild(t *testing.T) {
	path, before := delivery040Prior(t, false)
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	db := fixtureDB(t, s)
	_, err = db.Exec("CREATE TABLE slack_delivery_attempt(id INTEGER PRIMARY KEY)")
	storetest.Must(t, err)
	schema := deliveryRows(t, db, "SELECT type,name,sql FROM sqlite_master ORDER BY type,name")
	sequence := deliveryRows(t, db, "SELECT name,seq FROM sqlite_sequence ORDER BY name")
	if err = s.Migrate(t.Context()); err == nil {
		t.Fatal("conflicting history table did not abort migration")
	}
	for table, want := range before {
		if !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM "+table+" ORDER BY 1"), want) {
			t.Fatalf("failed migration changed %s", table)
		}
	}
	if !reflect.DeepEqual(schema, deliveryRows(t, db, "SELECT type,name,sql FROM sqlite_master ORDER BY type,name")) || !reflect.DeepEqual(sequence, deliveryRows(t, db, "SELECT name,seq FROM sqlite_sequence ORDER BY name")) {
		t.Fatal("failed rebuild changed native schema or sequences")
	}
	var versions int
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions))
	if versions != 1 || len(deliveryRows(t, db, "PRAGMA foreign_key_check")) != 0 {
		t.Fatal("failed rebuild committed a version or FK violation")
	}
}

func TestDeliveryAttempt040SQLiteSchemaGuard(t *testing.T) {
	for _, mutation := range []string{
		"DROP TABLE slack_delivery_attempt",
		"ALTER TABLE slack_delivery_attempt DROP COLUMN error_category",
		"DROP INDEX slack_delivery_attempt_outgoing_attempt",
		"DROP INDEX slack_delivery_attempt_outgoing_attempt; CREATE UNIQUE INDEX slack_delivery_attempt_outgoing_attempt ON slack_delivery_attempt(attempt_number,outgoing_message_id)",
	} {
		t.Run(strings.Split(mutation, " ")[0]+"_"+mutation, func(t *testing.T) {
			s := fixture(t).Store.(*scopedFixture)
			_, err := fixtureDB(t, s).Exec(mutation)
			storetest.Must(t, err)
			if err = s.CheckSchema(t.Context()); err == nil {
				t.Fatal("incompatible history schema accepted")
			}
		})
	}
}
