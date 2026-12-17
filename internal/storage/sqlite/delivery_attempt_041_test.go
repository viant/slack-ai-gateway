package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const attempt041LegacyColumns = "id,outgoing_message_id,attempt_number,started_at,finished_at,outcome,error_code,error_category,http_status,duration_ms,details,slack_message_id"
const attempt041NewColumns = "operation,stage,error_origin,decision,max_attempts,retry_after_ms,next_attempt_at,payload_kind,payload_format,payload_characters,payload_bytes,payload_sha256,slack_request_id,application_version"

func delivery041Prior(t *testing.T, empty bool) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "version-two.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	list, err := migrationList()
	storetest.Must(t, err)
	if list[1].checksum != "09661c86d4bdaba0517d41a2e34eeb3d313b400a37424c2ea8119b2af32cab88" {
		t.Fatal("version-two migration checksum changed")
	}
	for _, m := range list[:2] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed + `
INSERT INTO slack_delivery_attempt(id,outgoing_message_id,attempt_number,started_at,finished_at,outcome,error_code,error_category,http_status,duration_ms,details,slack_message_id)
 VALUES(77,66,1,'2026-01-01 00:00:00.123','2026-01-01 00:00:01.234','unknown','kept_code','kept_category',503,1111,'legacy diagnostic 🙂','');
UPDATE sqlite_sequence SET seq=2999 WHERE name='slack_delivery_attempt';`)
	storetest.Must(t, err)
	if empty {
		_, err = db.Exec("DELETE FROM slack_delivery_attempt")
		storetest.Must(t, err)
	}
	return path
}

func TestDeliveryAttempt041SQLiteAdditiveUpgradePreservesHistory(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "populated", true: "empty_high_water"}[empty], func(t *testing.T) {
			s, err := Open(t.Context(), delivery041Prior(t, empty), false)
			storetest.Must(t, err)
			defer s.Close()
			db := fixtureDB(t, s)
			queries := []string{
				"SELECT * FROM integration ORDER BY id", "SELECT * FROM gateway_job ORDER BY id",
				"SELECT " + markdown046LegacyColumns + " FROM slack_outgoing_message ORDER BY id", "SELECT * FROM slack_delivery_resolution ORDER BY id",
				"SELECT " + attempt041LegacyColumns + " FROM slack_delivery_attempt ORDER BY id",
				"SELECT * FROM schema_migrations WHERE version<=2 ORDER BY version", "SELECT * FROM sqlite_sequence ORDER BY name",
			}
			before := make(map[string][]string)
			for _, query := range queries {
				before[query] = deliveryRows(t, db, query)
			}
			if err = s.CheckSchema(t.Context()); err == nil || !strings.Contains(err.Error(), "run migrate explicitly") {
				t.Fatalf("version two accepted without migration: %v", err)
			}
			storetest.Must(t, s.Migrate(t.Context()))
			storetest.Must(t, s.Migrate(t.Context()))
			var nullable int
			storetest.Must(t, db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('slack_delivery_attempt') WHERE cid>=12 AND "notnull"=0 AND dflt_value IS NULL`).Scan(&nullable))
			if nullable != 14 {
				t.Fatal("diagnostic additions must all preserve absent observations as NULL")
			}
			for query, want := range before {
				if !reflect.DeepEqual(deliveryRows(t, db, query), want) {
					t.Fatalf("additive migration changed retained facts: %s", query)
				}
			}
			rows, err := db.Query("SELECT " + attempt041NewColumns + " FROM slack_delivery_attempt")
			storetest.Must(t, err)
			for rows.Next() {
				values := make([]any, 14)
				pointers := make([]any, len(values))
				for i := range values {
					pointers[i] = &values[i]
				}
				storetest.Must(t, rows.Scan(pointers...))
				for _, value := range values {
					if value != nil {
						t.Fatal("migration invented historical diagnostics")
					}
				}
			}
			storetest.Must(t, rows.Err())
			storetest.Must(t, rows.Close())
			assertDeliveryCascades(t, db)
			if len(deliveryRows(t, db, "PRAGMA foreign_key_check")) != 0 {
				t.Fatal("migration left foreign-key violations")
			}
			fresh, err := Open(t.Context(), filepath.Join(t.TempDir(), "fresh.sqlite"), true)
			storetest.Must(t, err)
			defer fresh.Close()
			storetest.Must(t, fresh.Migrate(t.Context()))
			for _, query := range []string{"PRAGMA table_info(slack_delivery_attempt)", "PRAGMA foreign_key_list(slack_delivery_attempt)", "PRAGMA index_list(slack_delivery_attempt)"} {
				if !reflect.DeepEqual(deliveryRows(t, db, query), deliveryRows(t, fixtureDB(t, fresh), query)) {
					t.Fatalf("fresh and migrated definitions differ: %s", query)
				}
			}
			result, err := db.Exec("INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at) VALUES(68,2,'2026-01-01')")
			storetest.Must(t, err)
			id, err := result.LastInsertId()
			storetest.Must(t, err)
			if id != 3000 {
				t.Fatalf("attempt high water lost: %d", id)
			}
			_, err = db.Exec("DELETE FROM slack_outgoing_message WHERE id=68")
			storetest.Must(t, err)
			if len(deliveryRows(t, db, "SELECT id FROM slack_delivery_attempt WHERE id=3000")) != 0 {
				t.Fatal("history cascade was lost")
			}
		})
	}
}

func TestDeliveryAttempt041SQLiteUpgradeRollsBackOnConflict(t *testing.T) {
	for _, mutation := range []string{
		"ALTER TABLE slack_delivery_attempt ADD COLUMN operation TEXT",
		"CREATE INDEX slack_delivery_attempt_request ON slack_delivery_attempt(error_code)",
	} {
		t.Run(mutation, func(t *testing.T) {
			s, err := Open(t.Context(), delivery041Prior(t, false), false)
			storetest.Must(t, err)
			defer s.Close()
			db := fixtureDB(t, s)
			_, err = db.Exec(mutation)
			storetest.Must(t, err)
			queries := []string{"SELECT * FROM slack_delivery_attempt", "SELECT * FROM schema_migrations ORDER BY version", "SELECT * FROM sqlite_sequence ORDER BY name", "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"}
			before := make(map[string][]string)
			for _, query := range queries {
				before[query] = deliveryRows(t, db, query)
			}
			if err = s.Migrate(t.Context()); err == nil {
				t.Fatal("conflicting schema did not abort migration")
			}
			for query, want := range before {
				if !reflect.DeepEqual(deliveryRows(t, db, query), want) {
					t.Fatalf("failed migration changed retained facts: %s", query)
				}
			}
		})
	}
}

func TestDeliveryAttempt041SQLiteSchemaGuard(t *testing.T) {
	for _, mutation := range []string{
		"ALTER TABLE slack_delivery_attempt DROP COLUMN application_version",
		"DROP INDEX slack_delivery_attempt_error_finished",
		"DROP INDEX slack_delivery_attempt_request",
		"DROP INDEX slack_delivery_attempt_error_finished; CREATE INDEX slack_delivery_attempt_error_finished ON slack_delivery_attempt(finished_at,error_code,id)",
		"DROP INDEX slack_delivery_attempt_request; CREATE INDEX slack_delivery_attempt_request ON slack_delivery_attempt(slack_request_id) WHERE slack_request_id IS NOT NULL",
	} {
		t.Run(mutation, func(t *testing.T) {
			s := fixture(t).Store.(*scopedFixture)
			_, err := fixtureDB(t, s).Exec(mutation)
			storetest.Must(t, err)
			if err = s.CheckSchema(t.Context()); err == nil {
				t.Fatal("incompatible diagnostics schema accepted")
			}
		})
	}
}
