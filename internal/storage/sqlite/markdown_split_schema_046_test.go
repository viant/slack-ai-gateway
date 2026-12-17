package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const markdown046LegacyColumns = "id,job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at,slack_message_id,created_at,updated_at,slack_message_format"

func markdown046Prior(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "version-three.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	list, err := migrationList()
	storetest.Must(t, err)
	for _, m := range list[:3] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed + `
INSERT INTO slack_delivery_attempt(id,outgoing_message_id,attempt_number,started_at,details) VALUES(77,66,1,'2026-01-01','kept history');`)
	storetest.Must(t, err)
	return path
}

func TestMarkdownSplit046SQLiteUpgradePreservesRowsAndNativeIdentities(t *testing.T) {
	s, err := Open(t.Context(), markdown046Prior(t), false)
	storetest.Must(t, err)
	defer s.Close()
	db := fixtureDB(t, s)
	queries := []string{
		"SELECT * FROM integration ORDER BY id", "SELECT * FROM gateway_job ORDER BY id",
		"SELECT " + markdown046LegacyColumns + " FROM slack_outgoing_message ORDER BY id",
		"SELECT * FROM slack_delivery_resolution ORDER BY id", "SELECT * FROM slack_delivery_attempt ORDER BY id",
		"SELECT * FROM schema_migrations WHERE version<=3 ORDER BY version", "SELECT * FROM sqlite_sequence ORDER BY name",
	}
	before := make(map[string][]string)
	for _, query := range queries {
		before[query] = deliveryRows(t, db, query)
	}
	if err = s.CheckSchema(t.Context()); err == nil || !strings.Contains(err.Error(), "run migrate explicitly") {
		t.Fatalf("version three accepted without migration: %v", err)
	}
	for range 2 {
		storetest.Must(t, s.Migrate(t.Context()))
		for query, want := range before {
			if !reflect.DeepEqual(deliveryRows(t, db, query), want) {
				t.Fatalf("additive migration changed retained facts: %s", query)
			}
		}
	}
	var count int
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE parent_outgoing_message_id IS NULL AND markdown_split_depth=0").Scan(&count))
	if count != 3 {
		t.Fatal("historical messages must remain roots with depth zero")
	}
	storetest.Must(t, db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('slack_outgoing_message') WHERE (name='parent_outgoing_message_id' AND type='INTEGER' AND "notnull"=0 AND dflt_value IS NULL) OR (name='markdown_split_depth' AND type='INTEGER' AND "notnull"=1 AND dflt_value='0')`).Scan(&count))
	if count != 2 {
		t.Fatal("incorrect split lineage column definitions")
	}
	storetest.Must(t, db.QueryRow(`SELECT COUNT(*) FROM pragma_foreign_key_list('slack_outgoing_message') WHERE "from"='parent_outgoing_message_id'`).Scan(&count))
	if count != 0 {
		t.Fatal("lineage must not add a self-referencing cascade")
	}
	var columns string
	storetest.Must(t, db.QueryRow("SELECT GROUP_CONCAT(name,',') FROM pragma_index_info('slack_outgoing_message_parent')").Scan(&columns))
	if columns != "parent_outgoing_message_id" {
		t.Fatal("split lineage index was not provisioned")
	}
	var parent int64 = 66
	for depth := 1; depth <= 20; depth++ {
		result, err := db.Exec(`INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,parent_outgoing_message_id,markdown_split_depth,created_at,updated_at) VALUES(42,?,'split child','pending',?,?,'2026-01-01','2026-01-01')`, depth, parent, depth)
		storetest.Must(t, err)
		parent, err = result.LastInsertId()
		storetest.Must(t, err)
		if depth == 1 && parent != 1000 {
			t.Fatalf("outgoing identity high water lost: %d", parent)
		}
	}
	_, err = db.Exec("DELETE FROM gateway_job WHERE id=42")
	storetest.Must(t, err)
	storetest.Must(t, db.QueryRow("SELECT (SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=42)+(SELECT COUNT(*) FROM slack_delivery_attempt)+(SELECT COUNT(*) FROM slack_delivery_resolution WHERE id=88)").Scan(&count))
	if count != 0 || len(deliveryRows(t, db, "PRAGMA foreign_key_check")) != 0 {
		t.Fatal("job deletion did not cascade the complete deep lineage and history")
	}
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE id=68").Scan(&count))
	if count != 1 {
		t.Fatal("lineage deletion affected another job")
	}
}

func TestMarkdownSplit046SQLiteUpgradeRollsBackOnConflict(t *testing.T) {
	for _, mutation := range []string{
		"ALTER TABLE slack_outgoing_message ADD COLUMN parent_outgoing_message_id INTEGER",
		"CREATE INDEX slack_outgoing_message_parent ON slack_outgoing_message(job_id)",
	} {
		t.Run(mutation, func(t *testing.T) {
			s, err := Open(t.Context(), markdown046Prior(t), false)
			storetest.Must(t, err)
			defer s.Close()
			db := fixtureDB(t, s)
			_, err = db.Exec(mutation)
			storetest.Must(t, err)
			queries := []string{"SELECT * FROM slack_outgoing_message", "SELECT * FROM schema_migrations ORDER BY version", "SELECT * FROM sqlite_sequence ORDER BY name", "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"}
			before := make(map[string][]string)
			for _, query := range queries {
				before[query] = deliveryRows(t, db, query)
			}
			if err = s.Migrate(t.Context()); err == nil {
				t.Fatal("conflicting lineage schema did not abort migration")
			}
			for query, want := range before {
				if !reflect.DeepEqual(deliveryRows(t, db, query), want) {
					t.Fatalf("failed migration changed retained facts: %s", query)
				}
			}
		})
	}
}

func TestMarkdownSplit046SQLiteSchemaGuard(t *testing.T) {
	for _, mutation := range []string{
		"ALTER TABLE slack_outgoing_message DROP COLUMN markdown_split_depth",
		"DROP INDEX slack_outgoing_message_parent",
	} {
		t.Run(mutation, func(t *testing.T) {
			s := fixture(t).Store.(*scopedFixture)
			_, err := fixtureDB(t, s).Exec(mutation)
			storetest.Must(t, err)
			if err = s.CheckSchema(t.Context()); err == nil {
				t.Fatal("incomplete split lineage schema accepted")
			}
		})
	}
}
