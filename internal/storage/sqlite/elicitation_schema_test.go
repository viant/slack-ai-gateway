package sqlite

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestElicitationSQLiteMigrationPreservesLineageAndDeliveryHistory(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		name := "upgrade"
		if conflict {
			name = "rollback"
		}
		t.Run(name, func(t *testing.T) {
			path := markdown046Prior(t)
			db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
			storetest.Must(t, err)
			list, err := migrationList()
			storetest.Must(t, err)
			previous := list[3]
			_, err = db.Exec(previous.sql)
			storetest.Must(t, err)
			_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?, '2026-01-01')", previous.version, previous.checksum)
			storetest.Must(t, err)
			_, err = db.Exec(`
UPDATE slack_outgoing_message SET parent_outgoing_message_id=66, markdown_split_depth=1 WHERE id=67;
UPDATE slack_delivery_attempt SET operation='chat.postMessage',slack_request_id='fixture-request' WHERE id=77;
UPDATE sqlite_sequence SET seq=999 WHERE name='slack_delivery_attempt';`)
			storetest.Must(t, err)
			if conflict {
				_, err = db.Exec("CREATE TABLE gateway_elicitation (id INTEGER PRIMARY KEY)")
				storetest.Must(t, err)
			}
			queries := []string{
				"SELECT " + markdown046LegacyColumns + ",parent_outgoing_message_id,markdown_split_depth FROM slack_outgoing_message ORDER BY id",
				"SELECT * FROM slack_delivery_resolution ORDER BY id",
				"SELECT * FROM slack_delivery_attempt ORDER BY id",
				"SELECT * FROM sqlite_sequence ORDER BY name",
				"SELECT * FROM schema_migrations WHERE version<=4 ORDER BY version",
			}
			if conflict {
				queries = append(queries, "SELECT type,name,sql FROM sqlite_master ORDER BY type,name")
			}
			before := make(map[string][]string)
			for _, query := range queries {
				before[query] = deliveryRows(t, db, query)
			}
			storetest.Must(t, db.Close())

			s, err := Open(t.Context(), path, false)
			storetest.Must(t, err)
			defer s.Close()
			db = fixtureDB(t, s)
			err = s.Migrate(t.Context())
			if conflict {
				if err == nil {
					t.Fatal("accepted a conflicting elicitation table")
				}
			} else {
				storetest.Must(t, err)
				storetest.Must(t, s.Migrate(t.Context()))
			}
			for _, query := range queries {
				if !reflect.DeepEqual(deliveryRows(t, db, query), before[query]) {
					t.Fatalf("migration changed retained facts: %s", query)
				}
			}
			if len(deliveryRows(t, db, "PRAGMA foreign_key_check")) != 0 {
				t.Fatal("migration left dangling foreign keys")
			}
		})
	}
}
