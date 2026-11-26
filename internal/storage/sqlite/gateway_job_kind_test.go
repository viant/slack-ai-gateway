package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Compare historical columns across additive migrations without SELECT * also
// treating a newly added column as a change to an existing stored value.
func gatewayJobPreKindRows(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("SELECT name FROM pragma_table_info('gateway_job') WHERE name<>'gateway_job_kind' ORDER BY cid")
	storetest.Must(t, err)
	var columns []string
	for rows.Next() {
		var name string
		storetest.Must(t, rows.Scan(&name))
		columns = append(columns, `"`+name+`"`)
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	return deliveryRows(t, db, "SELECT "+strings.Join(columns, ",")+" FROM gateway_job ORDER BY id")
}

func TestGatewayJobKindUpgradePreservesJobsAndHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job-kind.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	list, err := migrationList()
	storetest.Must(t, err)
	for _, m := range list[:5] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01 00:00:00.123')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed)
	storetest.Must(t, err)
	_, err = db.Exec("UPDATE gateway_job SET prompt_text='!account logout' WHERE id=42")
	storetest.Must(t, err)
	wantJobs := gatewayJobPreKindRows(t, db)
	wantHistory := deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version")
	wantBinding := deliveryRows(t, db, "SELECT * FROM conversation_binding ORDER BY id")
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	if err = s.CheckSchema(t.Context()); err == nil {
		t.Fatal("old schema accepted before explicit migration")
	}
	for range 2 {
		storetest.Must(t, s.Migrate(t.Context()))
		storetest.Must(t, s.CheckSchema(t.Context()))
		if !reflect.DeepEqual(gatewayJobPreKindRows(t, db), wantJobs) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM conversation_binding ORDER BY id"), wantBinding) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM schema_migrations WHERE version<=5 ORDER BY version"), wantHistory) {
			t.Fatal("job classification changed historical job/binding data or migration checksums")
		}
		var prompts, jobs, columns int
		storetest.Must(t, db.QueryRow("SELECT COUNT(*),SUM(gateway_job_kind='prompt') FROM gateway_job").Scan(&jobs, &prompts))
		storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('gateway_job') WHERE name='gateway_job_kind' AND type='TEXT' AND \"notnull\"=1 AND dflt_value=\"'prompt'\"").Scan(&columns))
		if prompts != jobs || jobs == 0 || columns != 1 {
			t.Fatal("existing jobs must default to prompt in a non-null TEXT column")
		}
		assertDeliveryCascades(t, db)
	}
	for _, kind := range []string{"account_login", "account_logout", "account_status", "account_invalid", "future_kind"} {
		_, err = db.Exec("UPDATE gateway_job SET gateway_job_kind=? WHERE id=42", kind)
		storetest.Must(t, err)
	}
	storetest.Must(t, s.Migrate(t.Context()))
	var kind string
	storetest.Must(t, db.QueryRow("SELECT gateway_job_kind FROM gateway_job WHERE id=42").Scan(&kind))
	if kind != "future_kind" {
		t.Fatal("reapplication reclassified an existing job")
	}
}
