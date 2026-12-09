package sqlite

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestBaselineGatewayJobKindPreservesJobsOnReapply(t *testing.T) {
	path := baselineDeliveryFixture(t)
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	_, err = db.Exec("UPDATE gateway_job SET prompt_text='!account logout' WHERE id=42")
	storetest.Must(t, err)
	wantJobs := deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id")
	wantHistory := deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version")
	wantBinding := deliveryRows(t, db, "SELECT * FROM conversation_binding ORDER BY id")
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	storetest.Must(t, s.CheckSchema(t.Context()))
	for range 2 {
		storetest.Must(t, s.Migrate(t.Context()))
		storetest.Must(t, s.CheckSchema(t.Context()))
		if !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id"), wantJobs) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM conversation_binding ORDER BY id"), wantBinding) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version"), wantHistory) {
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
