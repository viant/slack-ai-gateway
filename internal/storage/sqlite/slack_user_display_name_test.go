package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSlackUserDisplayNameUpgradePreservesSessionsAndHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "display-name.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	list, err := migrationList()
	storetest.Must(t, err)
	for _, m := range list[:4] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01 00:00:00.123')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed)
	storetest.Must(t, err)
	_, err = db.Exec(`INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at)
 VALUES(71,7,'alice','principal','opaque-native-session','ready',7,'2026-01-01 00:00:00.123','2026-01-01 00:01:00.456');
 INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at)
 VALUES(81,71,42,7,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','pending','2026-12-19 12:00:00.123','2026-01-01 00:00:00.123','2026-01-01 00:01:00.456')`)
	storetest.Must(t, err)
	oldColumns := "SELECT id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at FROM backend_user_session ORDER BY id"
	wantSession := deliveryRows(t, db, oldColumns)
	wantAttempts := deliveryRows(t, db, "SELECT * FROM backend_login_attempt ORDER BY id")
	wantHistory := deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version")
	wantJobs := deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id")
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	if err = s.CheckSchema(t.Context()); err == nil {
		t.Fatal("old schema accepted before explicit migration")
	}
	storetest.Must(t, s.Migrate(t.Context()))
	var name string
	storetest.Must(t, db.QueryRow("SELECT slack_user_display_name FROM backend_user_session WHERE id=71").Scan(&name))
	if name != "" {
		t.Fatal("an existing account was assigned an invented display name")
	}
	name = strings.Repeat("Display name Żółć 🙂 ", 100)
	_, err = db.Exec("UPDATE backend_user_session SET slack_user_display_name=? WHERE id=71", name)
	storetest.Must(t, err)
	storetest.Must(t, s.Migrate(t.Context()))
	storetest.Must(t, s.CheckSchema(t.Context()))
	var restored string
	storetest.Must(t, db.QueryRow("SELECT slack_user_display_name FROM backend_user_session WHERE id=71").Scan(&restored))
	if restored != name || !reflect.DeepEqual(deliveryRows(t, db, oldColumns), wantSession) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM backend_login_attempt ORDER BY id"), wantAttempts) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id"), wantJobs) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM schema_migrations WHERE version<=4 ORDER BY version"), wantHistory) {
		t.Fatal("display metadata upgrade changed stored data or previous migration history")
	}
	var columns int
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('backend_user_session') WHERE name='slack_user_display_name' AND type='TEXT' AND \"notnull\"=1 AND dflt_value=\"''\"").Scan(&columns))
	if columns != 1 {
		t.Fatal("display metadata column must be non-null TEXT with an empty default")
	}
	assertDeliveryCascades(t, db)
}
