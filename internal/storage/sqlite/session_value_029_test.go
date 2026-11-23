package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSessionValue029RenamePreservesRowsAndMigrationHistory(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "session-value.sqlite")
	db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
	storetest.Must(t, err)
	defer db.Close()
	list, err := migrationList()
	storetest.Must(t, err)
	for _, m := range list[:3] {
		_, err = db.Exec(m.sql)
		storetest.Must(t, err)
		_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01 00:00:00.123')", m.version, m.checksum)
		storetest.Must(t, err)
	}
	_, err = db.Exec(deliveryLeafSeed)
	storetest.Must(t, err)
	_, err = db.Exec(`INSERT INTO backend_user_session(id,integration_id,slack_user_id,backend_principal_id,session_ciphertext,session_state,session_revision,created_at,updated_at)
 VALUES(71,7,'alice','principal','v1:opaque/native-session-🙂','ready',7,'2026-01-01 00:00:00.123','2026-01-01 00:01:00.456');
 INSERT INTO backend_login_attempt(id,backend_user_session_id,job_id,session_revision,login_ticket_hash,login_state,expires_at,created_at,updated_at)
 VALUES(81,71,42,7,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','pending','2026-12-19 12:00:00.123','2026-01-01 00:00:00.123','2026-01-01 00:01:00.456')`)
	storetest.Must(t, err)
	session := "SELECT id,integration_id,slack_user_id,backend_principal_id,session_ciphertext,session_state,session_revision,created_at,updated_at FROM backend_user_session ORDER BY id"
	wantSession := deliveryRows(t, db, session)
	wantAttempts := deliveryRows(t, db, "SELECT * FROM backend_login_attempt ORDER BY id")
	wantHistory := deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version")
	wantJobs := deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id")

	s, err := Open(ctx, path, false)
	storetest.Must(t, err)
	defer s.Close()
	if err = s.CheckSchema(ctx); err == nil {
		t.Fatal("old session column accepted without explicit migration")
	}
	for range 2 {
		storetest.Must(t, s.Migrate(ctx))
		gotSession := deliveryRows(t, db, "SELECT id,integration_id,slack_user_id,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at FROM backend_user_session ORDER BY id")
		if !reflect.DeepEqual(gotSession, wantSession) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM backend_login_attempt ORDER BY id"), wantAttempts) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id"), wantJobs) {
			t.Fatal("session column rename changed stored values, states, attempts or jobs")
		}
		if !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM schema_migrations WHERE version<=3 ORDER BY version"), wantHistory) {
			t.Fatal("session column rename changed previous migration history")
		}
		var current, obsolete int
		storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('backend_user_session') WHERE name='session_value' AND type='TEXT'").Scan(&current))
		storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('backend_user_session') WHERE name='session_ciphertext'").Scan(&obsolete))
		if current != 1 || obsolete != 0 {
			t.Fatal("session value column shape is not current")
		}
		assertDeliveryCascades(t, db)
	}
}
