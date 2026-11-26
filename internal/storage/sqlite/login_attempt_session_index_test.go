package sqlite

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestLoginAttemptSessionIndexSchemaCheck(t *testing.T) {
	for _, layout := range []string{"missing", "misordered"} {
		t.Run(layout, func(t *testing.T) {
			s, err := Open(t.Context(), filepath.Join(t.TempDir(), "index.sqlite"), true)
			storetest.Must(t, err)
			defer s.Close()
			storetest.Must(t, s.Migrate(t.Context()))
			db := fixtureDB(t, s)
			_, err = db.Exec("DROP INDEX backend_login_attempt_session")
			storetest.Must(t, err)
			if layout == "misordered" {
				_, err = db.Exec("CREATE INDEX backend_login_attempt_session ON backend_login_attempt(session_revision,backend_user_session_id,id)")
				storetest.Must(t, err)
			}
			if err = s.CheckSchema(t.Context()); err == nil || !strings.Contains(err.Error(), "index") {
				t.Fatalf("invalid session access path was accepted: %v", err)
			}
			if layout == "misordered" {
				_, err = db.Exec("DROP INDEX backend_login_attempt_session")
				storetest.Must(t, err)
			}
			_, err = db.Exec("CREATE INDEX backend_login_attempt_session ON backend_login_attempt(backend_user_session_id,session_revision,id)")
			storetest.Must(t, err)
			storetest.Must(t, s.CheckSchema(t.Context()))
			var jobIndex int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='backend_login_attempt_job'").Scan(&jobIndex))
			if jobIndex != 1 {
				t.Fatal("session access path replaced the existing job FK index")
			}
		})
	}
}
