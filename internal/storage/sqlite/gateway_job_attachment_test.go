package sqlite

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestBaselineAttachmentMetadataSurvivesReapplyAndReopen(t *testing.T) {
	path := baselineDeliveryFixture(t)
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	db := fixtureDB(t, s)
	_, err = db.Exec(`INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,created_at,updated_at)
 VALUES(42,0,'F0','kot Żółć 🙂.jpeg','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123'),
       (42,1,'F1','report.xlsx','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123'),
       (43,0,'F0','kot Żółć 🙂.jpeg','2026-01-01 00:00:00.123','2026-01-01 00:00:00.123')`)
	storetest.Must(t, err)
	var state, mimeType, reason string
	var size sql.NullInt64
	var fileID, fileURI sql.NullString
	storetest.Must(t, db.QueryRow(`SELECT upload_state,mime_type,upload_reason,size_bytes,backend_file_id,backend_file_uri
 FROM gateway_job_attachment WHERE job_id=42 AND attachment_index=0`).Scan(&state, &mimeType, &reason, &size, &fileID, &fileURI))
	if state != "pending" || mimeType != "" || reason != "" || size.Valid || fileID.Valid || fileURI.Valid {
		t.Fatalf("unexpected attachment defaults: state=%s mime=%s reason=%s size=%v id=%v uri=%v", state, mimeType, reason, size, fileID, fileURI)
	}
	for _, state := range []string{"uploading", "uploaded", "failed", "uncertain", "pending"} {
		_, err = db.Exec("UPDATE gateway_job_attachment SET upload_state=? WHERE job_id=42 AND attachment_index=0", state)
		storetest.Must(t, err)
	}
	_, err = db.Exec(`UPDATE gateway_job_attachment SET mime_type='image/jpeg',size_bytes=?,upload_state='uploaded',upload_reason='',backend_file_id='backend-file-1',backend_file_uri='backend-file://1',updated_at='2026-01-01 00:01:00.456'
 WHERE job_id=42 AND attachment_index=0`, int64(1)<<40)
	storetest.Must(t, err)
	want := deliveryRows(t, db, "SELECT * FROM gateway_job_attachment ORDER BY job_id,attachment_index")
	wantJobs := deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id")
	wantHistory := deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version")
	for range 2 {
		storetest.Must(t, s.Migrate(t.Context()))
		if got := deliveryRows(t, db, "SELECT * FROM gateway_job_attachment ORDER BY job_id,attachment_index"); !reflect.DeepEqual(got, want) {
			t.Fatalf("reapplication changed attachment metadata: got %v want %v", got, want)
		}
	}
	storetest.Must(t, s.Close())
	s, err = Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	storetest.Must(t, s.CheckSchema(t.Context()))
	db = fixtureDB(t, s)
	if got := deliveryRows(t, db, "SELECT * FROM gateway_job_attachment ORDER BY job_id,attachment_index"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restart changed attachment metadata: got %v want %v", got, want)
	}
	if !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM gateway_job ORDER BY id"), wantJobs) || !reflect.DeepEqual(deliveryRows(t, db, "SELECT * FROM schema_migrations ORDER BY version"), wantHistory) {
		t.Fatal("attachment persistence changed jobs or baseline history")
	}
	_, err = db.Exec("DELETE FROM gateway_job WHERE id=42")
	storetest.Must(t, err)
	if got := deliveryRows(t, db, "SELECT job_id,attachment_index,slack_file_id FROM gateway_job_attachment ORDER BY id"); !reflect.DeepEqual(got, []string{"[43 0 F0]"}) {
		t.Fatalf("job deletion crossed attachment ownership boundary: %v", got)
	}
	assertDeliveryCascades(t, db)
}

func TestBaselineAttachmentConstraints(t *testing.T) {
	path := baselineDeliveryFixture(t)
	s, err := Open(t.Context(), path, false)
	storetest.Must(t, err)
	defer s.Close()
	db := fixtureDB(t, s)
	_, err = db.Exec(`INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,created_at,updated_at)
 VALUES(42,0,'F0','cat.jpeg','2026-01-01','2026-01-01')`)
	storetest.Must(t, err)
	for _, tc := range []struct {
		name, values string
	}{
		{"duplicate_position", "42,0,'F1','cat.jpeg',NULL,'pending'"},
		{"duplicate_file", "42,1,'F0','cat.jpeg',NULL,'pending'"},
		{"missing_job", "99,0,'F1','cat.jpeg',NULL,'pending'"},
		{"negative_position", "42,-1,'F1','cat.jpeg',NULL,'pending'"},
		{"negative_size", "42,1,'F1','cat.jpeg',-1,'pending'"},
		{"unknown_state", "42,1,'F1','cat.jpeg',NULL,'complete'"},
		{"missing_file_id", "42,1,NULL,'cat.jpeg',NULL,'pending'"},
		{"missing_name", "42,1,'F1',NULL,NULL,'pending'"},
		{"missing_state", "42,1,'F1','cat.jpeg',NULL,NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.Exec("INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,size_bytes,upload_state,created_at,updated_at) VALUES(" + tc.values + ",'2026-01-01','2026-01-01')")
			if err == nil {
				t.Fatal("invalid attachment metadata accepted")
			}
		})
	}
	var count int
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_job_attachment").Scan(&count))
	if count != 1 {
		t.Fatal("constraint failure changed persisted attachments")
	}
	_, err = db.Exec(`INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,size_bytes,created_at,updated_at)
 VALUES(42,1,'F1','empty.txt',0,'2026-01-01','2026-01-01')`)
	storetest.Must(t, err)
}

func TestAttachmentSchemaCheck(t *testing.T) {
	for _, tc := range []struct {
		name, mutation string
	}{
		{"missing_table", "DROP TABLE gateway_job_attachment"},
		{"missing_column", "ALTER TABLE gateway_job_attachment DROP COLUMN backend_file_uri"},
		{"missing_index", "DROP INDEX gateway_job_attachment_job_position"},
		{"misordered_index", "DROP INDEX gateway_job_attachment_job_position; CREATE UNIQUE INDEX gateway_job_attachment_job_position ON gateway_job_attachment(attachment_index,job_id)"},
		{"nonunique_index", "DROP INDEX gateway_job_attachment_job_file; CREATE INDEX gateway_job_attachment_job_file ON gateway_job_attachment(job_id,slack_file_id)"},
		{"partial_index", "DROP INDEX gateway_job_attachment_job_file; CREATE UNIQUE INDEX gateway_job_attachment_job_file ON gateway_job_attachment(job_id,slack_file_id) WHERE upload_state='pending'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := baselineDeliveryFixture(t)
			s, err := Open(t.Context(), path, false)
			storetest.Must(t, err)
			defer s.Close()
			db := fixtureDB(t, s)
			_, err = db.Exec(tc.mutation)
			storetest.Must(t, err)
			if err = s.CheckSchema(t.Context()); err == nil {
				t.Fatal("incompatible attachment schema accepted")
			}
		})
	}
}

func TestBaselineRequiresOwnedRowCascades(t *testing.T) {
	for _, table := range []string{"gateway_job_attachment", "gateway_elicitation", "slack_outgoing_message", "slack_delivery_resolution", "slack_delivery_attempt"} {
		t.Run(table, func(t *testing.T) {
			list, err := migrationList()
			storetest.Must(t, err)
			schema := ""
			for _, migration := range list {
				schema += migration.sql + "\n"
			}
			definitionTable := table
			if strings.HasPrefix(table, "slack_") {
				definitionTable += "_005"
			}
			start := strings.Index(schema, "CREATE TABLE "+definitionTable+" (")
			if start < 0 {
				t.Fatalf("missing definition for %s", definitionTable)
			}
			end := start + strings.Index(schema[start:], ");")
			definition := strings.Replace(schema[start:end], " ON DELETE CASCADE", "", 1)
			if definition == schema[start:end] {
				t.Fatal("missing cascade test fixture")
			}
			path := filepath.Join(t.TempDir(), "missing-cascade.sqlite")
			db, err := sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)")
			storetest.Must(t, err)
			defer db.Close()
			_, err = db.Exec(schema[:start] + definition + schema[end:])
			storetest.Must(t, err)
			for _, migration := range list {
				_, err = db.Exec("INSERT INTO schema_migrations(version,checksum,applied_at) VALUES(?,?,'2026-01-01')", migration.version, migration.checksum)
				storetest.Must(t, err)
			}
			s, err := Open(t.Context(), path, false)
			storetest.Must(t, err)
			defer s.Close()
			if err = s.CheckSchema(t.Context()); err == nil || !strings.Contains(err.Error(), "relationship") {
				t.Fatalf("missing cascade accepted: %v", err)
			}
		})
	}
}
