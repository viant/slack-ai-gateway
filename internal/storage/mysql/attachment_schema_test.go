package mysql

import (
	"database/sql"
	"errors"
	"testing"

	driver "github.com/go-sql-driver/mysql"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func attachmentPriorSchemaSnapshot(t *testing.T, db *sql.DB) string {
	t.Helper()
	return authenticationUpgradeDigest(t, db,
		"SHOW CREATE TABLE integration", "SHOW CREATE TABLE conversation_binding", "SHOW CREATE TABLE gateway_job",
		"SHOW CREATE TABLE slack_outgoing_message", "SHOW CREATE TABLE slack_delivery_resolution",
		"SHOW CREATE TABLE slack_agent_session_publication", "SHOW CREATE TABLE backend_user_session", "SHOW CREATE TABLE backend_login_attempt")
}

func attachmentInsert(t *testing.T, db *sql.DB, job, position int, file string) error {
	t.Helper()
	_, err := db.ExecContext(t.Context(), `INSERT INTO gateway_job_attachment
(job_id,attachment_index,slack_file_id,file_name,created_at,updated_at)
VALUES(?,?,?,'Raport 🙂.pdf','2026-12-08 12:00:00.123','2026-12-08 12:01:00.456')`, job, position, file)
	return err
}

func TestAttachmentSchemaUpgradePreservesVersionTwoData(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	authenticationUpgradeSeedAccount(t, db)
	leafCascadeSeedMessages(t, db)
	// Model an existing, populated version-two database in the owned fixture.
	authenticationUpgradeExec(t, db, "DROP TABLE gateway_job_attachment", "CALL set_schema_version(2)")
	before := leafCascadeBusiness(t, db) + attachmentPriorSchemaSnapshot(t, db)
	if output, err := applyGatewayDefinition(t, cfg); err != nil {
		t.Fatalf("attachment upgrade failed: %v %s", err, output)
	}
	authenticationUpgradeCurrent(t, db)
	if leafCascadeBusiness(t, db)+attachmentPriorSchemaSnapshot(t, db) != before {
		t.Fatal("attachment upgrade changed existing rows or table definitions")
	}
	var count int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job_attachment").Scan(&count))
	if count != 0 {
		t.Fatal("attachment upgrade backfilled historical prompts")
	}
}

func TestAttachmentSchemaDefaultsConstraintsAndOwnedCascade(t *testing.T) {
	db, _ := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	storetest.Must(t, attachmentInsert(t, db, 501, 0, "F-one"))
	storetest.Must(t, attachmentInsert(t, db, 501, 1, "F-two"))
	storetest.Must(t, attachmentInsert(t, db, 502, 0, "F-one"))
	var name, mime, state, reason string
	var emptySize, emptyID, emptyURI bool
	storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT file_name,mime_type,upload_state,upload_reason,
size_bytes IS NULL,backend_file_id IS NULL,backend_file_uri IS NULL
FROM gateway_job_attachment WHERE job_id=501 AND attachment_index=0`).Scan(&name, &mime, &state, &reason, &emptySize, &emptyID, &emptyURI))
	if name != "Raport 🙂.pdf" || mime != "" || state != "pending" || reason != "" || !emptySize || !emptyID || !emptyURI {
		t.Fatal("attachment defaults, nullable values or Unicode filename changed")
	}
	for _, tc := range []struct {
		name          string
		job, position int
		file          string
		code          uint16
	}{
		{"duplicate_position", 501, 0, "F-three", 1062},
		{"duplicate_file", 501, 2, "F-one", 1062},
		{"orphan", 999999, 0, "F-orphan", 1452},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := attachmentInsert(t, db, tc.job, tc.position, tc.file)
			var native *driver.MySQLError
			if !errors.As(err, &native) || native.Number != tc.code {
				t.Fatalf("attachment constraint was not enforced: %v", err)
			}
		})
	}
	authenticationUpgradeExec(t, db, "DELETE FROM gateway_job WHERE id=501")
	var removed, kept int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=501").Scan(&removed))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=502").Scan(&kept))
	if removed != 0 || kept != 1 {
		t.Fatal("attachment cascade did not preserve the unrelated job")
	}
}

func TestAttachmentSchemaReapplicationPreservesUploadedReferences(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeSeed(t, db)
	storetest.Must(t, attachmentInsert(t, db, 501, 0, "F-ready"))
	authenticationUpgradeExec(t, db, `UPDATE gateway_job_attachment SET mime_type='application/pdf',size_bytes=2048,
upload_state='uploaded',backend_file_id='native-file',backend_file_uri='agently://file/native-file' WHERE job_id=501`)
	before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db) + authenticationUpgradeDigest(t, db, "SELECT * FROM gateway_job_attachment ORDER BY id")
	// Also cover retry after table creation succeeded but version commit did not.
	for _, version := range []int{2, 3, 3} {
		if version == 2 {
			authenticationUpgradeExec(t, db, "CALL set_schema_version(2)")
		}
		if output, err := applyGatewayDefinition(t, cfg); err != nil {
			t.Fatalf("attachment reapplication failed: %v %s", err, output)
		}
		authenticationUpgradeCurrent(t, db)
		if leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db)+authenticationUpgradeDigest(t, db, "SELECT * FROM gateway_job_attachment ORDER BY id") != before {
			t.Fatal("attachment reapplication changed rows, references or physical definitions")
		}
	}
}

func TestAttachmentSchemaRejectsIncompatiblePartialUpgrade(t *testing.T) {
	for _, tc := range []struct {
		name, statement, message string
	}{
		{"file_id_capacity", "ALTER TABLE gateway_job_attachment MODIFY slack_file_id VARCHAR(64) NOT NULL", "columns"},
		{"file_name_nullable", "ALTER TABLE gateway_job_attachment MODIFY file_name TEXT NULL", "columns"},
		{"upload_default", "ALTER TABLE gateway_job_attachment ALTER upload_state SET DEFAULT 'uploaded'", "columns"},
		{"timestamp_precision", "ALTER TABLE gateway_job_attachment MODIFY updated_at DATETIME NOT NULL", "columns"},
		{"timestamp_auto_update", "ALTER TABLE gateway_job_attachment MODIFY updated_at DATETIME(3) NOT NULL ON UPDATE CURRENT_TIMESTAMP(3)", "columns"},
		{"file_id_collation", "ALTER TABLE gateway_job_attachment MODIFY slack_file_id VARCHAR(255) COLLATE utf8mb4_0900_ai_ci NOT NULL", "columns"},
		{"file_index_not_unique", "ALTER TABLE gateway_job_attachment DROP INDEX gateway_job_attachment_job_file, ADD INDEX gateway_job_attachment_job_file(job_id,slack_file_id)", "indexes"},
		{"position_index_order", "ALTER TABLE gateway_job_attachment DROP INDEX gateway_job_attachment_job_position, ADD UNIQUE KEY gateway_job_attachment_job_position(attachment_index,job_id)", "indexes"},
		{"missing_cascade", "ALTER TABLE gateway_job_attachment DROP FOREIGN KEY gateway_job_attachment_ibfk_1, ADD FOREIGN KEY(job_id) REFERENCES gateway_job(id)", "foreign key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeExec(t, db, tc.statement, "CALL set_schema_version(2)")
			assertBaselineDefinitionRejected(t, db, cfg, "Incompatible gateway attachment "+tc.message)
		})
	}
}

func TestAttachmentSchemaCurrentVersionDoesNotRepairDrift(t *testing.T) {
	db, cfg := authenticationUpgradeFixture(t)
	authenticationUpgradeExec(t, db, "DROP TABLE gateway_job_attachment")
	before := baselineSchemaSnapshot(t, db)
	if output, err := applyGatewayDefinition(t, cfg); err != nil {
		t.Fatalf("current-version reapplication failed: %v %s", err, output)
	}
	var version, tables int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment'").Scan(&tables))
	if version != 4 || tables != 0 || baselineSchemaSnapshot(t, db) != before {
		t.Fatal("current-version reapplication silently repaired schema drift")
	}
}
