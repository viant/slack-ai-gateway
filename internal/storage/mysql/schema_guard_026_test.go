package mysql

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestSchemaBaselineChecksUnversionedExistingTables(t *testing.T) {
	for _, layout := range []string{"conforming", "missing_required_column"} {
		t.Run(layout, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeSeedAccount(t, db)
			leafCascadeSeedMessages(t, db)
			authenticationUpgradeExec(t, db, "DELETE FROM schema_version")
			if layout == "missing_required_column" {
				authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job DROP COLUMN backend_observation_uncertain_since")
			}
			before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
			output, err := applyGatewayDefinition(t, cfg)
			if layout != "conforming" {
				if err == nil || !strings.Contains(string(output), "Incompatible gateway schema") {
					t.Fatalf("incompatible unversioned schema was accepted: err=%v output=%s", err, output)
				}
				var versions int
				storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM schema_version").Scan(&versions))
				if versions != 0 {
					t.Fatal("incompatible unversioned schema was assigned a version")
				}
			} else {
				if err != nil {
					t.Fatalf("conforming unversioned schema was rejected: %v %s", err, output)
				}
				authenticationUpgradeCurrent(t, db)
			}
			if leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
				t.Fatal("unversioned schema handling changed existing data or table definitions")
			}
		})
	}
}

func TestSchemaBaselineVersionOneDoesNotRepairMissingObjects(t *testing.T) {
	for _, object := range []string{"job_kind", "slack_name", "attempt_index"} {
		t.Run(object, func(t *testing.T) {
			db, cfg := authenticationUpgradeFixture(t)
			authenticationUpgradeSeed(t, db)
			authenticationUpgradeSeedAccount(t, db)
			switch object {
			case "job_kind":
				authenticationUpgradeExec(t, db, "ALTER TABLE gateway_job DROP COLUMN gateway_job_kind")
			case "slack_name":
				authenticationUpgradeExec(t, db, "ALTER TABLE backend_user_session DROP COLUMN slack_user_display_name")
			case "attempt_index":
				authenticationUpgradeExec(t, db, "CREATE INDEX fixture_session_fk ON backend_login_attempt(backend_user_session_id)", "DROP INDEX backend_login_attempt_session ON backend_login_attempt")
			}
			before := leafCascadeBusiness(t, db) + baselineSchemaSnapshot(t, db)
			output, err := applyGatewayDefinition(t, cfg)
			if err != nil {
				t.Fatalf("version-one baseline was not skipped: %v %s", err, output)
			}
			var version int
			storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT get_schema_version()").Scan(&version))
			if version != 2 || leafCascadeBusiness(t, db)+baselineSchemaSnapshot(t, db) != before {
				t.Fatal("reapplication silently repaired a damaged version-one schema")
			}
		})
	}
}

// The native client owns DELIMITER and routine processing, as in explicit
// provisioning. Tests use only databases created by the owned fixture helper.
func applyGatewayDefinition(t *testing.T, cfg *driver.Config) ([]byte, error) {
	t.Helper()
	definition, err := os.ReadFile("../../../script/mysql/schema_versioned.ddl")
	storetest.Must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	args := []string{"--binary-mode", "--user=" + cfg.User}
	if cfg.Net == "unix" {
		args = append(args, "--protocol=SOCKET", "--socket="+cfg.Addr)
	} else {
		host, port, err := net.SplitHostPort(cfg.Addr)
		storetest.Must(t, err)
		args = append(args, "--protocol=TCP", "--host="+host, "--port="+port)
	}
	cmd := exec.CommandContext(ctx, "mysql", args...)
	cmd.Env = append(os.Environ(), "MYSQL_PWD="+cfg.Passwd)
	cmd.Stdin = strings.NewReader(strings.ReplaceAll(string(definition), "`slack_ai_gateway`", "`"+cfg.DBName+"`"))
	return cmd.CombinedOutput()
}
