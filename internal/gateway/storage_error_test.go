package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	mysql "github.com/go-sql-driver/mysql"
)

func TestStorageDiagnosticsPreserveClassificationWithoutSecretOutput(t *testing.T) {
	private := errors.New("SQL and private prompt and password")
	issue := &StorageError{Operation: "enqueue", IntegrationID: 4, TransactionState: "rolled_back", MySQLCode: 1213, SQLState: "40001", CompletionObserved: true, Attempts: 2, Cause: private}
	if !errors.Is(issue, private) {
		t.Fatal("native error chain lost")
	}
	var output bytes.Buffer
	LogStorageError(slog.New(slog.NewTextHandler(&output, nil)), issue)
	encoded, err := json.Marshal(issue)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{issue.Error(), output.String(), string(encoded)} {
		if strings.Contains(text, "password") || strings.Contains(text, "private prompt") {
			t.Fatalf("private diagnostic leaked: %s", text)
		}
	}
	if !strings.Contains(output.String(), "mysql_code=1213") || !strings.Contains(output.String(), "transaction_state=rolled_back") || !strings.Contains(output.String(), "attempts=2") {
		t.Fatal("safe native diagnostic missing")
	}
}

func TestStorageDiagnosticsExplainSchemaFailuresWithoutNativeText(t *testing.T) {
	for _, tc := range []struct {
		code  uint16
		state [5]byte
		want  string
	}{
		{1054, [5]byte{'4', '2', 'S', '2', '2'}, "database column is missing"},
		{1146, [5]byte{'4', '2', 'S', '0', '2'}, "database table is missing"},
	} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			native := &mysql.MySQLError{Number: tc.code, SQLState: tc.state, Message: "SYNTHETIC_PRIVATE_COLUMN_OR_VALUE password=SYNTHETIC_PASSWORD"}
			issue := &StorageError{Operation: "reconcile_integrations", MySQLCode: tc.code, SQLState: string(tc.state[:]), Cause: fmt.Errorf("SELECT SYNTHETIC_SQL: %w", native)}
			wrapped := fmt.Errorf("startup: %w", issue)
			var actual *mysql.MySQLError
			if !errors.As(wrapped, &actual) || actual != native || !errors.Is(wrapped, native) {
				t.Fatal("native error chain changed")
			}
			var output bytes.Buffer
			LogStorageError(slog.New(slog.NewJSONHandler(&output, nil)), wrapped)
			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record["msg"] != "storage_operation_failed" || record["operation"] != issue.Operation || record["mysql_code"] != float64(tc.code) || record["hint"] != storageSchemaHint(tc.code) {
				t.Fatal("safe schema diagnostic missing")
			}
			encoded, err := json.Marshal(issue)
			if err != nil {
				t.Fatal(err)
			}
			for _, text := range []string{wrapped.Error(), output.String(), string(encoded)} {
				if strings.Contains(text, "SYNTHETIC_") {
					t.Fatal("native SQL, column or values leaked")
				}
			}
			for _, want := range []string{issue.Operation, fmt.Sprint(tc.code), tc.want, "script/mysql/schema_versioned.ddl"} {
				if !strings.Contains(issue.Error(), want) {
					t.Fatalf("CLI schema diagnostic omitted %q", want)
				}
			}
		})
	}
}

func TestStorageDiagnosticsKeepOtherErrorsGeneric(t *testing.T) {
	for _, code := range []uint16{0, 1045, 1062, 1213, 65535} {
		issue := &StorageError{Operation: "enqueue", MySQLCode: code, Cause: &mysql.MySQLError{Number: code, Message: "SYNTHETIC_PRIVATE_VALUE"}}
		if issue.Error() != "gateway storage operation failed" {
			t.Fatalf("generic error changed for MySQL %d", code)
		}
		var output bytes.Buffer
		LogStorageError(slog.New(slog.NewJSONHandler(&output, nil)), issue)
		var record map[string]any
		if err := json.Unmarshal(output.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if _, exists := record["hint"]; exists || strings.Contains(output.String(), "SYNTHETIC_") {
			t.Fatalf("unexpected diagnostic text for MySQL %d", code)
		}
	}
}
