package sqlite

import (
	"context"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	requestprovider "github.com/viant/bindly/provider/request"
	"github.com/viant/datly/bootstrap/connector"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/standalone"
	"github.com/viant/datly/standalone/config"
	attempts "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/read"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestAuthentication031LatestAttemptUsesSessionIndex(t *testing.T) {
	ctx := context.Background()
	s := fixture(t).Store.(*scopedFixture)
	db := fixtureDB(t, s)
	var columns string
	storetest.Must(t, db.QueryRowContext(ctx, "SELECT GROUP_CONCAT(name, ',') FROM (SELECT name FROM pragma_index_info(?) ORDER BY seqno)", "backend_login_attempt_session").Scan(&columns))
	if columns != "backend_user_session_id,session_revision,id" {
		t.Fatalf("authentication session index columns=%s", columns)
	}
	server, err := standalone.New(ctx, standalone.Options{
		RequireLinked: true,
		Holders:       []any{&attempts.ReaderComponent{}},
		Config: &config.Config{
			BaseDir: t.TempDir(), Connector: "slack",
			Connectors:  []connector.Config{{Name: "slack", Driver: "sqlite", DSN: s.owner.dsn, MaxOpenConns: 1, MaxIdleConns: 1}},
			GoBootstrap: &config.Packages{LinkedOnly: true, Packages: []string{reflect.TypeFor[attempts.ReaderComponent]().PkgPath()}},
		},
	})
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, server.Shutdown(context.Background())) })
	storetest.Must(t, server.Reload(ctx, 1))
	// Selector-aware preparation uses fresh native request binding, exactly as
	// the pinned runtime's selector-companion preparation tests require.
	request, err := requestprovider.New(httptest.NewRequest("GET", fmt.Sprintf("/internal/gateway/auth/attempts?IntegrationID=%d&SessionID=7&SessionRevision=0&limit=1", s.id), nil))
	storetest.Must(t, err)
	defer request.Close()
	value, err := server.InvokeComponent(ctx, dexec.ComponentRequest{
		Target: dexec.ComponentTarget{
			Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[attempts.ReaderComponent]().PkgPath(), Name: "reader"},
			Route:     spec.RouteRef{Method: "GET", Path: "/internal/gateway/auth/attempts"},
		},
		Providers: request.Providers(), PrepareQuery: true,
	})
	storetest.Must(t, err)
	query, ok := value.(*dexec.PreparedQuery)
	if !ok || query == nil || query.SQL == "" || len(query.Args) == 0 {
		t.Fatalf("native reader did not prepare a bound query: %T", value)
	}
	rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query.SQL, query.Args...)
	storetest.Must(t, err)
	defer rows.Close()
	indexed := false
	for rows.Next() {
		var id, parent, unused int
		var detail string
		storetest.Must(t, rows.Scan(&id, &parent, &unused, &detail))
		t.Log(detail)
		if strings.Contains(detail, "SEARCH r USING INDEX backend_login_attempt_session") && strings.Contains(detail, "backend_user_session_id=?") && strings.Contains(detail, "session_revision=?") {
			indexed = true
		}
		if strings.Contains(strings.ToUpper(detail), "TEMP B-TREE") {
			t.Fatal("latest authentication attempt required an avoidable sort")
		}
	}
	storetest.Must(t, rows.Err())
	if !indexed {
		t.Fatal("latest authentication attempt did not use its user-session revision index")
	}
}
