package slack

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	slackgo "github.com/slack-go/slack"
	"github.com/viant/agently-core/sdk"
	presentation "github.com/viant/agently-core/sdk/slack"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type reportDataset047 struct {
	id   string
	rows []map[string]any
}

// Fixtures are authored independently from the presenter. They contain only
// synthetic rows and use the public progressive report/data fence contract.
func reportContent047(t *testing.T, blocks []map[string]any, datasets ...reportDataset047) string {
	t.Helper()
	var out strings.Builder
	out.WriteString("Before the synthetic report.\n\n")
	declared := make([]map[string]any, len(datasets))
	for i, dataset := range datasets {
		declared[i] = map[string]any{"id": dataset.id}
	}
	fence := func(kind string, payload any) {
		raw, err := json.Marshal(payload)
		storetest.Must(t, err)
		fmt.Fprintf(&out, "```%s\n%s\n```\n", kind, raw)
	}
	fence("forge-report", map[string]any{"version": 1, "scope": "message", "id": "synthetic047", "sequence": 1, "mode": "start", "grammar": "report-document-v1", "title": "Synthetic report 047", "datasets": declared, "blocks": blocks})
	for i, dataset := range datasets {
		fence("forge-data", map[string]any{"version": 2, "scope": "message", "reportRef": "synthetic047", "id": dataset.id, "sequence": i + 2, "format": "json", "mode": "replace", "data": dataset.rows})
	}
	fence("forge-report", map[string]any{"version": 1, "scope": "message", "id": "synthetic047", "sequence": len(datasets) + 2, "mode": "commit"})
	out.WriteString("\nAfter the synthetic report.")
	return out.String()
}

func TestReportTextTableAndKPIThroughHTTPAndDurableSlack047(t *testing.T) {
	content := reportContent047(t, []map[string]any{
		{"id": "detail", "kind": "tableBlock", "title": "Ordered details", "datasetRef": "detailRows", "columns": []any{
			map[string]any{"key": "code", "label": "Code | key"},
			map[string]any{"key": "note", "label": "Note"},
			map[string]any{"key": "count", "label": "Count"},
			map[string]any{"key": "ready", "label": "Ready"},
			map[string]any{"key": "empty", "label": "Empty"},
		}},
		{"id": "total", "kind": "kpiBlock", "title": "Completion", "datasetRef": "metricRows", "valueField": "total", "valueLabel": "Completed items", "valueFormat": "number"},
		{"id": "empty", "kind": "kpiBlock", "title": "Empty metric", "datasetRef": "metricRows", "valueField": "empty", "valueLabel": "Empty metric"},
	}, reportDataset047{"detailRows", []map[string]any{
		{"empty": nil, "ready": true, "count": json.Number("9007199254740993"), "note": "north|south\r\nnext line", "code": "ROW-A"},
		{"ready": false, "count": 0, "note": "Plain note", "code": "ROW-B"},
	}}, reportDataset047{"metricRows", []map[string]any{{"total": 42, "empty": nil}}})
	parts := deliverReportText047(t, content)
	body := reportBody047(parts)
	for _, fragment := range []string{
		"#### Ordered details",
		"| Code \\| key | Note | Count | Ready | Empty |",
		"| ROW-A | north\\|south next line | 9007199254740993 | true | — |",
		"| ROW-B | Plain note | 0 | false | — |",
		"**Completed items:** 42",
		"**Empty metric:** —",
	} {
		if strings.Count(body, fragment) != 1 {
			t.Errorf("expected one complete fragment %q in:\n%s", fragment, body)
		}
	}
	if strings.Index(body, "ROW-A") >= strings.Index(body, "ROW-B") || strings.Index(body, "ROW-B") >= strings.Index(body, "Completed items") {
		t.Fatal("authored table, row or KPI order changed")
	}
	if strings.Count(body, "Empty metric") != 1 {
		t.Fatal("KPI repeated the title already used as its value label")
	}
	if strings.Contains(body, "could not be presented") || strings.Contains(body, "forge-") {
		t.Fatal("supported table/KPI introduced an omission notice or raw payload")
	}
}

func TestReportTextFaultyElementIsAtomicAndWarningAggregated047(t *testing.T) {
	content := reportContent047(t, []map[string]any{
		{"id": "goodBefore", "kind": "tableBlock", "title": "Retained table", "datasetRef": "goodRows", "columns": []any{map[string]any{"key": "name", "label": "Retained name"}}},
		{"id": "badMiddle", "kind": "tableBlock", "title": "OMITTED-TABLE-TITLE", "datasetRef": "badRows", "columns": []any{map[string]any{"key": "name", "label": "OMITTED-COLUMN"}, map[string]any{"key": "value", "label": "Value"}}},
		{"id": "goodAfter", "kind": "kpiBlock", "title": "Retained metric", "datasetRef": "metricRows", "valueField": "amount", "valueLabel": "Retained metric", "valueFormat": "number"},
		{"id": "chart", "kind": "chartBlock", "title": "OMITTED-CHART-TITLE", "datasetRef": "goodRows", "chartSpec": map[string]any{"type": "bar", "xField": "name", "yFields": []string{"value"}}},
	}, reportDataset047{"goodRows", []map[string]any{{"name": "RETAINED-ROW-1"}, {"name": "RETAINED-ROW-2"}}},
		reportDataset047{"badRows", []map[string]any{{"name": "OMITTED-FIRST-ROW", "value": 7}, {"name": "OMITTED-SECOND-ROW", "value": map[string]any{"nested": "OMITTED-NESTED-DATA"}}}},
		reportDataset047{"metricRows", []map[string]any{{"amount": 7.5}}})
	parts := deliverReportText047(t, content)
	body := reportBody047(parts)
	for _, fragment := range []string{"#### Retained table", "| RETAINED-ROW-1 |", "| RETAINED-ROW-2 |", "**Retained metric:** 7.5", "Before the synthetic report.", "After the synthetic report."} {
		if strings.Count(body, fragment) != 1 {
			t.Errorf("valid content lost or duplicated: %q", fragment)
		}
	}
	if strings.Contains(body, "OMITTED-") || strings.Contains(body, "forge-") {
		t.Fatalf("failed element leaked a title, header, partial row or raw payload:\n%s", body)
	}
	if strings.Count(body, "could not be presented in Slack.") != 1 {
		t.Fatalf("expected one aggregate limitation notice for failed table and unsupported chart:\n%s", body)
	}
	if strings.Index(body, "RETAINED-ROW-2") >= strings.Index(body, "**Retained metric:") {
		t.Fatal("failure changed the order of surviving elements")
	}
	if strings.Count(body, "Retained metric") != 1 {
		t.Fatal("KPI repeated the title already used as its value label")
	}
}

func TestReportTextLargeTableKeepsAllCellsAfterDurableSplitting047(t *testing.T) {
	const rowCount, columnCount = 250, 3
	rows := make([]map[string]any, rowCount)
	var columns []any
	for column := range columnCount {
		columns = append(columns, map[string]any{"key": fmt.Sprintf("c%d", column), "label": fmt.Sprintf("Column %d", column)})
	}
	for row := range rows {
		rows[row] = map[string]any{}
		for column := range columnCount {
			rows[row][fmt.Sprintf("c%d", column)] = fmt.Sprintf("CELL047-%03d-%d-ą🙂", row, column)
		}
	}
	content := reportContent047(t, []map[string]any{{"id": "large", "kind": "tableBlock", "title": "Large synthetic table", "datasetRef": "largeRows", "columns": columns}}, reportDataset047{"largeRows", rows})
	parts := deliverReportText047(t, content)
	if len(parts) < 4 {
		t.Fatalf("large table did not exercise multiple durable body parts: %d", len(parts))
	}
	body := reportBody047(parts)
	last := -1
	for row := range rowCount {
		for column := range columnCount {
			cell := fmt.Sprintf("CELL047-%03d-%d-ą🙂", row, column)
			at := strings.Index(body, cell)
			if strings.Count(body, cell) != 1 || at <= last {
				t.Fatalf("cell lost, duplicated or reordered: %s", cell)
			}
			last = at
		}
	}
	for i, part := range parts[1:] {
		if strings.Contains(part.Text, "CELL047-") && !strings.Contains(part.Text, "| Column 0 | Column 1 | Column 2 |") {
			t.Errorf("table chunk %d lacks its repeated complete header", i+1)
		}
	}
	if strings.Contains(body, "could not be presented") || strings.Contains(body, "shortened") {
		t.Fatal("lossless supported table was omitted or shortened")
	}
}

func reportBody047(parts []gateway.ReplyPart) string {
	var out strings.Builder
	for _, part := range parts[1:] {
		out.WriteString(part.Text)
	}
	return out.String()
}

// Real HTTP SDK, canonical turn selection, native presenter, durable outbox and
// native Slack SDK serialization run here. Only the HTTP peers are synthetic.
func deliverReportText047(t *testing.T, content string) []gateway.ReplyPart {
	t.Helper()
	native := sdk.NormalizeRenderedContent(content)
	if len(native.Diagnostics) != 0 || len(native.Reports) != 1 || native.Reports[0].Status != "committed" {
		diagnostics, err := json.Marshal(native.Diagnostics)
		storetest.Must(t, err)
		t.Fatalf("synthetic report was not assembled natively: diagnostics=%s reports=%+v", diagnostics, native.Reports)
	}
	ctx := context.Background()
	var runID atomic.Value
	var creates, queries atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /app/v1/conversations":
			creates.Add(1)
			fmt.Fprint(w, `{"Id":"example"}`)
		case "GET /app/v1/conversations/example":
			fmt.Fprint(w, `{"id":"example","aguiThreadId":"wire047"}`)
		case "POST /app/v1/ag-ui/run":
			var input struct {
				RunID string `json:"runId"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			runID.Store(input.RunID)
			queries.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"type\":\"RUN_STARTED\",\"threadId\":\"wire047\",\"runId\":%q,\"protocolVersion\":\"1.0\",\"metadata\":{\"agently\":{\"identityVersion\":\"1\",\"nativeTurnId\":%q}}}\n\n", input.RunID, "native-"+input.RunID)
		case "GET /app/v1/conversations/example/transcript":
			id, _ := runID.Load().(string)
			state := presentationCanonicalState("native-"+id, content, "Independent public findings 047.", true)
			if err := json.NewEncoder(w).Encode(sdk.ConversationStateResponse{Conversation: state}); err != nil {
				t.Error(err)
			}
		default:
			t.Errorf("unexpected backend request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer backend.Close()
	factory, err := agently.NewFactory(backend.URL+"/app", backend.Client(), presentationCredentials{})
	storetest.Must(t, err)
	path := filepath.Join(t.TempDir(), "report047.sqlite")
	root, err := sqlite.Open(ctx, path, true)
	storetest.Must(t, err)
	defer func() { storetest.Must(t, root.Close()) }()
	storetest.Must(t, root.Migrate(ctx))
	identity := storetest.DefaultIntegration()
	identity.BackendURL, identity.BackendAgentID = backend.URL+"/app", "example"
	registered, err := root.ReconcileIntegrations(ctx, []storage.Integration{identity})
	storetest.Must(t, err)
	scoped := root.Scope(registered[0].ID)
	message := storetest.Message("report047", "1.000047", "example-user")
	_, err = (gateway.Intake{Store: scoped, Route: testRoute}).Accept(ctx, message)
	storetest.Must(t, err)
	policy := storetest.Policy("A", "T", "shared", "C")
	worker := gateway.Worker{Store: scoped, Clients: factory, Policy: policy, AgentID: "example", ResponseMode: presentation.ResponseReportText, Timing: gateway.QueryTiming{Timeout: time.Second}}
	worked, err := worker.Step(ctx)
	storetest.Must(t, err)
	if !worked {
		t.Fatal("report query was not processed")
	}
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	storetest.Must(t, err)
	var canonical string
	storetest.Must(t, db.QueryRowContext(ctx, "SELECT gateway_execution_result_text FROM gateway_job WHERE slack_event_id=?", message.EventID).Scan(&canonical))
	rows, err := db.QueryContext(ctx, "SELECT slack_message_text,slack_message_format FROM slack_outgoing_message ORDER BY slack_message_index")
	storetest.Must(t, err)
	var persisted []gateway.ReplyPart
	for rows.Next() {
		var part gateway.ReplyPart
		storetest.Must(t, rows.Scan(&part.Text, &part.Format))
		persisted = append(persisted, part)
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	storetest.Must(t, db.Close())
	if canonical != content {
		t.Fatal("presentation changed the canonical final")
	}
	link := "[View full response](" + backend.URL + "/app/conversation/example)"
	if len(persisted) < 2 || persisted[0] != (gateway.ReplyPart{Text: link, Format: gateway.ReplyMarkdown}) {
		t.Fatal("conversation link was not persisted separately before the report")
	}
	storetest.Must(t, root.Close())
	root, err = sqlite.Open(ctx, path, false)
	storetest.Must(t, err)
	storetest.Must(t, root.CheckSchema(ctx))
	storetest.Must(t, root.Recover(ctx))
	scoped = root.Scope(registered[0].ID)
	var mu sync.Mutex
	var sent []gateway.ReplyPart
	slackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/chat.postMessage" {
			t.Errorf("unexpected Slack request %s %s", r.Method, r.URL.Path)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if r.Form.Get("channel") != "C" || r.Form.Get("thread_ts") != message.RootTS || r.Form.Get("mrkdwn") != "false" || r.Form.Get("parse") != "none" {
			t.Error("native Slack destination or parsing settings changed")
		}
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil || len(blocks) != 1 || blocks[0].Type != "markdown" {
			t.Errorf("expected one native Markdown block: %v", err)
			fmt.Fprint(w, `{"ok":false,"error":"invalid_blocks"}`)
			return
		}
		mu.Lock()
		sent = append(sent, gateway.ReplyPart{Text: blocks[0].Text, Format: gateway.ReplyMarkdown})
		count := len(sent)
		mu.Unlock()
		fmt.Fprintf(w, `{"ok":true,"channel":"C","ts":"2.%06d"}`, count)
	}))
	defer slackServer.Close()
	sender := &Sender{api: slackgo.New("xoxb-synthetic047", slackgo.OptionAPIURL(slackServer.URL+"/"), slackgo.OptionHTTPClient(slackServer.Client())), route: testRoute}
	delivery := gateway.DeliveryWorker{Store: scoped, Sender: sender, Policy: policy}
	for range persisted {
		worked, err := delivery.Step(ctx)
		storetest.Must(t, err)
		if !worked {
			t.Fatal("durable report part was not delivered after restart")
		}
	}
	if worked, err := delivery.Step(ctx); worked || err != nil {
		t.Fatal("unexpected extra report delivery")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sent) != len(persisted) {
		t.Fatalf("sent %d of %d report parts", len(sent), len(persisted))
	}
	for i, part := range sent {
		if part != persisted[i] {
			t.Fatalf("native Slack serialization changed durable report part %d", i)
		}
	}
	body := reportBody047(sent)
	if strings.Count(body, "Independent public findings 047.") != 1 || strings.Contains(body, link) || strings.Contains(body, "EXECUTION_ONLY") || strings.Contains(body, "INTERNAL_ONLY") || strings.Contains(body, "TOOL_ONLY") || strings.Contains(body, "WRONG TURN") {
		t.Fatal("public message selection or separate-link contract changed")
	}
	if creates.Load() != 1 || queries.Load() != 1 {
		t.Fatal("presentation or delivery replayed the backend query")
	}
	return sent
}
