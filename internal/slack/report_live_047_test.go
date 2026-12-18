package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	presentation "github.com/viant/agently-core/sdk/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

const livePostCap047 = 32

type liveReceipt047 struct {
	OK                          bool `json:"ok"`
	Error, Warning, Channel, TS string
	Metadata                    struct {
		Warnings []string `json:"warnings"`
	} `json:"response_metadata"`
	Message struct {
		Thread string           `json:"thread_ts"`
		Blocks []map[string]any `json:"blocks"`
	} `json:"message"`
}

func acceptedLiveCall047(call liveCall044) (liveReceipt047, bool) {
	var receipt liveReceipt047
	err := json.Unmarshal(call.body, &receipt)
	ok := err == nil && call.HTTPStatus == http.StatusOK && !call.Truncated && call.ReadError == "" && call.TransportError == "" &&
		receipt.OK && receipt.Error == "" && receipt.Warning == "" && len(receipt.Metadata.Warnings) == 0 && receipt.Channel == liveDM044 && receipt.TS != ""
	if call.Thread != "" && receipt.Message.Thread != call.Thread {
		ok = false
	}
	return receipt, ok
}

// Test-only publication cap and stop gate. The existing observer owns request
// filtering, pacing and credential-free recordings; the native SDK owns HTTP.
type liveClient047 struct {
	recorder *liveRecorder044
	mu       sync.Mutex
	posts    int
	stopped  bool
}

func (c *liveClient047) Do(request *http.Request) (*http.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.posts >= livePostCap047 {
		return nil, errors.New("live047 publication cap or stop gate reached")
	}
	c.posts++
	before := len(c.recorder.snapshot())
	response, err := c.recorder.Do(request)
	calls := c.recorder.snapshot()
	if err != nil || len(calls) != before+1 {
		c.stopped = true
	} else if _, ok := acceptedLiveCall047(calls[len(calls)-1]); !ok {
		c.stopped = true // Also prevents a native retry after a warning/uncertain reply.
	}
	return response, err
}

// Opt-in publication to the same explicitly approved development DM as 044/046.
// No Agently request, LLM call, configured gateway DB or private report is used.
func TestLiveReportText047(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_LIVE_047") != "1" {
		t.Skip("opt-in: plan 047 synthetic report in the approved development DM")
	}
	const largeRowCount = 121
	largeRows := make([]map[string]any, largeRowCount)
	for row := range largeRows {
		largeRows[row] = map[string]any{"left": fmt.Sprintf("LIVE047-R%03dC1", row+1), "right": fmt.Sprintf("LIVE047-R%03dC2", row+1)}
	}
	source := reportContent047(t, []map[string]any{
		{"id": "metric", "kind": "kpiBlock", "title": "Live verification KPI", "datasetRef": "metricRows", "valueField": "completed", "valueLabel": "047 completed units", "valueFormat": "integer"},
		{"id": "small", "kind": "tableBlock", "title": "Small synthetic table", "datasetRef": "smallRows", "columns": []any{
			map[string]any{"key": "key", "label": "Key"}, map[string]any{"key": "note", "label": "Note"}, map[string]any{"key": "empty", "label": "Missing"},
		}},
		{"id": "broken", "kind": "tableBlock", "title": "OMITTED-LIVE047-TITLE", "datasetRef": "badRows", "columns": []any{
			map[string]any{"key": "key", "label": "OMITTED-LIVE047-HEADER"}, map[string]any{"key": "value", "label": "Value"},
		}},
		{"id": "large", "kind": "tableBlock", "title": "Large synthetic table", "datasetRef": "largeRows", "columns": []any{
			map[string]any{"key": "left", "label": "Left"}, map[string]any{"key": "right", "label": "Right"},
		}},
	}, reportDataset047{"metricRows", []map[string]any{{"completed": 42}}},
		reportDataset047{"smallRows", []map[string]any{{"key": "SMALL047-A", "note": "north|south\r\nnext line", "empty": nil}, {"key": "SMALL047-B", "note": "second note"}}},
		reportDataset047{"badRows", []map[string]any{{"key": "OMITTED-LIVE047-FIRST", "value": 7}, {"key": "OMITTED-LIVE047-SECOND", "value": map[string]any{"nested": "OMITTED-LIVE047-NESTED"}}}},
		reportDataset047{"largeRows", largeRows})
	body, err := presentation.PresentResponse(presentation.ResponseInput{Content: source, Mode: presentation.ResponseReportText})
	storetest.Must(t, err)
	link, err := presentation.PresentResponse(presentation.ResponseInput{ConversationURL: "https://example.test/conversation/047-verification", Mode: presentation.ResponseReportText})
	storetest.Must(t, err)
	parts := append(gateway.RenderMarkdown(link.Text), gateway.RenderMarkdown(body.Text)...)
	if len(parts) < 4 || len(parts)+1 > livePostCap047 || strings.Count(body.Text, "could not be presented in Slack.") != 1 || strings.Contains(body.Text, "OMITTED-LIVE047-") {
		t.Fatal("live047 synthetic presentation did not meet its bounded preflight contract")
	}
	for _, part := range parts {
		if part.Format != gateway.ReplyMarkdown {
			t.Fatal("live047 fixture unexpectedly required a text fallback")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	token, route, base := authenticatedLiveTarget044(t, ctx)
	repo, err := filepath.Abs("../..")
	storetest.Must(t, err)
	parent := filepath.Join(repo, "_LOCAL/verification/plan_047")
	storetest.Must(t, os.MkdirAll(parent, 0700))
	dir, err := os.MkdirTemp(parent, "live-"+time.Now().UTC().Format("20060102-150405")+"-")
	storetest.Must(t, err)
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "source.md"), []byte(source), 0600))
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "body.md"), []byte(body.Text), 0600))
	storetest.Must(t, writeLiveJSON044(filepath.Join(dir, "parts.json"), parts))
	recorder := &liveRecorder044{base: base, dir: dir}
	client := &liveClient047{recorder: recorder}
	api := sdk.New(token, sdk.OptionHTTPClient(client), sdk.OptionDebug(false))
	t.Logf("Live verification report: %s", dir)
	var jobID int64
	var thread string
	var returnedTables [][][]string
	t.Cleanup(func() {
		_ = writeLiveJSON044(filepath.Join(dir, "summary.json"), map[string]any{
			"passed": !t.Failed(), "channel": liveDM044, "workspace": liveWorkspace044, "app": liveApp044,
			"thread": thread, "job_id": jobID, "message_posts": len(recorder.snapshot()), "publication_limit": livePostCap047,
			"response_parts": len(parts), "large_data_rows": largeRowCount, "actual_tables": returnedTables,
		})
	})
	channel, rootTS, err := api.PostMessageContext(ctx, liveDM044,
		sdk.MsgOptionText("Plan 047 automated verification: synthetic report, KPI and split tables. No Agently task.", false),
		sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl())
	if err != nil || channel != liveDM044 || rootTS == "" {
		t.Fatalf("live047 test root was not confirmed: %T", err)
	}
	thread = rootTS
	calls := recorder.snapshot()
	if len(calls) != 1 {
		t.Fatal("live047 expected exactly one root publication")
	}
	if receipt, ok := acceptedLiveCall047(calls[0]); !ok || receipt.TS != thread {
		t.Fatal("live047 root response was incomplete, warned or unconfirmed")
	}
	f := newRecoveryFixture044(t, filepath.Join(dir, "state.sqlite"), liveApp044, liveWorkspace044, liveDM044, thread, "U0C5VTJT6JZ", gateway.SurfaceDirectMessage)
	jobID = f.complete(t, "live047-report", source, parts)
	f.reopen(t) // Exercise recovery of every pending part before publication.
	worker := gateway.DeliveryWorker{Store: f.store, Sender: &Sender{api: api, route: route}}
	var actualBlocks []map[string]any
	for index, expected := range parts {
		before := len(recorder.snapshot())
		worked, stepErr := worker.Step(ctx)
		if !worked || stepErr != nil {
			t.Fatalf("live047 delivery stopped: worked=%t error=%T", worked, stepErr)
		}
		calls = recorder.snapshot()
		if len(calls) != before+1 {
			t.Fatal("live047 expected exactly one publication per persisted part")
		}
		call := calls[len(calls)-1]
		receipt, ok := acceptedLiveCall047(call)
		if !ok || call.Thread != thread || len(receipt.Message.Blocks) == 0 {
			t.Fatal("live047 stopped after an unexpected, uncertain or warning response")
		}
		var request []struct{ Type, Text string }
		storetest.Must(t, json.Unmarshal(call.Blocks, &request))
		if len(request) != 1 || request[0].Type != "markdown" || request[0].Text != expected.Text || index > 0 && strings.Contains(request[0].Text, link.Text) {
			t.Fatal("live047 changed, duplicated or reordered a persisted Markdown part")
		}
		var state, messageID string
		storetest.Must(t, f.db.QueryRow("SELECT slack_delivery_state,slack_message_id FROM slack_outgoing_message WHERE job_id=? AND slack_message_index=?", jobID, index).Scan(&state, &messageID))
		if state != "delivered" || messageID != receipt.TS {
			t.Fatal("live047 confirmed receipt was not committed to the matching part")
		}
		actualBlocks = append(actualBlocks, receipt.Message.Blocks...)
	}
	var state, outcome string
	storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome FROM gateway_job WHERE id=?", jobID).Scan(&state, &outcome))
	var pending int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state<>'delivered'").Scan(&pending))
	if state != "completed" || outcome != "completed" || pending != 0 {
		t.Fatal("live047 did not finish every response part")
	}
	encoded, err := json.Marshal(actualBlocks)
	storetest.Must(t, err)
	if strings.Contains(string(encoded), "OMITTED-LIVE047-") || strings.Contains(string(encoded), "forge-report") {
		t.Fatal("live047 returned blocks exposed an omitted element or raw report")
	}
	visible := strings.Join(strings.Fields(strings.Join(liveLeafText047(actualBlocks), " ")), " ")
	if strings.Count(visible, "047 completed units: 42") != 1 || strings.Count(visible, "could not be presented in Slack.") != 1 {
		t.Fatal("live047 returned blocks lost the KPI or changed the aggregate warning")
	}
	var dataCells []string
	for _, block := range actualBlocks {
		if block["type"] != "table" {
			continue
		}
		rows, _ := block["rows"].([]any)
		if len(rows) < 2 || len(rows) > 100 {
			t.Fatal("live047 returned an invalid table row count")
		}
		var table [][]string
		for _, rawRow := range rows {
			columns, _ := rawRow.([]any)
			var row []string
			for _, cell := range columns {
				row = append(row, strings.Join(liveLeafText047(cell), ""))
			}
			table = append(table, row)
		}
		returnedTables = append(returnedTables, table)
		if reflect.DeepEqual(table[0], []string{"Key", "Note", "Missing"}) {
			want := [][]string{{"Key", "Note", "Missing"}, {"SMALL047-A", "north|south next line", "—"}, {"SMALL047-B", "second note", "—"}}
			if !reflect.DeepEqual(table, want) {
				t.Fatal("live047 small table lost a column, escaped pipe, normalized newline or null value")
			}
		} else if !reflect.DeepEqual(table[0], []string{"Left", "Right"}) {
			t.Fatal("live047 returned an unexpected table header")
		}
		for _, row := range table[1:] {
			if len(row) != len(table[0]) {
				t.Fatal("live047 returned a row with lost or extra columns")
			}
			dataCells = append(dataCells, row...)
		}
	}
	if len(returnedTables) != 3 || len(dataCells) != 2*3+largeRowCount*2 {
		t.Fatal("live047 returned an unexpected table or data-cell count")
	}
	joined := "\n" + strings.Join(dataCells, "\n") + "\n"
	previous := -1
	for row := 1; row <= largeRowCount; row++ {
		for column := 1; column <= 2; column++ {
			marker := fmt.Sprintf("\nLIVE047-R%03dC%d\n", row, column)
			at := strings.Index(joined, marker)
			if strings.Count(joined, marker) != 1 || at <= previous {
				t.Fatalf("live047 returned blocks lost, duplicated or reordered row %d column %d", row, column)
			}
			previous = at
		}
	}
	for _, marker := range []string{"SMALL047-A", "SMALL047-B"} {
		if strings.Count(joined, "\n"+marker+"\n") != 1 {
			t.Fatal("live047 returned blocks lost or duplicated a small-table marker")
		}
	}
}

func liveLeafText047(value any) []string {
	var result []string
	walkLive044(value, func(node map[string]any) {
		switch node["type"] {
		case "text", "raw_text", "plain_text", "mrkdwn":
			if text, ok := node["text"].(string); ok {
				result = append(result, text)
			}
		}
	})
	return result
}
