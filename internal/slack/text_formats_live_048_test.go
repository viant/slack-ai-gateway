package slack

import (
	"context"
	"encoding/json"
	"errors"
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

const livePostCap048 = 12

// Reuse 047's fixed-target recorder, pacing and stop gate, with a smaller cap
// enforced before the delegated native HTTP request can publish anything.
type liveClient048 struct {
	gate  *liveClient047
	mu    sync.Mutex
	posts int
}

func (c *liveClient048) Do(request *http.Request) (*http.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.posts >= livePostCap048 {
		return nil, errors.New("live048 publication cap reached")
	}
	c.posts++
	return c.gate.Do(request)
}

// Opt-in only: synthetic table/KPI values in the previously approved dev DM.
// It performs no Agently or LLM request and never opens the configured DB.
func TestLiveTextFormats048(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_LIVE_048") != "1" {
		t.Skip("opt-in: plan 048 text formats in the approved development DM")
	}
	source := textFormatsContent048(t)
	body, err := presentation.PresentResponse(presentation.ResponseInput{Content: source, Mode: presentation.ResponseReportText})
	storetest.Must(t, err)
	link, err := presentation.PresentResponse(presentation.ResponseInput{ConversationURL: "https://example.test/conversation/048-verification", Mode: presentation.ResponseReportText})
	storetest.Must(t, err)
	parts := append(gateway.RenderMarkdown(link.Text), gateway.RenderMarkdown(body.Text)...)
	if len(parts) < 2 || len(parts)+1 > livePostCap048 || len(body.Diagnostics) != 0 || strings.Contains(body.Text, "could not be presented") {
		t.Fatal("live048 synthetic presentation failed its bounded preflight contract")
	}
	for _, part := range parts {
		if part.Format != gateway.ReplyMarkdown {
			t.Fatal("live048 tiny fixture unexpectedly required text fallback")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	token, route, base := authenticatedLiveTarget044(t, ctx)
	repo, err := filepath.Abs("../..")
	storetest.Must(t, err)
	parent := filepath.Join(repo, "_LOCAL/verification/plan_048")
	storetest.Must(t, os.MkdirAll(parent, 0700))
	dir, err := os.MkdirTemp(parent, "live-"+time.Now().UTC().Format("20060102-150405")+"-")
	storetest.Must(t, err)
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "source.md"), []byte(source), 0600))
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "body.md"), []byte(body.Text), 0600))
	storetest.Must(t, writeLiveJSON044(filepath.Join(dir, "parts.json"), parts))
	recorder := &liveRecorder044{base: base, dir: dir}
	client := &liveClient048{gate: &liveClient047{recorder: recorder}}
	api := sdk.New(token, sdk.OptionHTTPClient(client), sdk.OptionDebug(false))
	t.Logf("Live verification report: %s", dir)
	var jobID int64
	var thread string
	var tables [][][]string
	t.Cleanup(func() {
		_ = writeLiveJSON044(filepath.Join(dir, "summary.json"), map[string]any{
			"passed": !t.Failed(), "channel": liveDM044, "workspace": liveWorkspace044, "app": liveApp044,
			"thread": thread, "job_id": jobID, "message_posts": len(recorder.snapshot()), "publication_limit": livePostCap048,
			"response_parts": len(parts), "actual_tables": tables, "expected_table": expectedTextTable048(),
		})
	})
	channel, rootTS, err := api.PostMessageContext(ctx, liveDM044,
		sdk.MsgOptionText("Plan 048 automated verification: synthetic numeric formats in a table and KPI. No Agently task.", false),
		sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl())
	if err != nil || channel != liveDM044 || rootTS == "" {
		t.Fatalf("live048 test root was not confirmed: %T", err)
	}
	thread = rootTS
	calls := recorder.snapshot()
	if len(calls) != 1 {
		t.Fatal("live048 expected exactly one root publication")
	}
	if receipt, ok := acceptedLiveCall047(calls[0]); !ok || receipt.TS != thread {
		t.Fatal("live048 root response was incomplete, warned or unconfirmed")
	}
	f := newRecoveryFixture044(t, filepath.Join(dir, "state.sqlite"), liveApp044, liveWorkspace044, liveDM044, thread, "U0C5VTJT6JZ", gateway.SurfaceDirectMessage)
	jobID = f.complete(t, "live048-formats", source, parts)
	f.reopen(t)
	worker := gateway.DeliveryWorker{Store: f.store, Sender: &Sender{api: api, route: route}}
	var actualBlocks []map[string]any
	for index, expected := range parts {
		before := len(recorder.snapshot())
		worked, stepErr := worker.Step(ctx)
		if !worked || stepErr != nil {
			t.Fatalf("live048 delivery stopped: worked=%t error=%T", worked, stepErr)
		}
		calls = recorder.snapshot()
		if len(calls) != before+1 {
			t.Fatal("live048 expected one publication per persisted part")
		}
		call := calls[len(calls)-1]
		receipt, ok := acceptedLiveCall047(call)
		if !ok || call.Thread != thread || len(receipt.Message.Blocks) == 0 {
			t.Fatal("live048 stopped after an unexpected, uncertain or warning response")
		}
		var request []struct{ Type, Text string }
		storetest.Must(t, json.Unmarshal(call.Blocks, &request))
		if len(request) != 1 || request[0].Type != "markdown" || request[0].Text != expected.Text || index > 0 && strings.Contains(request[0].Text, link.Text) {
			t.Fatal("live048 changed, duplicated or reordered a persisted Markdown part")
		}
		var state, messageID string
		storetest.Must(t, f.db.QueryRow("SELECT slack_delivery_state,slack_message_id FROM slack_outgoing_message WHERE job_id=? AND slack_message_index=?", jobID, index).Scan(&state, &messageID))
		if state != "delivered" || messageID != receipt.TS {
			t.Fatal("live048 confirmed receipt was not committed to its part")
		}
		actualBlocks = append(actualBlocks, receipt.Message.Blocks...)
	}
	var state, outcome string
	storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome FROM gateway_job WHERE id=?", jobID).Scan(&state, &outcome))
	var pending int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state<>'delivered'").Scan(&pending))
	if state != "completed" || outcome != "completed" || pending != 0 || len(recorder.snapshot()) != len(parts)+1 {
		t.Fatal("live048 did not finish every expected part exactly once")
	}
	visible := strings.Join(strings.Fields(strings.Join(liveLeafText047(actualBlocks), " ")), " ")
	for _, text := range []string{"048 primary: 12.50%", "048 secondary: $1,234.50"} {
		if strings.Count(visible, text) != 1 {
			t.Errorf("live048 actual Slack blocks lost or duplicated formatted KPI text: %q", text)
		}
	}
	if strings.Contains(visible, "could not be presented") || strings.Contains(visible, "forge-report") {
		t.Fatal("live048 actual Slack blocks contain a presentation warning or raw report")
	}
	for _, block := range actualBlocks {
		if block["type"] != "table" {
			continue
		}
		rows, ok := block["rows"].([]any)
		if !ok {
			t.Fatal("live048 actual Slack table lacks rows")
		}
		var table [][]string
		for _, rawRow := range rows {
			columns, ok := rawRow.([]any)
			if !ok {
				t.Fatal("live048 actual Slack row lacks columns")
			}
			var row []string
			for _, cell := range columns {
				row = append(row, strings.Join(liveLeafText047(cell), ""))
			}
			table = append(table, row)
		}
		tables = append(tables, table)
	}
	if len(tables) != 1 || !reflect.DeepEqual(tables[0], expectedTextTable048()) {
		t.Fatalf("live048 actual Slack table changed its formatted cells or column/row order: %v", tables)
	}
}
