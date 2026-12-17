package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestMarkdownRecovery046NativeSDKKeepsLinkAndBodyAcrossRepeatedRejectionsAndRestart(t *testing.T) {
	f := newRecoveryFixture044(t, filepath.Join(t.TempDir(), "gateway.sqlite"), "A", "T", "C", "460.000001", "alice", gateway.SurfaceChannel)
	var sections []string
	for i := range 16 {
		sections = append(sections, fmt.Sprintf("### Section %02d\n\nComplete paragraph with **formatting**, <&>, and Unicode 🙂 for section %02d.\n\n", i, i))
	}
	source := strings.Join(sections, "")
	// Reject the right branch repeatedly, including once at the default depth
	// limit. Other Markdown fragments succeed; the exhausted branch uses text.
	rejections := map[string]bool{source: true}
	current := source
	var acceptedBody []string
	for range gateway.DefaultMarkdownMaxSplitDepth {
		parts, ok := gateway.SplitMarkdown(current)
		if !ok {
			t.Fatal("fixture cannot exercise repeated Markdown recovery")
		}
		acceptedBody = append(acceptedBody, parts[0].Text)
		current = parts[1].Text
		rejections[current] = true
	}
	plain := gateway.RenderText(current)
	for _, p := range plain {
		acceptedBody = append(acceptedBody, html.UnescapeString(p.Text))
	}
	const link = "[View full response](https://example.test/conversation/046)"
	jobID := f.complete(t, "native046", source, []gateway.ReplyPart{
		{Text: link, Format: gateway.ReplyMarkdown},
		{Text: source, Format: gateway.ReplyMarkdown},
		{Text: "ORIGINAL TAIL", Format: gateway.ReplyPlain},
	})
	f.complete(t, "native046-next", "NEXT JOB", []gateway.ReplyPart{{Text: "NEXT JOB", Format: gateway.ReplyPlain}})
	var sent []string
	var decisions []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/chat.postMessage" || r.Form.Get("channel") != "C" || r.Form.Get("thread_ts") != f.thread {
			t.Error("recovery changed native operation or destination")
		}
		var blocks []struct{ Type string }
		if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil || len(blocks) == 0 {
			t.Error("missing native block payload")
			return
		}
		var text string
		if blocks[0].Type == "markdown" {
			if len(blocks) != 1 {
				t.Error("each Markdown part must have its own native block")
			}
			var markdown []struct{ Text string }
			if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &markdown); err != nil {
				t.Error("invalid native Markdown payload")
				return
			}
			text = markdown[0].Text
			if rejections[text] {
				fmt.Fprint(w, `{"ok":false,"error":"msg_blocks_too_long"}`)
				decisions = append(decisions, text)
				return
			}
		} else {
			escaped, err := plainResponseWire044(r.Form)
			if err != nil {
				t.Error(err)
				return
			}
			text = html.UnescapeString(escaped)
		}
		sent = append(sent, text)
		fmt.Fprintf(w, `{"ok":true,"channel":"C","ts":"460.%06d","message":{"thread_ts":%q}}`, len(sent), f.thread)
	}))
	defer server.Close()
	worker := gateway.DeliveryWorker{Store: f.store, Sender: &Sender{api: sdk.New("offline046", sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}}
	for step := 0; step < 24; step++ {
		var remaining int
		storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&remaining))
		if remaining == 0 {
			break
		}
		before := len(decisions)
		recoveryStep044(t, &worker)
		if len(decisions) != before {
			// Close all pools and reopen the actual SQLite file after each split.
			f.reopen(t)
			worker.Store = f.store
		}
	}
	want := append([]string{link}, acceptedBody...)
	want = append(want, "ORIGINAL TAIL", "NEXT JOB")
	if len(decisions) != 4 || !reflect.DeepEqual(sent, want) || strings.Join(acceptedBody, "") != source {
		t.Fatalf("recovery lost order/content, duplicated link, or reset depth: rejections=%d accepted_parts=%d expected_parts=%d", len(decisions), len(sent), len(want))
	}
	var splitCount, fallbackCount, unfinished int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt WHERE decision='markdown_split'").Scan(&splitCount))
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt WHERE decision='plain_fallback'").Scan(&fallbackCount))
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&unfinished))
	if splitCount != 3 || fallbackCount != 1 || unfinished != 0 {
		t.Fatalf("incorrect committed recovery history: splits=%d fallback=%d unfinished=%d", splitCount, fallbackCount, unfinished)
	}
	var canonical string
	storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", jobID).Scan(&canonical))
	if canonical != source {
		t.Fatal("recovery changed the canonical backend result")
	}
	worked, err := worker.Step(context.Background())
	storetest.Must(t, err)
	if worked {
		t.Fatal("completed recovery kept publishing")
	}
}
