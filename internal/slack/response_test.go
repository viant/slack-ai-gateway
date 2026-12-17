package slack

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	slackgo "github.com/slack-go/slack"
	convstore "github.com/viant/agently-core/app/store/conversation"
	conversationmodel "github.com/viant/agently-core/model/conversation"
	"github.com/viant/agently-core/sdk"
	presentation "github.com/viant/agently-core/sdk/slack"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type presentationCredentials struct{}

func (presentationCredentials) Token(context.Context, string) (string, error) {
	return "offline-test", nil
}

// Exercise the real HTTP SDK -> canonical turn -> worker -> SQLite -> native
// Slack sender path. Both HTTP peers are local test servers; no live calls.
func TestResponsePresentationThroughHTTPAndDurableOutbox(t *testing.T) {
	for _, mode := range []presentation.ResponseMode{presentation.ResponseRaw, presentation.ResponseCLICompatible, presentation.ResponseSummary, presentation.ResponseNormalizedSummary, presentation.ResponseReportText} {
		for _, recoverQuery := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/recovery=%v", mode, recoverQuery), func(t *testing.T) {
				displayName, responseLabel := "", "View full response"
				if recoverQuery {
					displayName = "Example Assistant"
					responseLabel += " in " + displayName
				}
				ctx := context.Background()
				path := filepath.Join(t.TempDir(), "gateway.sqlite")
				root, err := sqlite.Open(ctx, path, true)
				storetest.Must(t, err)
				defer func() { storetest.Must(t, root.Close()) }()
				storetest.Must(t, root.Migrate(ctx))
				var s storage.Store
				var integrationID int64
				reopen := func() {
					storetest.Must(t, root.Close())
					root, err = sqlite.Open(ctx, path, false)
					storetest.Must(t, err)
					storetest.Must(t, root.CheckSchema(ctx))
					s = root.Scope(integrationID)
					storetest.Must(t, root.Recover(ctx))
				}
				const finalDownload = "/v1/api/generated-files/final-opaque/download?format=csv#final"
				const standaloneDownload = "/v1/api/generated-files/public-opaque/download?format=xlsx#public"
				const summaryDownload = "/v1/api/generated-files/summary-opaque/download?format=pdf#summary"
				const reportDownload = "/v1/api/generated-files/report-opaque/download?format=pdf#detail"
				standalone := "### Public findings\nIndependent public findings. ą🙂\n[Public download](" + standaloneDownload + ")"
				unchanged := "[Absolute download](https://downloads.example.test/v1/api/generated-files/absolute/download)\n" +
					"[Other relative](/app/help/download)\n" +
					"[Other resource](/v1/api/images/example/download)\n" +
					"[Reference download][generated-file]\n\n[generated-file]: /v1/api/generated-files/reference-opaque/download\n\n" +
					"Plain path: /v1/api/generated-files/plain-opaque/download\n" +
					"Inline code: `[Code download](/v1/api/generated-files/inline-opaque/download)`\n\n" +
					"```text\n[Fenced download](/v1/api/generated-files/fenced-opaque/download)\n```"
				content := "[Final download](" + finalDownload + ")\n\n" + unchanged + "\n\n" + strings.Repeat("Public conclusion. 🙂\n", 700) + "\n```forge-report\n" +
					`{"version":1,"id":"example","sequence":1,"mode":"start","grammar":"report-document-v1","title":"Example report","blocks":[{"id":"summary","kind":"markdownBlock","markdown":"Authored summary. [Summary download](` + summaryDownload + `)"},{"id":"details","kind":"markdownBlock","markdown":"Authored detail. [Report download](` + reportDownload + `)"}]}` +
					"\n```\n```forge-report\n" + `{"version":1,"id":"example","sequence":2,"mode":"commit"}` + "\n```"
				var finished atomic.Bool
				finished.Store(!recoverQuery)
				var request atomic.Value
				var creates, chats, attaches, downloads atomic.Int64
				backend := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
					if strings.Contains(r.URL.Path, "/generated-files/") {
						downloads.Add(1)
						t.Errorf("presentation fetched a generated file: %s", r.URL.Path)
						out.WriteHeader(http.StatusInternalServerError)
						return
					}
					switch r.Method + " " + r.URL.Path {
					case "POST /app/v1/conversations":
						creates.Add(1)
						fmt.Fprint(out, `{"Id":"example"}`)
					case "GET /app/v1/conversations/example":
						fmt.Fprint(out, `{"id":"example","aguiThreadId":"wire-thread"}`)
					case "POST /app/v1/ag-ui/run":
						var in struct {
							RunID     string `json:"runId"`
							Forwarded struct {
								Agently struct {
									Operation string `json:"operation"`
								} `json:"agently"`
							} `json:"forwardedProps"`
						}
						if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
							t.Error(err)
							return
						}
						if in.Forwarded.Agently.Operation == "chat" {
							chats.Add(1)
							request.Store(in.RunID)
						} else if in.Forwarded.Agently.Operation == "run.attach" {
							attaches.Add(1)
						} else {
							t.Errorf("unexpected operation %q", in.Forwarded.Agently.Operation)
						}
						out.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(out, "data: {\"type\":\"RUN_STARTED\",\"threadId\":\"wire-thread\",\"runId\":%q,\"protocolVersion\":\"1.0\",\"metadata\":{\"agently\":{\"identityVersion\":\"1\",\"nativeTurnId\":%q}}}\n\n", in.RunID, "native-"+in.RunID)
					case "GET /app/v1/conversations/example/transcript":
						id, _ := request.Load().(string)
						state := presentationCanonicalState("native-"+id, content, standalone, finished.Load())
						if err := json.NewEncoder(out).Encode(sdk.ConversationStateResponse{Conversation: state}); err != nil {
							t.Error(err)
						}

					default:
						t.Errorf("unexpected endpoint %s %s", r.Method, r.URL.Path)
						out.WriteHeader(404)
					}
				}))
				defer backend.Close()
				baseURL := backend.URL + "/app/"
				factory, err := agently.NewFactory(baseURL, backend.Client(), presentationCredentials{})
				storetest.Must(t, err)
				identity := storetest.DefaultIntegration()
				identity.BackendAgentID, identity.BackendURL = "example", strings.TrimRight(baseURL, "/")
				registered, err := root.ReconcileIntegrations(ctx, []storage.Integration{identity})
				storetest.Must(t, err)
				integrationID = registered[0].ID
				s = root.Scope(integrationID)
				m := storetest.Message("example-event", "1.000001", "example-user")
				_, err = (gateway.Intake{Store: s, Route: testRoute}).Accept(ctx, m)
				storetest.Must(t, err)
				policy := storetest.Policy("A", "T", "shared", "C")
				worker := gateway.Worker{Store: s, Clients: factory, Policy: policy, AgentID: "example", ResponseMode: mode, DisplayName: displayName,
					Timing: gateway.QueryTiming{PollInitial: time.Millisecond, Timeout: time.Second}}
				step := func() {
					worked, err := worker.Step(ctx)
					storetest.Must(t, err)
					if !worked {
						t.Fatal("expected work")
					}
				}
				step()
				if recoverQuery {
					status, err := s.Status(ctx, 10)
					storetest.Must(t, err)
					if len(status.SlackOutgoingMessages) != 0 {
						t.Fatal("nonterminal query published a reply")
					}
					reopen()
					worker.Store = s
					finished.Store(true)
					time.Sleep(3 * time.Millisecond)
					step()
				}
				want, err := presentation.PresentResponse(presentation.ResponseInput{Content: content, StandaloneMessages: []*sdk.TurnMessageState{{Content: standalone}}, Mode: mode, DisplayName: displayName})
				storetest.Must(t, err)
				if !strings.HasPrefix(want.Text, "### Public findings") || strings.Count(want.Text, "Independent public findings.") != 1 || strings.Count(want.Text, "Public conclusion.") != 700 {
					t.Fatal("public findings or final missing/duplicated")
				}
				for _, hidden := range []string{"EXECUTION_ONLY", "INTERNAL_ONLY", "TOOL_ONLY", "WRONG TURN"} {
					if strings.Contains(want.Text, hidden) {
						t.Fatal("nonpublic content exposed")
					}
				}
				// Expected destinations are explicit fixture values, independent of
				// the gateway's link recognition and Markdown traversal.
				want.Text = strings.Replace(want.Text, "[Final download]("+finalDownload+")", "[Final download]("+backend.URL+"/app"+finalDownload+")", 1)
				want.Text = strings.Replace(want.Text, "[Public download]("+standaloneDownload+")", "[Public download]("+backend.URL+"/app"+standaloneDownload+")", 1)
				if mode != presentation.ResponseRaw {
					want.Text = strings.Replace(want.Text, "[Summary download]("+summaryDownload+")", "[Summary download]("+backend.URL+"/app"+summaryDownload+")", 1)
				}
				if mode == presentation.ResponseReportText {
					want.Text = strings.Replace(want.Text, "[Report download]("+reportDownload+")", "[Report download]("+backend.URL+"/app"+reportDownload+")", 1)
				}
				wantPublicLinks := []string{
					"[Final download](" + backend.URL + "/app/v1/api/generated-files/final-opaque/download?format=csv#final)",
					"[Public download](" + backend.URL + "/app/v1/api/generated-files/public-opaque/download?format=xlsx#public)",
				}
				linkText := "[" + responseLabel + "](" + backend.URL + "/app/conversation/example)"
				parts := append(gateway.RenderMarkdown(linkText), gateway.RenderMarkdown(want.Text)...)
				if len(parts) < 3 {
					t.Fatal("long answer did not exercise multipart delivery")
				}
				// Inspect the durable source directly; operational status intentionally
				// excludes result text and must continue to do so.
				db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
				storetest.Must(t, err)
				var stored string
				storetest.Must(t, db.QueryRowContext(ctx, "SELECT gateway_execution_result_text FROM gateway_job WHERE slack_event_id=?", m.EventID).Scan(&stored))
				rows, err := db.QueryContext(ctx, "SELECT o.slack_message_text,o.slack_message_format FROM slack_outgoing_message o JOIN gateway_job j ON j.id=o.job_id WHERE j.slack_event_id=? ORDER BY o.slack_message_index", m.EventID)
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
				if stored != content {
					t.Fatal("presentation replaced canonical result")
				}
				if len(persisted) != len(parts) {
					t.Fatalf("persisted parts=%d, want %d", len(persisted), len(parts))
				}
				for i, part := range persisted {
					if part != parts[i] {
						t.Fatalf("persisted part %d was reformatted or reordered", i)
					}
				}
				// A claim returned to pending before any POST is a safe retry. Its
				// persisted content survives restart and a different presentation mode.
				claimed, err := s.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if claimed == nil {
					t.Fatal("presentation was not persisted")
				}
				if claimed.Text != parts[0].Text {
					t.Fatal("wrong persisted presentation")
				}
				storetest.Must(t, s.RetryDelivery(ctx, claimed.ID, time.Now()))
				reopen()
				worker.Store, worker.ResponseMode = s, presentation.ResponseReportText
				if mode == presentation.ResponseReportText {
					worker.ResponseMode = presentation.ResponseRaw
				}
				if worked, err := worker.Step(ctx); worked || err != nil {
					t.Fatalf("completed query repeated: %v %v", worked, err)
				}

				var mu sync.Mutex
				var sent []gateway.ReplyPart
				slackServer := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/chat.postMessage" {
						t.Errorf("unexpected Slack path: %s", r.URL.Path)
					}
					if err := r.ParseForm(); err != nil {
						t.Error(err)
						return
					}
					if r.Form.Get("channel") != "C" || r.Form.Get("thread_ts") != m.RootTS {
						t.Error("missing delivery destination")
					}
					if r.Form.Get("mrkdwn") != "false" || r.Form.Get("parse") != "none" {
						t.Error("response enabled automatic parsing or Markdown text formatting")
					}
					var blocks []struct {
						Type string
						Text json.RawMessage
					}
					if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil || len(blocks) == 0 {
						t.Errorf("missing native response blocks: %v", err)
						return
					}
					var part gateway.ReplyPart
					if blocks[0].Type == "markdown" {
						if len(blocks) != 1 || r.Form.Get("text") == "" {
							t.Error("native markdown block or notification fallback changed")
							return
						}
						var text string
						if err := json.Unmarshal(blocks[0].Text, &text); err != nil {
							t.Error(err)
							return
						}
						part = gateway.ReplyPart{Text: text, Format: gateway.ReplyMarkdown}
					} else {
						text, err := plainResponseWire044(r.Form)
						if err != nil {
							t.Error(err)
							return
						}
						part = gateway.ReplyPart{Text: text, Format: gateway.ReplyPlain}
					}
					mu.Lock()
					sent = append(sent, part)
					n := len(sent)
					mu.Unlock()
					fmt.Fprintf(out, `{"ok":true,"channel":"C","ts":"2.%06d"}`, n)
				}))
				defer slackServer.Close()
				sender := &Sender{api: slackgo.New("xoxb-test", slackgo.OptionAPIURL(slackServer.URL+"/"), slackgo.OptionHTTPClient(slackServer.Client())), route: testRoute}
				delivery := gateway.DeliveryWorker{Store: s, Sender: sender, Policy: policy}
				for range parts {
					worked, err := delivery.Step(ctx)
					storetest.Must(t, err)
					if !worked {
						t.Fatal("delivery missing")
					}
				}
				if worked, err := delivery.Step(ctx); worked || err != nil {
					t.Fatal("unexpected extra delivery")
				}
				mu.Lock()
				defer mu.Unlock()
				if len(sent) != len(parts) {
					t.Fatal("wrong number of Slack posts")
				}
				if sent[0] != (gateway.ReplyPart{Text: linkText, Format: gateway.ReplyMarkdown}) {
					t.Fatal("conversation link was not delivered as a dedicated first Markdown message")
				}
				var readable strings.Builder
				for _, part := range sent {
					if part.Format == gateway.ReplyPlain {
						readable.WriteString(html.UnescapeString(part.Text))
					} else {
						readable.WriteString(part.Text)
					}
				}
				joined := readable.String()
				if !strings.HasPrefix(joined, "["+responseLabel+"]("+backend.URL+"/app/conversation/example)") || strings.Count(joined, backend.URL+"/app/conversation/example") != 1 || strings.Count(joined, "Independent public findings.") != 1 || strings.Count(joined, "Public conclusion.") != 700 {
					t.Fatal("delivered envelope or canonical messages changed")
				}
				for _, link := range wantPublicLinks {
					if strings.Count(joined, link) != 1 {
						t.Errorf("delivered generated-file destination missing or duplicated: %s", link)
					}
				}
				if !strings.Contains(joined, unchanged) {
					t.Error("unrelated destinations, reference links, plain paths or code changed")
				}
				switch mode {
				case presentation.ResponseRaw:
					if !strings.Contains(joined, "[Summary download]("+summaryDownload+")") || !strings.Contains(joined, "[Report download]("+reportDownload+")") {
						t.Error("raw Forge code was rewritten")
					}
				default:
					if !strings.Contains(joined, "[Summary download]("+backend.URL+"/app/v1/api/generated-files/summary-opaque/download?format=pdf#summary)") {
						t.Error("presented report summary destination was not corrected")
					}
					if mode == presentation.ResponseReportText && !strings.Contains(joined, "[Report download]("+backend.URL+"/app/v1/api/generated-files/report-opaque/download?format=pdf#detail)") {
						t.Error("presented report detail destination was not corrected")
					}
				}
				for _, hidden := range []string{"EXECUTION_ONLY", "INTERNAL_ONLY", "TOOL_ONLY", "WRONG TURN"} {
					if strings.Contains(joined, hidden) {
						t.Fatal("delivered nonpublic content")
					}
				}
				for i, part := range sent {
					if part != parts[i] {
						t.Fatalf("delivery %d was reformatted", i)
					}
				}
				if creates.Load() != 1 || chats.Load() != 1 || (attaches.Load() != 0) != recoverQuery {
					t.Fatalf("repeated/missing Agently calls: create=%d chat=%d attach=%d", creates.Load(), chats.Load(), attaches.Load())
				}
				if downloads.Load() != 0 {
					t.Fatalf("presentation fetched %d generated files", downloads.Load())
				}
			})
		}
	}
}

// Build the HTTP response through the native producer rather than a second
// hand-maintained definition of canonical ownership or message ordering.
func presentationCanonicalState(turnID, final, standalone string, completed bool) *sdk.ConversationState {
	task, internal := "task", "router"
	narration, hidden, tool := "EXECUTION_ONLY", "INTERNAL_ONLY", "TOOL_ONLY"
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	one, two := 1, 2
	status := "running"
	if completed {
		status = "succeeded"
	}
	messages := []*conversationmodel.MessageView{
		{Id: "model-first", Role: "assistant", Mode: &task, Content: &narration, CreatedAt: now, Iteration: &one, ModelCall: &conversationmodel.ModelCallView{MessageId: "model-first", Status: "completed"}, ToolMessage: []*conversationmodel.ToolMessageView{{Id: "tool", Content: &tool, ToolCall: &conversationmodel.ToolCallView{OpId: "call", ToolName: "example/read", Status: "completed"}}}},
		{Id: "public-note", Role: "assistant", Mode: &task, Content: &standalone, CreatedAt: now.Add(time.Second)},
		{Id: "internal-note", Role: "assistant", Mode: &internal, Content: &hidden, CreatedAt: now.Add(2 * time.Second)},
		{Id: "model-final", Role: "assistant", Mode: &task, Content: &final, CreatedAt: now.Add(3 * time.Second), Iteration: &two, ModelCall: &conversationmodel.ModelCallView{MessageId: "model-final", Status: status}},
	}
	state := sdk.BuildCanonicalState("example", convstore.Transcript{{Id: turnID, ConversationId: "example", Status: status, Message: messages}})
	state.Turns = append(state.Turns, &sdk.TurnState{TurnID: "unrelated", Status: sdk.TurnStatusCompleted,
		Messages:  []*sdk.TurnMessageState{{MessageID: "foreign-note", Role: "assistant", Content: "WRONG TURN"}},
		Assistant: &sdk.AssistantState{Final: &sdk.AssistantMessageState{MessageID: "foreign-final", Content: "WRONG TURN"}},
	})
	return state
}
