package slack

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// These helpers use a database owned exclusively by the test. No configuration
// database, backend credentials, Agently request or LLM is needed.
type recoveryFixture044 struct {
	root                                    storage.Store
	store                                   storage.Store
	db                                      *sql.DB
	path                                    string
	integration                             int64
	app, workspace, channel, thread, author string
	surface                                 gateway.MessageSurface
}

func newRecoveryFixture044(t *testing.T, path, app, workspace, channel, thread, author string, surface gateway.MessageSurface) *recoveryFixture044 {
	t.Helper()
	f := &recoveryFixture044{path: path, app: app, workspace: workspace, channel: channel, thread: thread, author: author, surface: surface}
	root, err := sqlite.Open(context.Background(), path, true)
	storetest.Must(t, err)
	storetest.Must(t, root.Migrate(context.Background()))
	f.root = root
	identity := storetest.DefaultIntegration()
	identity.AppID, identity.WorkspaceID = app, workspace
	rows, err := f.root.ReconcileIntegrations(context.Background(), []storage.Integration{identity})
	storetest.Must(t, err)
	f.integration = rows[0].ID
	f.store = f.root.Scope(f.integration)
	f.db, err = sql.Open("sqlite", path+"?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)")
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, f.db.Close()); storetest.Must(t, f.root.Close()) })
	return f
}

func (f *recoveryFixture044) reopen(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	storetest.Must(t, f.db.Close())
	storetest.Must(t, f.root.Close())
	root, err := sqlite.Open(ctx, f.path, false)
	storetest.Must(t, err)
	storetest.Must(t, root.CheckSchema(ctx))
	storetest.Must(t, root.Recover(ctx))
	f.root = root
	f.store = f.root.Scope(f.integration)
	f.db, err = sql.Open("sqlite", f.path+"?_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)")
	storetest.Must(t, err)
}

func (f *recoveryFixture044) complete(t *testing.T, name, canonical string, parts []gateway.ReplyPart) int64 {
	t.Helper()
	ctx := context.Background()
	m := storetest.Message(name, f.thread, f.author)
	m.AppID, m.WorkspaceID, m.ChannelID, m.Surface = f.app, f.workspace, f.channel, f.surface
	m.StatusMode = gateway.StatusMessage
	inserted, err := f.store.Enqueue(ctx, m)
	storetest.Must(t, err)
	if !inserted {
		t.Fatal("synthetic job was not enqueued")
	}
	j, err := f.store.ClaimJob(ctx)
	storetest.Must(t, err)
	if j == nil {
		t.Fatal("synthetic completed job was not claimed")
	}
	b, err := f.store.BindJob(ctx, j.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
	storetest.Must(t, err)
	if b.ConversationID == "" {
		storetest.Must(t, f.store.BeginCreate(ctx, b.ID))
		storetest.Must(t, f.store.SetConversation(ctx, b.ID, "synthetic-verification044"))
	}
	storetest.Must(t, f.store.BeginQuery(ctx, j.ID))
	storetest.Must(t, f.store.RecordObservation(ctx, j.ID, "completed", time.Now().UTC()))
	storetest.Must(t, f.store.Complete(ctx, j.ID, j.GatewayRequestID, canonical, parts))
	return j.ID
}

func recoveryStep044(t *testing.T, w *gateway.DeliveryWorker) {
	t.Helper()
	worked, err := w.Step(context.Background())
	var issue *gateway.DeliveryIssue
	if !worked || err != nil && !errors.As(err, &issue) {
		t.Fatalf("delivery did not make expected bounded progress: worked=%t error_type=%T", worked, err)
	}
}

// Decode actual wire values against the native API contract, independently of
// the production renderer. Returned text is still in its persisted escaped form.
func plainResponseWire044(form url.Values) (string, error) {
	if _, present := form["text"]; present {
		return "", fmt.Errorf("plain response supplied a top-level text field")
	}
	if form.Get("mrkdwn") != "false" || form.Get("parse") != "none" {
		return "", fmt.Errorf("plain response enabled parsing or Markdown text")
	}
	return plainSectionsText044([]byte(form.Get("blocks")))
}

func plainSectionsText044(raw []byte) (string, error) {
	var blocks []struct {
		Type string `json:"type"`
		Text struct {
			Type  string `json:"type"`
			Text  string `json:"text"`
			Emoji *bool  `json:"emoji"`
		} `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return "", fmt.Errorf("plain sections are not valid JSON")
	}
	if len(blocks) < 1 || len(blocks) > 50 {
		return "", fmt.Errorf("plain section count outside native limits")
	}
	var text strings.Builder
	for _, block := range blocks {
		if block.Type != "section" || block.Text.Type != "plain_text" || block.Text.Emoji == nil || *block.Text.Emoji || !utf8.ValidString(block.Text.Text) || utf8.RuneCountInString(block.Text.Text) < 1 || utf8.RuneCountInString(block.Text.Text) > 3000 {
			return "", fmt.Errorf("plain response violated native section/text/emoji/length contract")
		}
		text.WriteString(block.Text.Text)
	}
	return text.String(), nil
}

func TestMarkdownRecovery044NativeSDKPreservesFullTextAndQueueAcrossRestart(t *testing.T) {
	for _, code := range []string{"invalid_blocks", "invalid_blocks_format", "msg_too_long", "msg_blocks_too_long"} {
		t.Run(code, func(t *testing.T) {
			f := newRecoveryFixture044(t, filepath.Join(t.TempDir(), "gateway.sqlite"), "A", "T", "C", "440.000001", "alice", gateway.SurfaceChannel)
			original := "### Original Markdown\n\n" + strings.Repeat("Full text <&> **literal syntax**. 🙂\n", 180)
			parts := gateway.RenderText(original)
			if len(parts) < 2 {
				t.Fatal("fixture did not exercise a multipart plain fallback")
			}
			jobID := f.complete(t, "recovery044-first", original, []gateway.ReplyPart{{Text: "ACKNOWLEDGED PREFIX", Format: gateway.ReplyPlain}, {Text: original, Format: gateway.ReplyMarkdown}, {Text: "UNCHANGED TAIL", Format: gateway.ReplyPlain}})
			f.complete(t, "recovery044-next", "NEXT JOB", []gateway.ReplyPart{{Text: "NEXT JOB", Format: gateway.ReplyPlain}})
			var sent []string
			markdownCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					t.Error(err)
					return
				}
				if r.URL.Path != "/chat.postMessage" || r.Form.Get("channel") != "C" || r.Form.Get("thread_ts") != f.thread {
					t.Error("sender changed operation or destination")
				}
				var blockKinds []struct{ Type string }
				if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blockKinds); err != nil || len(blockKinds) == 0 {
					t.Error("missing native block payload")
					return
				}
				if blockKinds[0].Type == "markdown" {
					markdownCalls++
					var blocks []struct{ Type, Text string }
					if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil || len(blocks) != 1 || blocks[0].Type != "markdown" || blocks[0].Text != original {
						t.Error("legacy original was changed before its observed rejection")
					}
					fmt.Fprintf(w, `{"ok":false,"error":%q,"response_metadata":{"messages":["independent fixture rejection"]}}`, code)
					return
				}
				text, err := plainResponseWire044(r.Form)
				if err != nil {
					t.Error(err)
					return
				}
				if text != "ACKNOWLEDGED PREFIX" && text != "UNCHANGED TAIL" && text != "NEXT JOB" {
					var skipped, persisted int
					if err := f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_delivery_state='skipped' AND slack_message_text=?", jobID, original).Scan(&skipped); err != nil {
						t.Error(err)
					}
					if err := f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_format='plain' AND slack_message_text=?", jobID, text).Scan(&persisted); err != nil {
						t.Error(err)
					}
					if skipped != 1 || persisted != 1 {
						t.Error("network publication preceded durable replacement")
					}
				}
				sent = append(sent, text)
				fmt.Fprintf(w, `{"ok":true,"channel":"C","ts":"440.%06d","message":{"thread_ts":%q}}`, len(sent), f.thread)
			}))
			defer server.Close()
			sender := &Sender{api: sdk.New("offline044", sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}
			zero := 0 // This regression exercises the direct, lossless plain fallback.
			worker := gateway.DeliveryWorker{Store: f.store, Sender: sender, MaxMarkdownSplitDepth: &zero}
			recoveryStep044(t, &worker) // confirmed prefix
			recoveryStep044(t, &worker) // original rejection and atomic replacement
			f.reopen(t)
			worker.Store = f.store
			recoveryStep044(t, &worker) // first replacement confirmed
			f.reopen(t)
			worker.Store = f.store
			for range len(parts) + 1 {
				recoveryStep044(t, &worker)
			}
			want := []string{"ACKNOWLEDGED PREFIX"}
			for _, p := range parts {
				want = append(want, p.Text)
			}
			want = append(want, "UNCHANGED TAIL", "NEXT JOB")
			if markdownCalls != 1 || !reflect.DeepEqual(sent, want) {
				t.Fatalf("replacement lost/reordered/repeated content: markdown_calls=%d actual_parts=%d expected_parts=%d", markdownCalls, len(sent), len(want))
			}
			var restored strings.Builder
			for _, p := range parts {
				restored.WriteString(html.UnescapeString(p.Text))
			}
			if restored.String() != original {
				t.Fatal("plain representation lost source text")
			}
			var canonical string
			storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", jobID).Scan(&canonical))
			if canonical != original {
				t.Fatal("fallback rewrote canonical backend result")
			}
			var unfinished, notices int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&unfinished))
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_message_kind='delivery_failure_notice'").Scan(&notices))
			if unfinished != 0 || notices != 0 {
				t.Fatalf("successful recovery left unfinished work or terminal failure notice: %d/%d", unfinished, notices)
			}
			worked, err := worker.Step(context.Background())
			storetest.Must(t, err)
			if worked {
				t.Fatal("finished response continued to publish")
			}
		})
	}
}

const recoveryParagraphA044 = "Zespół ustala wspólny plan dnia, zapisuje zadania i uzgadnia priorytety, aby każda osoba wiedziała, za co odpowiada."
const recoveryParagraphB044 = "Po zakończeniu pracy zespół porównuje wyniki z planem, omawia przeszkody i ustala konkretne działania na kolejny dzień."
const recoveryLink044 = "[View full response in Viant Steward](http://127.0.0.1:9191/conversation/944e9181-9a04-4cec-9f46-b1fcf63869c3)"

func recoveryB04044() string {
	var sections []string
	for i := 1; i <= 25; i++ {
		sections = append(sections, fmt.Sprintf("### Sekcja %d\n\n%s\n\n%s", i, recoveryParagraphA044, recoveryParagraphB044))
	}
	return recoveryLink044 + "\n\n" + strings.Join(sections, "\n\n")
}

func recoveryTable044(rows, columns int) string {
	var lines []string
	for r := 0; r < rows; r++ {
		var cells []string
		for c := 1; c <= columns; c++ {
			if r == 0 {
				cells = append(cells, fmt.Sprintf("C%02d", c))
			} else {
				cells = append(cells, fmt.Sprintf("R%03dC%02d", r, c))
			}
		}
		lines = append(lines, "| "+strings.Join(cells, " | ")+" |")
		if r == 0 {
			lines = append(lines, "| "+strings.Join(strings.Fields(strings.Repeat("--- ", columns)), " | ")+" |")
		}
	}
	return strings.Join(lines, "\n")
}
