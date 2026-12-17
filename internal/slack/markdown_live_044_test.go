package slack

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Opt-in only. This fixed target is the development DM explicitly authorized
// for the MB/MB2/044 experiments, never an arbitrary config-selected channel.
const liveDM044 = "D0CH29AFE6P"
const liveWorkspace044 = "T0C5V0GFA1Z"
const liveApp044 = "A0CJ2PLAE5N"

type liveCall044 struct {
	Started        time.Time       `json:"started_at"`
	Channel        string          `json:"channel"`
	Thread         string          `json:"thread,omitempty"`
	Text           string          `json:"text"`
	TextPresent    bool            `json:"text_present"`
	Blocks         json.RawMessage `json:"blocks,omitempty"`
	Markdown       string          `json:"mrkdwn"`
	Parse          string          `json:"parse"`
	HTTPStatus     int             `json:"http_status,omitempty"`
	SlackRequestID string          `json:"slack_request_id,omitempty"`
	Response       string          `json:"response_file,omitempty"`
	SHA256         string          `json:"response_sha256,omitempty"`
	ReadError      string          `json:"read_error_type,omitempty"`
	Truncated      bool            `json:"truncated"`
	TransportError string          `json:"transport_error_type,omitempty"`
	body           []byte
}

type liveRecorder044 struct {
	base  *http.Client
	dir   string
	mu    sync.Mutex
	last  time.Time
	calls []liveCall044
}

// Test-only observer; it keeps selected request fields but never token/form
// extras or Authorization headers. The production Sender/SDK remain unchanged.
func (c *liveRecorder044) Do(r *http.Request) (*http.Response, error) {
	if r.URL.Host != "slack.com" || r.Method != http.MethodPost || r.URL.Path != "/api/chat.postMessage" {
		return nil, errors.New("live044 refused unexpected operation")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.calls) >= 64 {
		return nil, errors.New("live044 publication cap reached")
	}
	if delay := time.Until(c.last.Add(2 * time.Second)); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-timer.C:
		}
	}
	if r.GetBody == nil {
		return nil, errors.New("live044 cannot inspect native request")
	}
	requestBody, err := r.GetBody()
	if err != nil {
		return nil, err
	}
	encoded, err := io.ReadAll(requestBody)
	requestBody.Close()
	if err != nil {
		return nil, err
	}
	form, err := url.ParseQuery(string(encoded))
	if err != nil {
		return nil, errors.New("live044 invalid form")
	}
	if form.Get("channel") != liveDM044 {
		return nil, errors.New("live044 refused non-test destination")
	}
	call := liveCall044{Started: time.Now().UTC(), Channel: form.Get("channel"), Thread: form.Get("thread_ts"), Text: form.Get("text"), Markdown: form.Get("mrkdwn"), Parse: form.Get("parse")}
	_, call.TextPresent = form["text"]
	if b := form.Get("blocks"); b != "" {
		call.Blocks = json.RawMessage(b)
	}
	c.last = time.Now()
	response, err := c.base.Do(r)
	if err != nil {
		call.TransportError = fmt.Sprintf("%T", err)
		c.calls = append(c.calls, call)
		c.save()
		return response, err
	}
	call.HTTPStatus, call.SlackRequestID = response.StatusCode, response.Header.Get("X-Slack-Req-Id")
	// Bound only the observer's prefix. The exact bytes read are replayed to
	// the native decoder; the rest remains available through the original body.
	const limit = 4 << 20
	prefix, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if readErr != nil {
		call.ReadError = fmt.Sprintf("%T", readErr)
	}
	call.Truncated = len(prefix) > limit
	original := response.Body
	response.Body = &liveReplayBody044{Reader: io.MultiReader(bytes.NewReader(prefix), original), Closer: original}
	call.body = prefix[:min(len(prefix), limit)]
	digest := sha256.Sum256(call.body)
	call.SHA256 = hex.EncodeToString(digest[:])
	call.Response = fmt.Sprintf("response-%03d.body", len(c.calls)+1)
	if e := os.WriteFile(filepath.Join(c.dir, call.Response), call.body, 0600); e != nil {
		original.Close()
		return nil, errors.New("live044 cannot save response")
	}
	c.calls = append(c.calls, call)
	if e := c.save(); e != nil {
		original.Close()
		return nil, e
	}
	return response, nil
}

type liveReplayBody044 struct {
	io.Reader
	io.Closer
}

func (c *liveRecorder044) save() error {
	return writeLiveJSON044(filepath.Join(c.dir, "calls.json"), c.calls)
}
func (c *liveRecorder044) snapshot() []liveCall044 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]liveCall044(nil), c.calls...)
}
func writeLiveJSON044(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".tmp", append(b, '\n'), 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

type liveCase044 struct {
	Name              string  `json:"name"`
	SourceFile        string  `json:"source_file"`
	SourceSHA256      string  `json:"source_sha256"`
	Thread            string  `json:"thread"`
	JobIDs            []int64 `json:"job_ids"`
	FirstCall         int     `json:"first_call"`
	LastCall          int     `json:"last_call"`
	RestartCount      int     `json:"restart_count"`
	ExpectedRejection string  `json:"expected_rejection,omitempty"`
	Passed            bool    `json:"passed"`
	Status            any     `json:"database_status,omitempty"`
}

// TestLiveMarkdownRecovery044 is deliberately absent from default execution.
// It never starts Agently, Socket Mode, an LLM or the configured gateway DB.
// Authorization for synthetic publications in the fixed test DM is required
// in addition to setting the explicit environment switch.
func authenticatedLiveTarget044(t *testing.T, ctx context.Context) (string, gateway.Route, *http.Client) {
	t.Helper()
	home, err := os.UserHomeDir()
	storetest.Must(t, err)
	c, err := config.Load(filepath.Join(home, ".slack-ai-gateway/config/config_5_user_oauth_ready.yaml"))
	if err != nil {
		t.Fatal("live044 cannot load existing configuration")
	}
	topology, err := c.Topology()
	if err != nil {
		t.Fatal("live044 invalid existing configuration")
	}
	var selected *config.Config
	for _, r := range topology {
		if r.Name == "steward-dm" {
			v := r.Config
			selected = &v
		}
	}
	if selected == nil || selected.Slack.AppID != liveApp044 || selected.Slack.WorkspaceID != liveWorkspace044 {
		t.Fatal("live044 target identity differs from approved development integration")
	}
	route, err := selected.Route()
	storetest.Must(t, err)
	if !route.Allows(gateway.Message{AppID: liveApp044, ThreadKey: gateway.ThreadKey{WorkspaceID: liveWorkspace044, ChannelID: liveDM044}, Surface: gateway.SurfaceDirectMessage}) {
		t.Fatal("live044 configured DM route is disabled")
	}
	tokens, err := selected.LoadSlackTokens(ctx)
	if err != nil {
		t.Fatal("live044 credentials unavailable")
	}
	base := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	auth, err := sdk.New(tokens.Bot, sdk.OptionHTTPClient(base), sdk.OptionDebug(false)).AuthTestContext(ctx)
	if err != nil {
		t.Fatalf("live044 native authentication failed: %T", err)
	}
	if auth == nil || auth.TeamID != liveWorkspace044 || auth.BotID != "B0CH37FAYNR" || auth.UserID != "U0CH8AKT3V0" {
		t.Fatal("live044 authenticated bot differs from recorded development target")
	}
	return tokens.Bot, route, base
}

func TestLiveMarkdownRecovery044(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_LIVE_044") != "1" {
		t.Skip("opt-in synthetic Slack verification; see plan_044")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	token, route, base := authenticatedLiveTarget044(t, ctx)
	repo, err := filepath.Abs("../..")
	storetest.Must(t, err)
	parent := filepath.Join(repo, "_LOCAL/verification/plan_044")
	storetest.Must(t, os.MkdirAll(parent, 0700))
	dir, err := os.MkdirTemp(parent, "live-"+time.Now().UTC().Format("20060102-150405")+"-")
	storetest.Must(t, err)
	recorder := &liveRecorder044{base: base, dir: dir}
	api := sdk.New(token, sdk.OptionHTTPClient(recorder), sdk.OptionDebug(false))
	t.Logf("Live verification report: %s", dir)
	var results []*liveCase044
	binaryPath, err := os.Executable()
	storetest.Must(t, err)
	binary, err := os.Open(binaryPath)
	storetest.Must(t, err)
	binaryDigest := sha256.New()
	_, err = io.Copy(binaryDigest, binary)
	storetest.Must(t, err)
	storetest.Must(t, binary.Close())
	sdkVersion := "unobserved"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/slack-go/slack" {
				sdkVersion = dep.Version
				break
			}
		}
	}
	t.Cleanup(func() {
		_ = writeLiveJSON044(filepath.Join(dir, "summary.json"), map[string]any{"passed": !t.Failed(), "channel": liveDM044, "workspace": liveWorkspace044, "app": liveApp044, "cases": results, "message_posts": len(recorder.snapshot()), "test_binary_sha256": hex.EncodeToString(binaryDigest.Sum(nil)), "go_version": runtime.Version(), "slack_sdk_version": sdkVersion})
	})
	cases := []struct {
		name, source, rejection string
		legacy, withTail        bool
	}{
		{"legacy-b04", recoveryB04044(), "invalid_blocks", true, true},
		{"preventive-b04", recoveryB04044(), "", false, false},
		{"legacy-emoji", strings.Repeat("🙂 ", 3999) + "🙂", "msg_blocks_too_long", true, false},
		{"preventive-fenced-code", "```text\n" + strings.Repeat("### Literal code heading — preserve every line.\n", 400) + "```", "", false, false},
		{"preventive-table-101", recoveryTable044(101, 2), "", false, false},
		{"preventive-table-21-columns", recoveryTable044(2, 21), "", false, false},
		{"native-plain-literal-control", strings.Repeat("a", 2999) + "👩‍💻" + livePlainControlSuffix044, "", false, false},
	}
	for _, tc := range cases {
		if ctx.Err() != nil {
			t.Fatal("live044 deadline reached")
		}
		if !t.Run(tc.name, func(t *testing.T) {
			channel, thread, err := api.PostMessageContext(ctx, liveDM044, sdk.MsgOptionText("Plan 044 automated verification: "+tc.name+". Synthetic fixture; no Agently task.", false), sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl())
			if err != nil {
				t.Fatalf("live044 cannot confirm test thread: %T", err)
			}
			if channel != liveDM044 || thread == "" {
				t.Fatal("live044 unconfirmed root receipt")
			}
			f := newRecoveryFixture044(t, filepath.Join(t.TempDir(), "verification.sqlite"), liveApp044, liveWorkspace044, liveDM044, thread, "U0C5VTJT6JZ", gateway.SurfaceDirectMessage)
			record := &liveCase044{Name: tc.name, SourceFile: tc.name + ".source.md", Thread: thread, FirstCall: len(recorder.snapshot()) + 1, ExpectedRejection: tc.rejection}
			sourceHash := sha256.Sum256([]byte(tc.source))
			record.SourceSHA256 = hex.EncodeToString(sourceHash[:])
			results = append(results, record)
			storetest.Must(t, os.WriteFile(filepath.Join(dir, record.SourceFile), []byte(tc.source), 0600))
			t.Cleanup(func() {
				record.Passed = !t.Failed()
				record.LastCall = len(recorder.snapshot())
				status, e := f.store.Status(context.Background(), 200)
				if e == nil {
					record.Status = status
				}
				_ = writeLiveJSON044(filepath.Join(dir, tc.name+".json"), record)
			})
			parts := gateway.RenderMarkdown(tc.source)
			if tc.name == "native-plain-literal-control" {
				parts = gateway.RenderText(tc.source)
				if len(parts) != 1 {
					t.Fatal("literal control should fit one persisted plain part")
				}
			}
			if tc.legacy {
				parts = []gateway.ReplyPart{{Text: tc.source, Format: gateway.ReplyMarkdown}}
			}
			if tc.withTail {
				parts = append([]gateway.ReplyPart{{Text: "044 CONFIRMED PREFIX", Format: gateway.ReplyPlain}}, parts...)
				parts = append(parts, gateway.ReplyPart{Text: "044 ORIGINAL TAIL", Format: gateway.ReplyPlain})
			}
			record.JobIDs = append(record.JobIDs, f.complete(t, tc.name, tc.source, parts))
			if tc.withTail {
				record.JobIDs = append(record.JobIDs, f.complete(t, tc.name+"-next", "044 NEXT JOB", []gateway.ReplyPart{{Text: "044 NEXT JOB", Format: gateway.ReplyPlain}}))
			}
			zero := 0 // Keep the original direct-to-plain recovery control explicit.
			worker := gateway.DeliveryWorker{Store: f.store, Sender: &Sender{api: api, route: route}, MaxMarkdownSplitDepth: &zero}
			rejected, restartedAfterPlain := false, false
			for step := 0; step < 100; step++ {
				var unfinished int
				storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&unfinished))
				if unfinished == 0 {
					break
				}
				before := len(recorder.snapshot())
				worked, stepErr := worker.Step(ctx)
				var issue *gateway.DeliveryIssue
				if stepErr != nil && !errors.As(stepErr, &issue) {
					t.Fatalf("live044 native worker failed: %T", stepErr)
				}
				if issue != nil && issue.Reason != string(gateway.DeliveryOutcomeRejected) {
					t.Fatalf("live044 stopped after uncertain/local delivery outcome %q", issue.Reason)
				}
				if !worked {
					select {
					case <-ctx.Done():
						t.Fatal("live044 waiting expired")
					case <-time.After(time.Second):
					}
					continue
				}
				calls := recorder.snapshot()
				if len(calls) == before {
					t.Fatal("live044 unexpected local finalization instead of publication")
				}
				last := calls[len(calls)-1]
				if last.Truncated || last.ReadError != "" || last.TransportError != "" || last.HTTPStatus != 200 {
					t.Fatal("live044 stopped immediately after an incomplete or uncertain HTTP response")
				}
				var response struct {
					OK       bool   `json:"ok"`
					Error    string `json:"error"`
					Channel  string `json:"channel"`
					TS       string `json:"ts"`
					Warning  string `json:"warning"`
					Metadata struct {
						Warnings []string `json:"warnings"`
					} `json:"response_metadata"`
					Message struct {
						Thread string `json:"thread_ts"`
					} `json:"message"`
				}
				storetest.Must(t, json.Unmarshal(last.body, &response))
				if response.Warning != "" || len(response.Metadata.Warnings) != 0 {
					t.Fatalf("live044 stopped immediately after Slack warning %q", response.Warning)
				}
				if response.OK && (response.Channel != liveDM044 || response.TS == "" || response.Message.Thread != thread) {
					t.Fatal("live044 stopped immediately after an unconfirmed raw Slack receipt")
				}
				if !response.OK {
					if rejected || tc.rejection == "" || response.Error != tc.rejection {
						t.Fatalf("live044 unexpected Slack rejection %q", response.Error)
					}
					rejected = true
					f.reopen(t)
					worker.Store = f.store
					record.RestartCount++
				} else if _, plainErr := plainSectionsText044(last.Blocks); rejected && !restartedAfterPlain && plainErr == nil {
					f.reopen(t)
					worker.Store = f.store
					record.RestartCount++
					restartedAfterPlain = true
				}
			}
			var unfinished int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&unfinished))
			if unfinished != 0 {
				t.Fatal("live044 left unfinished or failed messages")
			}
			var canonical string
			storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", record.JobIDs[0]).Scan(&canonical))
			if canonical != tc.source {
				t.Fatal("live044 publication changed canonical backend text")
			}
			if tc.legacy && (!rejected || record.RestartCount != 2) {
				t.Fatal("live044 did not exercise actual Slack rejection and both durable restarts")
			}
			observed := recorder.snapshot()[record.FirstCall-1:]
			assertLiveCase044(t, tc.name, tc.source, thread, tc.legacy, tc.withTail, observed)
		}) {
			return
		} // stop on uncertainty; never blindly rerun a live case
	}
}

func assertLiveCase044(t *testing.T, name, source, thread string, legacy, withTail bool, calls []liveCall044) {
	t.Helper()
	var accepted []liveCall044
	for _, call := range calls {
		if call.Truncated || call.ReadError != "" || call.TransportError != "" || call.HTTPStatus != 200 {
			t.Fatal("live044 incomplete or uncertain HTTP observation")
		}
		var response struct {
			OK          bool `json:"ok"`
			Channel, TS string
			Warning     string
			Message     struct {
				Thread string            `json:"thread_ts"`
				Blocks []json.RawMessage `json:"blocks"`
			} `json:"message"`
		}
		storetest.Must(t, json.Unmarshal(call.body, &response))
		if !response.OK {
			continue
		}
		if response.Channel != liveDM044 || response.TS == "" || response.Message.Thread != thread || response.Warning != "" {
			t.Fatal("live044 receipt or warning requires investigation")
		}
		if len(response.Message.Blocks) > 50 {
			t.Fatal("live044 returned more than50blocks")
		}
		accepted = append(accepted, call)
	}
	if legacy {
		var body strings.Builder
		var acceptedText []string
		for _, call := range accepted {
			text := assertLivePlainSections044(t, call)
			acceptedText = append(acceptedText, text)
			if text == "044 CONFIRMED PREFIX" || text == "044 ORIGINAL TAIL" || text == "044 NEXT JOB" {
				continue
			}
			body.WriteString(html.UnescapeString(text))
			if name == "legacy-emoji" {
				if strings.Count(text, "🙂") != 2000 {
					t.Fatal("live044 legacy emoji part lost one of its2000emoji")
				}
				var response struct {
					Message struct {
						Text string `json:"text"`
					} `json:"message"`
				}
				storetest.Must(t, json.Unmarshal(call.body, &response))
				if strings.Count(response.Message.Text, ":slightly_smiling_face:") != 2000 {
					t.Fatal("live044 automatic accessibility fallback lost emoji content")
				}
			}
		}
		if body.String() != source {
			t.Fatal("live044 full plain fallback differs from rejected original")
		}
		if withTail {
			if len(acceptedText) < 4 || acceptedText[0] != "044 CONFIRMED PREFIX" || acceptedText[len(acceptedText)-2] != "044 ORIGINAL TAIL" || acceptedText[len(acceptedText)-1] != "044 NEXT JOB" {
				t.Fatal("live044 acknowledged prefix, unchanged tail or next job reordered")
			}
		}
		return
	}
	if name == "preventive-table-21-columns" {
		var body strings.Builder
		var displayed strings.Builder
		for _, call := range accepted {
			text := assertLivePlainSections044(t, call)
			body.WriteString(html.UnescapeString(text))
			var response struct {
				Message struct {
					Text string `json:"text"`
				} `json:"message"`
			}
			storetest.Must(t, json.Unmarshal(call.body, &response))
			displayed.WriteString(response.Message.Text)
		}
		if body.String() != source {
			t.Fatal("wide table lost columns")
		}
		if strings.Join(strings.Fields(displayed.String()), " ") != strings.Join(strings.Fields(source), " ") {
			t.Fatal("Slack's plain-text representation lost wide-table cells")
		}
		return
	}
	if name == "native-plain-literal-control" {
		if len(accepted) != 1 {
			t.Fatal("literal control unexpectedly changed publication count")
		}
		text := assertLivePlainSections044(t, accepted[0])
		if html.UnescapeString(text) != source {
			t.Fatal("native literal control lost original escaped text")
		}
		var request []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		}
		storetest.Must(t, json.Unmarshal(accepted[0].Blocks, &request))
		if len(request) != 2 || request[0].Text.Text != strings.Repeat("a", 2999) || !strings.HasPrefix(request[1].Text.Text, "👩‍💻") {
			t.Fatal("native plain wire cut split the boundary ZWJ grapheme")
		}
		var response struct {
			Message struct {
				Text string `json:"text"`
			} `json:"message"`
		}
		storetest.Must(t, json.Unmarshal(accepted[0].body, &response))
		accessible := html.UnescapeString(response.Message.Text)
		normalized := strings.Join(strings.Fields(accessible), " ")
		if !strings.Contains(normalized, strings.Join(strings.Fields(livePlainControlSuffix044), " ")) || !strings.HasPrefix(normalized, strings.Repeat("a", 2999)) {
			t.Fatal("automatic accessibility text lost the literal control source")
		}
		return
	}
	var rendered []map[string]any
	for _, call := range accepted {
		var response struct {
			Message struct {
				Blocks []map[string]any `json:"blocks"`
			} `json:"message"`
		}
		storetest.Must(t, json.Unmarshal(call.body, &response))
		rendered = append(rendered, response.Message.Blocks...)
	}
	if name == "preventive-b04" {
		if len(accepted) < 2 {
			t.Fatal("preventive B04 did not split")
		}
		var titles []string
		for _, b := range rendered {
			if b["type"] == "header" {
				text, _ := b["text"].(map[string]any)
				title, _ := text["text"].(string)
				titles = append(titles, title)
			}
		}
		if len(titles) != 25 {
			t.Fatal("preventive B04 lost a rendered heading")
		}
		for i, title := range titles {
			if title != fmt.Sprintf("Sekcja %d", i+1) {
				t.Fatal("preventive B04 changed heading order")
			}
		}
	} else if name == "preventive-table-101" {
		var cells []string
		for _, b := range rendered {
			if b["type"] != "table" {
				continue
			}
			rows, _ := b["rows"].([]any)
			if len(rows) > 100 {
				t.Fatal("table exceeded100rows")
			}
			for _, row := range rows {
				columns, _ := row.([]any)
				if len(columns) > 20 {
					t.Fatal("table exceeded20columns")
				}
				for _, cell := range columns {
					walkLiveText044(cell, func(s string) { cells = append(cells, s) })
				}
			}
		}
		joined := "\n" + strings.Join(cells, "\n") + "\n"
		for row := 1; row <= 100; row++ {
			for column := 1; column <= 2; column++ {
				if strings.Count(joined, fmt.Sprintf("\nR%03dC%02d\n", row, column)) != 1 {
					t.Fatalf("rendered table lost/duplicated row%d column%d", row, column)
				}
			}
		}
	} else if name == "preventive-fenced-code" {
		var codes []string
		walkLive044(rendered, func(m map[string]any) {
			if m["type"] == "header" {
				t.Error("code content became real headings")
			}
			if m["type"] == "rich_text_preformatted" {
				var text strings.Builder
				walkLiveText044(m, func(s string) { text.WriteString(s) })
				codes = append(codes, text.String())
			}
		})
		joined := strings.Join(codes, "\n")
		if strings.Count(joined, "### Literal code heading — preserve every line.") != 400 {
			t.Fatal("fenced code lost or duplicated content")
		}
	}
}

const livePlainControlSuffix044 = "\r\nLiteral <>& | &amp; | &#128578;\r\nMention <@U_SYNTHETIC_044> <#C_SYNTHETIC_044>\r\nURL https://example.test/path?a=1&b=2\r\n"

func assertLivePlainSections044(t *testing.T, call liveCall044) string {
	t.Helper()
	if call.TextPresent || call.Text != "" || call.Markdown != "false" || call.Parse != "none" {
		t.Fatal("live044 native plain sections supplied top-level text or enabled parsing")
	}
	wire, err := plainSectionsText044(call.Blocks)
	storetest.Must(t, err)
	var response struct {
		Message struct {
			Text   string          `json:"text"`
			Blocks json.RawMessage `json:"blocks"`
		} `json:"message"`
	}
	storetest.Must(t, json.Unmarshal(call.body, &response))
	displayed, err := plainSectionsText044(response.Message.Blocks)
	storetest.Must(t, err)
	if displayed != wire {
		t.Fatal("live044 returned plain sections lost or changed persisted escaped text")
	}
	if response.Message.Text == "" {
		t.Fatal("live044 automatic accessibility text is missing")
	}
	return wire
}

func walkLive044(value any, visit func(map[string]any)) {
	switch v := value.(type) {
	case map[string]any:
		visit(v)
		for _, child := range v {
			walkLive044(child, visit)
		}
	case []map[string]any:
		for _, child := range v {
			walkLive044(child, visit)
		}
	case []any:
		for _, child := range v {
			walkLive044(child, visit)
		}
	}
}
func walkLiveText044(value any, visit func(string)) {
	walkLive044(value, func(m map[string]any) {
		if m["type"] == "text" || m["type"] == "raw_text" {
			if text, ok := m["text"].(string); ok {
				visit(text)
			}
		}
	})
}
