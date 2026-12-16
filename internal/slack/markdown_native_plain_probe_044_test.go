package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Bounded research of existing native SDK/TextObject behavior. It deliberately
// does not change Sender or the durable format contract. Approved scope: one
// new test root and at most four specimen POSTs in the same fixed dev DM.
func TestLiveNativePlainTextProbe044(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_PLAIN_PROBE_044") != "1" {
		t.Skip("explicitly authorized native plaintext research only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	home, err := os.UserHomeDir()
	storetest.Must(t, err)
	cfg, err := config.Load(filepath.Join(home, ".slack-ai-gateway/config/config_5_user_oauth_ready.yaml"))
	if err != nil {
		t.Fatal("probe044 config unavailable")
	}
	topology, err := cfg.Topology()
	if err != nil {
		t.Fatal("probe044 invalid config")
	}
	var selected *config.Config
	for _, entry := range topology {
		if entry.Name == "steward-dm" {
			copy := entry.Config
			selected = &copy
		}
	}
	if selected == nil || selected.Slack.AppID != liveApp044 || selected.Slack.WorkspaceID != liveWorkspace044 {
		t.Fatal("probe044 refused changed target")
	}
	base := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	parent, err := filepath.Abs("../../_LOCAL/verification/plan_044")
	storetest.Must(t, err)
	storetest.Must(t, os.MkdirAll(parent, 0700))
	dir, err := os.MkdirTemp(parent, "plain-probe-"+time.Now().UTC().Format("20060102-150405")+"-")
	storetest.Must(t, err)
	t.Logf("Native plaintext probe: %s", dir)
	texts := []string{strings.Repeat("🙂 ", 1500), strings.Repeat("🙂 ", 500)}
	var blocks []sdk.Block
	for _, text := range texts {
		object := sdk.NewTextBlockObject("plain_text", text, false, false)
		storetest.Must(t, object.Validate())
		blocks = append(blocks, sdk.NewSectionBlock(object, nil, nil))
	}
	encoded, err := json.Marshal(blocks)
	storetest.Must(t, err)
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "native-blocks.json"), encoded, 0600))
	// Public schema validation, no token and no chat publication.
	validateRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://slack.com/api/blocks.validate", strings.NewReader(url.Values{"blocks": []string{string(encoded)}}.Encode()))
	storetest.Must(t, err)
	validateRequest.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	validation, err := base.Do(validateRequest)
	if err != nil {
		t.Fatalf("probe044 public validation transport error: %T", err)
	}
	validationBody, err := io.ReadAll(io.LimitReader(validation.Body, 4<<20))
	validation.Body.Close()
	storetest.Must(t, err)
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "public-validation.json"), validationBody, 0600))
	var valid struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	storetest.Must(t, json.Unmarshal(validationBody, &valid))
	if validation.StatusCode != 200 || !valid.OK {
		t.Fatalf("probe044 public native-block validation failed: code=%q http=%d", valid.Error, validation.StatusCode)
	}
	tokens, err := selected.LoadSlackTokens(ctx)
	if err != nil {
		t.Fatal("probe044 credentials unavailable")
	}
	auth, err := sdk.New(tokens.Bot, sdk.OptionHTTPClient(base)).AuthTestContext(ctx)
	if err != nil {
		t.Fatalf("probe044 authentication failed: %T", err)
	}
	if auth == nil || auth.TeamID != liveWorkspace044 || auth.BotID != "B0CH37FAYNR" || auth.UserID != "U0CH8AKT3V0" {
		t.Fatal("probe044 refused changed bot")
	}
	recorder := &liveRecorder044{base: base, dir: dir}
	api := sdk.New(tokens.Bot, sdk.OptionHTTPClient(recorder), sdk.OptionDebug(false))
	var result []map[string]any
	t.Cleanup(func() {
		_ = writeLiveJSON044(filepath.Join(dir, "summary.json"), map[string]any{"passed": !t.Failed(), "message_posts": len(recorder.snapshot()), "cases": result})
	})
	post := func(name string, options ...sdk.MsgOption) (string, string) {
		t.Helper()
		if len(recorder.snapshot()) >= 5 {
			t.Fatal("probe044 explicit five-POST budget exhausted")
		}
		channel, ts, err := api.PostMessageContext(ctx, liveDM044, options...)
		if err != nil {
			t.Fatalf("probe044 native SDK returned uncertainty: %T", err)
		}
		if channel != liveDM044 || ts == "" {
			t.Fatal("probe044 unconfirmed receipt")
		}
		calls := recorder.snapshot()
		last := calls[len(calls)-1]
		if last.Truncated || last.ReadError != "" || last.TransportError != "" || last.HTTPStatus != 200 {
			t.Fatal("probe044 incomplete or uncertain HTTP result")
		}
		var response map[string]any
		storetest.Must(t, json.Unmarshal(last.body, &response))
		if response["ok"] != true || response["channel"] != liveDM044 || response["ts"] != ts {
			t.Fatal("probe044 raw receipt disagrees with native SDK")
		}
		message, _ := response["message"].(map[string]any)
		if thread, _ := message["thread_ts"].(string); last.Thread != "" && thread != last.Thread {
			t.Fatal("probe044 wrong raw reply thread")
		}
		warning, _ := response["warning"].(string)
		if warning != "" && warning != "message_truncated" {
			t.Fatalf("probe044 unexpected warning %q", warning)
		}
		returnedText, _ := message["text"].(string)
		var sectionText strings.Builder
		var sections, emojiNodes int
		walkLive044(message["blocks"], func(m map[string]any) {
			if m["type"] == "section" {
				sections++
				text, _ := m["text"].(map[string]any)
				s, _ := text["text"].(string)
				sectionText.WriteString(s)
			}
			if m["type"] == "emoji" {
				emojiNodes++
			}
		})
		result = append(result, map[string]any{"name": name, "call": len(calls), "warning": warning, "top_level_text_runes": len([]rune(returnedText)), "top_level_text_emoji": strings.Count(returnedText, "🙂"), "top_level_text_aliases": strings.Count(returnedText, ":slightly_smiling_face:"), "sections": sections, "section_text_runes": len([]rune(sectionText.String())), "section_emoji": strings.Count(sectionText.String(), "🙂"), "section_full_source_equal": sectionText.String() == strings.Join(texts, ""), "rich_text_emoji_nodes": emojiNodes, "split_message_timestamps": response["split_message_timestamps"], "response_file": last.Response})
		return channel, ts
	}
	common := []sdk.MsgOption{sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl()}
	_, thread := post("root", append(append([]sdk.MsgOption{}, common...), sdk.MsgOptionText("Plan 044 bounded native plaintext/emoji research. Four synthetic specimens maximum.", false))...)
	withThread := append(append([]sdk.MsgOption{}, common...), sdk.MsgOptionTS(thread))
	post("native_sections_emoji_false_omitted_text", append(append([]sdk.MsgOption{}, withThread...), sdk.MsgOptionBlocks(blocks...))...)
	post("native_sections_emoji_false_short_text", append(append([]sdk.MsgOption{}, withThread...), sdk.MsgOptionBlocks(blocks...), sdk.MsgOptionText("Native plain text; full specimen in two sections.", false))...)
	for _, runes := range []int{1000, 300} {
		post(fmt.Sprintf("no_blocks_%d_runes", runes), append(append([]sdk.MsgOption{}, withThread...), sdk.MsgOptionText(strings.Repeat("🙂 ", runes/2), false))...)
	}
}
