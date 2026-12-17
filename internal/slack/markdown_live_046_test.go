package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Explicitly authorized development DM only. The source is a local saved
// regression fixture, never a new backend/LLM request or production database.
func TestLiveMarkdownRecovery046(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_LIVE_046") != "1" {
		t.Skip("opt-in: plan 046 development DM verification")
	}
	sourceBytes, err := os.ReadFile(os.Getenv("SLACK_AI_GATEWAY_LIVE_046_SOURCE"))
	if err != nil || len(sourceBytes) == 0 {
		t.Fatal("live046 requires a nonempty local regression source")
	}
	source := string(sourceBytes)
	if _, ok := gateway.SplitMarkdown(source); !ok {
		t.Fatal("live046 source must support the approved binary Markdown recovery")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	token, route, base := authenticatedLiveTarget044(t, ctx)
	repo, err := filepath.Abs("../..")
	storetest.Must(t, err)
	parent := filepath.Join(repo, "_LOCAL/verification/plan_046")
	storetest.Must(t, os.MkdirAll(parent, 0700))
	dir, err := os.MkdirTemp(parent, "live-"+time.Now().UTC().Format("20060102-150405")+"-")
	storetest.Must(t, err)
	storetest.Must(t, os.WriteFile(filepath.Join(dir, "source.md"), sourceBytes, 0600))
	recorder := &liveRecorder044{base: base, dir: dir}
	api := sdk.New(token, sdk.OptionHTTPClient(recorder), sdk.OptionDebug(false))
	t.Logf("Live verification report: %s", dir)
	t.Cleanup(func() {
		_ = writeLiveJSON044(filepath.Join(dir, "summary.json"), map[string]any{
			"passed": !t.Failed(), "channel": liveDM044, "workspace": liveWorkspace044, "app": liveApp044,
			"message_posts": len(recorder.snapshot()),
		})
	})
	for _, limit := range []int{gateway.DefaultMarkdownMaxSplitDepth, 0} {
		if !t.Run(fmt.Sprintf("depth%d", limit), func(t *testing.T) {
			channel, thread, err := api.PostMessageContext(ctx, liveDM044,
				sdk.MsgOptionText(fmt.Sprintf("Plan 046 automated verification, split depth %d. Saved fixture; no Agently task.", limit), false),
				sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false), sdk.MsgOptionDisableLinkUnfurl(), sdk.MsgOptionDisableMediaUnfurl())
			if err != nil || channel != liveDM044 || thread == "" {
				t.Fatalf("live046 unconfirmed test root receipt: %T", err)
			}
			f := newRecoveryFixture044(t, filepath.Join(dir, fmt.Sprintf("depth%d.sqlite", limit)), liveApp044, liveWorkspace044, liveDM044, thread, "U0C5VTJT6JZ", gateway.SurfaceDirectMessage)
			const link = "[View full response](https://example.test/conversation/046-verification)"
			parts := []gateway.ReplyPart{{Text: link, Format: gateway.ReplyMarkdown}}
			parts = append(parts, gateway.RenderMarkdown(source)...)
			if len(parts) != 2 {
				t.Fatal("live046 fixture must fit preventive limits before its server-side rejection")
			}
			jobID := f.complete(t, fmt.Sprintf("live046-depth%d", limit), source, parts)
			worker := gateway.DeliveryWorker{Store: f.store, Sender: &Sender{api: api, route: route}, MaxMarkdownSplitDepth: &limit}
			var delivered strings.Builder
			rejected, markdownAccepted, plainAccepted, links := 0, 0, 0, 0
			first := len(recorder.snapshot())
			var acceptedBlocks []int
			for step := 0; step < 24; step++ {
				var remaining int
				storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&remaining))
				if remaining == 0 {
					break
				}
				before := len(recorder.snapshot())
				worked, e := worker.Step(ctx)
				var issue *gateway.DeliveryIssue
				if !worked || e != nil && !errors.As(e, &issue) {
					t.Fatalf("live046 unexpected delivery result: worked=%t error=%T", worked, e)
				}
				calls := recorder.snapshot()
				if len(calls) != before+1 {
					t.Fatal("live046 expected one native publication per step")
				}
				call := calls[len(calls)-1]
				var response struct {
					OK                          bool `json:"ok"`
					Error, Warning, Channel, TS string
					Metadata                    struct {
						Warnings []string `json:"warnings"`
					} `json:"response_metadata"`
					Message struct {
						Thread string            `json:"thread_ts"`
						Blocks []json.RawMessage `json:"blocks"`
					} `json:"message"`
				}
				storetest.Must(t, json.Unmarshal(call.body, &response))
				if call.HTTPStatus != 200 || call.Truncated || call.ReadError != "" || call.TransportError != "" || response.Warning != "" || len(response.Metadata.Warnings) > 0 {
					t.Fatal("live046 stopped after an incomplete response or native warning")
				}
				if !response.OK {
					if rejected != 0 || !gateway.MarkdownRejection(response.Error) {
						t.Fatalf("live046 unexpected rejection: %q", response.Error)
					}
					rejected++
					// Exercise actual close/reopen after the committed replacement.
					f.reopen(t)
					worker.Store = f.store
					continue
				}
				if response.Channel != liveDM044 || response.TS == "" || response.Message.Thread != thread {
					t.Fatal("live046 unconfirmed destination receipt")
				}
				acceptedBlocks = append(acceptedBlocks, len(response.Message.Blocks))
				var kinds []struct{ Type string }
				storetest.Must(t, json.Unmarshal(call.Blocks, &kinds))
				if len(kinds) == 1 && kinds[0].Type == "markdown" {
					var blocks []struct{ Text string }
					storetest.Must(t, json.Unmarshal(call.Blocks, &blocks))
					if blocks[0].Text == link {
						if before != first {
							t.Fatal("live046 link was repeated or arrived after response content")
						}
						links++
					} else {
						markdownAccepted++
						delivered.WriteString(blocks[0].Text)
					}
				} else {
					plain, e := plainSectionsText044(call.Blocks)
					storetest.Must(t, e)
					plainAccepted++
					delivered.WriteString(html.UnescapeString(plain))
				}
			}
			var remaining, splits, fallbacks int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE slack_delivery_state NOT IN ('delivered','skipped')").Scan(&remaining))
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt WHERE decision='markdown_split'").Scan(&splits))
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt WHERE decision='plain_fallback'").Scan(&fallbacks))
			if remaining != 0 || rejected != 1 || links != 1 || delivered.String() != source {
				t.Fatalf("live046 incomplete or changed response: pending=%d rejected=%d links=%d", remaining, rejected, links)
			}
			if limit == 0 && (splits != 0 || fallbacks != 1 || plainAccepted == 0 || markdownAccepted != 0) ||
				limit != 0 && (splits != 1 || fallbacks != 0 || markdownAccepted != 2 || plainAccepted != 0) {
				t.Fatalf("live046 wrong recovery path: split=%d fallback=%d markdown=%d plain=%d", splits, fallbacks, markdownAccepted, plainAccepted)
			}
			storetest.Must(t, writeLiveJSON044(filepath.Join(dir, fmt.Sprintf("depth%d.json", limit)), map[string]any{
				"passed": !t.Failed(), "thread": thread, "job_id": jobID, "split_limit": limit,
				"split_events": splits, "plain_fallback_events": fallbacks, "rejected_posts": rejected,
				"markdown_body_posts": markdownAccepted, "plain_body_posts": plainAccepted,
				"link_posts": links, "actual_accepted_block_counts": acceptedBlocks,
			}))
		}) {
			break // Stop before another case after any unexpected native result.
		}
	}
}
