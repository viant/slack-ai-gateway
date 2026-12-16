package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestPlainResponse044NativeSectionsPreservePersistedContent(t *testing.T) {
	for _, source := range []string{
		strings.Repeat("🙂 ", 2000),
		strings.Repeat("ą", 2999) + "<&> &amp; &lt; &#128578; :smile: <@U123> <!here> @everyone\r\n**literal** [link](https://example.org?q=1&next=2)",
		strings.Repeat("x", 2997) + "<&>tail",
		strings.Repeat("x", 2999) + "👩‍💻a\u0301tail",
		strings.Repeat(" ", 4000) + "end", // interior durable parts can contain only whitespace
		"\t\r\nstart\n" + strings.Repeat("&<>🙂", 700) + "\nend\t\r\n",
	} {
		for _, kind := range []string{gateway.DeliveryResponse, gateway.DeliveryResponseTruncated} {
			t.Run(fmt.Sprintf("%s/%d/%x", kind, utf8.RuneCountInString(source), []rune(source)[0]), func(t *testing.T) {
				parts := gateway.RenderText(source)
				var mu sync.Mutex
				var sent []string
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if err := r.ParseForm(); err != nil {
						t.Error(err)
						return
					}
					text, err := plainResponseWire044(r.Form)
					if err != nil {
						t.Error(err)
						return
					}
					if r.URL.Path != "/chat.postMessage" || r.Form.Get("channel") != "C" || r.Form.Get("thread_ts") != "1.000001" || r.Form.Get("unfurl_links") != "false" || r.Form.Get("unfurl_media") != "false" || r.Form.Get("reply_broadcast") == "true" || r.Form.Get("link_names") == "1" {
						t.Error("plain response changed destination or enabled automatic expansion")
					}
					var blocks sdk.Blocks
					if err := json.Unmarshal([]byte(r.Form.Get("blocks")), &blocks); err != nil {
						t.Error(err)
						return
					}
					for _, block := range blocks.BlockSet {
						section, ok := block.(*sdk.SectionBlock)
						if !ok || section.Text == nil {
							t.Error("plain response did not use native sections")
							return
						}
						if err := section.Text.Validate(); err != nil {
							t.Error(err)
							return
						}
					}
					mu.Lock()
					sent = append(sent, text)
					n := len(sent)
					mu.Unlock()
					fmt.Fprintf(w, `{"ok":true,"channel":"C","ts":"2.%06d"}`, n)
				}))
				defer server.Close()
				sender := Sender{api: sdk.New("xoxb-test", sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}
				for i, part := range parts {
					_, err := sender.Send(context.Background(), gateway.SlackOutgoingMessage{
						ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "C", RootTS: "1.000001"},
						Kind:      kind, Format: part.Format, Text: part.Text,
					})
					if err != nil {
						t.Fatal(err)
					}
					mu.Lock()
					preserved := len(sent) == i+1 && sent[i] == part.Text
					mu.Unlock()
					if !preserved {
						t.Fatal("wire split lost, replaced or double-escaped a persisted part")
					}
				}
				mu.Lock()
				restored := html.UnescapeString(strings.Join(sent, ""))
				mu.Unlock()
				if restored != source {
					t.Fatal("native sections did not preserve the complete literal source")
				}
			})
		}
	}
}

func TestPlainResponse044TechnicalMessagesKeepNativeText(t *testing.T) {
	for _, kind := range []string{"", gateway.DeliveryAuthenticationNotice, gateway.DeliveryIntegrationNotice, gateway.DeliveryFailureNotice} {
		t.Run(kind, func(t *testing.T) {
			const text = "Use !account login. &lt;literal&gt;"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					t.Error(err)
					return
				}
				if r.Form.Get("text") != text || r.Form.Get("blocks") != "" {
					t.Error("technical plain message changed wire format")
				}
				fmt.Fprint(w, `{"ok":true,"channel":"C","ts":"2.000001"}`)
			}))
			defer server.Close()
			sender := Sender{api: sdk.New("xoxb-test", sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client())), route: testRoute}
			_, err := sender.Send(context.Background(), gateway.SlackOutgoingMessage{
				ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "C", RootTS: "1.000001"},
				Kind:      kind, Format: gateway.ReplyPlain, Text: text,
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
