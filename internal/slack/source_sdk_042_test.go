package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// These are the 14 wire shapes compared during the SDK upgrade audit. Keep the
// native decoder in the path: the gateway's normalizer intentionally does not
// validate every block or optional message field itself.
func TestNativeSDK042EventCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name              string
		extra             string
		wantError         bool
		wantFiles         int
		wantBlockType     string
		wantUnknownFields bool
	}{
		{name: "normal_message", extra: `{}`},
		{name: "normal_app_mention", extra: `{"type":"app_mention","channel":"C","channel_type":"channel","text":"<@UBOT> synthetic"}`},
		{name: "valid_rich_text", extra: `{"blocks":[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"synthetic"}]}]}]}`, wantBlockType: "*slack.RichTextBlock"},
		{name: "valid_markdown", extra: `{"blocks":[{"type":"markdown","text":"### Synthetic\n\nBody"}]}`, wantBlockType: "*slack.MarkdownBlock"},
		{name: "valid_file_share", extra: `{"subtype":"file_share","files":[{"id":"F_SYNTHETIC","name":"synthetic.txt","mimetype":"text/plain","size":123}]}`, wantFiles: 1},
		{name: "app_mention_rich_text", extra: `{"type":"app_mention","channel":"C","channel_type":"channel","blocks":[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"synthetic"}]}]}]}`, wantBlockType: "*slack.RichTextBlock"},
		{name: "app_mention_file_share", extra: `{"type":"app_mention","channel":"C","channel_type":"channel","files":[{"id":"F_SYNTHETIC","name":"synthetic.txt","mimetype":"text/plain","size":123}]}`, wantFiles: 1},
		{name: "display_as_bot_false", extra: `{"display_as_bot":false}`},
		{name: "display_as_bot_null", extra: `{"display_as_bot":null}`},
		{name: "malformed_input", extra: `{"blocks":[{"type":"input","block_id":"x","label":{"type":"plain_text","text":"Synthetic"},"element":{"type":"plain_text_input","multiline":"bad"}}]}`, wantError: true},
		{name: "malformed_auth_provider", extra: `{"blocks":[{"type":"auth_provider","name":42}]}`, wantError: true},
		{name: "malformed_display_as_bot", extra: `{"display_as_bot":"false"}`, wantError: true},
		{name: "future_unknown_block", extra: `{"blocks":[{"type":"synthetic_future_block","synthetic_extra":{"keep":true}}]}`, wantBlockType: "*slack.UnknownBlock", wantUnknownFields: true},
		{name: "auth_provider_unknown_field", extra: `{"blocks":[{"type":"auth_provider","value":"synthetic","name":{"type":"plain_text","text":"Synthetic"},"is_connected":false,"synthetic_extra":{"keep":true}}]}`, wantBlockType: "*slack.AuthProviderBlock"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := sdkEventPayload042(t, tc.extra)
			parsed, err := slackevents.ParseEvent(data, slackevents.OptionNoVerifyToken())
			if tc.wantError {
				if err == nil {
					t.Fatal("native SDK accepted a malformed known field")
				}
				return
			}
			if err != nil {
				t.Fatalf("native SDK rejected an audited event shape: %v", err)
			}
			var files []sdk.File
			var blocks sdk.Blocks
			switch event := parsed.InnerEvent.Data.(type) {
			case *slackevents.MessageEvent:
				if event.Message == nil || event.Channel != "D" || event.User != "U1" {
					t.Fatal("native message projection lost its identity")
				}
				files, blocks = event.Message.Files, event.Blocks
			case *slackevents.AppMentionEvent:
				if event.Channel != "C" || event.User != "U1" {
					t.Fatal("native mention projection lost its identity")
				}
				files, blocks = event.Files, event.Blocks
			default:
				t.Fatalf("unexpected native event type %T", parsed.InnerEvent.Data)
			}
			if len(files) != tc.wantFiles || len(files) > 0 && files[0].ID != "F_SYNTHETIC" {
				t.Fatalf("native file projection changed: %+v", files)
			}
			if tc.wantBlockType == "" {
				if len(blocks.BlockSet) != 0 {
					t.Fatal("native parser invented blocks")
				}
				return
			}
			if len(blocks.BlockSet) != 1 || fmt.Sprintf("%T", blocks.BlockSet[0]) != tc.wantBlockType {
				t.Fatalf("native block type changed: %+v", blocks.BlockSet)
			}
			if tc.wantUnknownFields {
				encoded, err := json.Marshal(blocks.BlockSet[0])
				if err != nil || !strings.Contains(string(encoded), `"synthetic_extra":{"keep":true}`) {
					t.Fatal("native unknown-block fallback discarded its fields")
				}
			}
		})
	}
}

func sdkEventPayload042(t *testing.T, extra string) []byte {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(extra), &fields); err != nil {
		t.Fatal(err)
	}
	return dmPayload(func(_, event map[string]any) {
		for key, value := range fields {
			event[key] = value
		}
	})
}

// Exercise the native Socket Mode parser before Source. A rejected known field
// must reach the existing bad-message path, be ACKed without admission, and not
// prevent the next valid envelope from being admitted and ACKed on this socket.
func TestNativeSocket042MalformedKnownFieldsAreACKedWithoutAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	malformed := []string{
		`{"display_as_bot":"false"}`,
		`{"blocks":[{"type":"auth_provider","name":42}]}`,
		`{"blocks":[{"type":"input","block_id":"x","label":{"type":"plain_text","text":"Synthetic"},"element":{"type":"plain_text_input","multiline":"bad"}}]}`,
	}
	frames := make([][]byte, len(malformed))
	for i, extra := range malformed {
		frames[i] = sdkEventPayload042(t, extra)
	}
	var accepted, connections atomic.Int32
	serverErrors := make(chan error, 1)
	finished := make(chan struct{}, 1)
	report := func(err error) {
		select {
		case serverErrors <- err:
		default:
		}
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "https://api.slack.com" }}
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/apps.connections.open" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(server.URL, "http") + "/socket"})
			return
		}
		if r.URL.Path != "/socket" {
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			report(err)
			return
		}
		defer conn.Close()
		connections.Add(1)
		_ = conn.SetReadDeadline(time.Now().Add(8 * time.Second))
		if err := conn.WriteJSON(map[string]any{"type": "hello", "connection_info": map[string]any{"app_id": "A"}}); err != nil {
			report(err)
			return
		}
		writeAndACK := func(id string, data []byte, wantAccepted int32) bool {
			if err := conn.WriteJSON(map[string]any{"type": "events_api", "envelope_id": id, "payload": json.RawMessage(data)}); err != nil {
				report(err)
				return false
			}
			var ack struct {
				EnvelopeID string `json:"envelope_id"`
			}
			if err := conn.ReadJSON(&ack); err != nil {
				report(err)
				return false
			}
			if ack.EnvelopeID != id || accepted.Load() != wantAccepted {
				report(fmt.Errorf("ACK/admission mismatch: envelope=%s want=%s accepted=%d want=%d", ack.EnvelopeID, id, accepted.Load(), wantAccepted))
				return false
			}
			return true
		}
		for i, frame := range frames {
			if !writeAndACK(fmt.Sprintf("malformed-%d", i), frame, int32(i)) {
				return
			}
			valid := dmPayload(func(callback, event map[string]any) {
				callback["event_id"] = fmt.Sprintf("valid-%d", i)
				event["text"] = "valid event after native rejection"
			})
			if !writeAndACK(fmt.Sprintf("valid-%d", i), valid, int32(i+1)) {
				return
			}
		}
		finished <- struct{}{}
		_, _, _ = conn.ReadMessage() // Native cancellation closes the socket.
	}))
	var logs bytes.Buffer
	api := sdk.New("xoxb-synthetic-sdk042", sdk.OptionAppLevelToken("xapp-synthetic-sdk042"), sdk.OptionAPIURL(server.URL+"/"), sdk.OptionHTTPClient(server.Client()), sdk.OptionDebug(false))
	source := Source{session: sdkSession{socketmode.New(api, socketmode.OptionDebug(false))}, route: dmRoute(t), botUserID: "UBOT", log: slog.New(slog.NewTextHandler(&logs, nil))}
	done := make(chan error, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		done <- source.Run(ctx, sinkFunc(func(_ context.Context, m gateway.Message) (gateway.AcceptResult, error) {
			if !strings.HasPrefix(m.EventID, "valid-") || m.Text != "valid event after native rejection" || m.Surface != gateway.SurfaceDirectMessage {
				return gateway.AcceptResult{}, fmt.Errorf("malformed event reached intake or valid projection changed")
			}
			accepted.Add(1)
			return gateway.AcceptResult{Accepted: true}, nil
		}), func() {})
	}()
	defer func() {
		cancel()
		select {
		case <-joined:
		case <-time.After(3 * time.Second):
			t.Error("Source/SDK did not join after cancellation")
		}
		server.Close()
	}()
	select {
	case err := <-serverErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("native rejection/ACK test timed out")
	case <-finished:
	}
	if accepted.Load() != int32(len(malformed)) || connections.Load() != 1 {
		t.Fatalf("SDK did not continue on the same connection: accepted=%d connections=%d", accepted.Load(), connections.Load())
	}
	// The native failure carries its original payload; Source must only emit its
	// existing bounded ignored reason, not the SDK error or raw event.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Source/SDK did not complete after native fixture ACKs")
	}
	if strings.Count(logs.String(), "reason=malformed_or_unsupported_payload") != len(malformed) || strings.Contains(logs.String(), "multiline") || strings.Contains(logs.String(), "display_as_bot") || strings.Contains(logs.String(), "auth_provider") {
		t.Fatalf("bad-message handling lost its reason or exposed native payloads: %s", logs.String())
	}
}
