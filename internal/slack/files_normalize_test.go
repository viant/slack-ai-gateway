package slack

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestFileShareNormalizationPreservesOnlyDurableFileMetadata(t *testing.T) {
	for _, surface := range []string{"dm", "channel"} {
		for _, subtype := range []string{"", "file_share"} {
			t.Run(surface+"/"+subtype, func(t *testing.T) {
				makePayload, route := payload, testRoute
				if surface == "dm" {
					makePayload, route = dmPayload, dmRoute(t)
				}
				data := makePayload(func(_, e map[string]any) {
					e["subtype"] = subtype
					e["files"] = []any{
						map[string]any{"id": "F2", "name": "kot Żółć.jpeg", "mimetype": "image/jpeg", "size": 123, "url_private": "https://private-file-canary.slack.com/file", "url_private_download": "https://private-file-canary.slack.com/download"},
						map[string]any{"id": "F1", "file_access": "check_file_info"},
						map[string]any{"id": "F2", "name": "duplicate.jpeg", "size": 456},
					}
				})
				m, reason := normalize(data, route, "UBOT")
				if reason != "" || !m.HasAttachments || len(m.Files) != 2 || m.Files[0].ID != "F2" || m.Files[1].ID != "F1" || m.Files[0].Name != "kot Żółć.jpeg" || m.Files[0].MIMEType != "image/jpeg" || m.Files[0].SizeBytes == nil || *m.Files[0].SizeBytes != 123 || m.Files[1].SizeBytes != nil {
					t.Fatalf("file metadata or order lost: %+v reason=%s", m.Files, reason)
				}
				encoded, err := json.Marshal(m)
				if err != nil || strings.Contains(string(encoded), "private-file-canary") {
					t.Fatal("private download URL retained in durable message")
				}
			})
		}
	}
}

func TestFileNormalizationKeepsMalformedMarkersAndIgnoresUnfurls(t *testing.T) {
	route := dmRoute(t)
	m, reason := normalize(dmPayload(func(_, e map[string]any) {
		e["subtype"] = "file_share"
		e["text"] = ""
		e["files"] = []any{nil, "malformed", map[string]any{"id": "F1", "size": -1}, map[string]any{"id": "F2", "size": "unknown"}, map[string]any{"id": "F3"}}
	}), route, "UBOT")
	if reason != "" || !m.HasAttachments || m.Text != "" || !reflect.DeepEqual(m.Files, []gateway.SlackFile{{}, {ID: "F3"}}) {
		t.Fatalf("malformed or file-only message was dropped: %+v reason=%s", m, reason)
	}
	m, reason = normalize(dmPayload(func(_, e map[string]any) {
		e["attachments"] = []any{map[string]any{"title": "Link preview", "image_url": "https://example.test/image.jpeg"}}
	}), route, "UBOT")
	if reason != "" || m.HasAttachments || len(m.Files) != 0 || m.Text != "hello <world>" {
		t.Fatal("rich link preview was treated as an uploaded file")
	}
}

func TestFileShareWithoutFileMetadataNeverSubmitsTextAlone(t *testing.T) {
	for _, surface := range []string{"dm", "channel"} {
		for _, metadata := range []string{"missing", "empty", "null"} {
			t.Run(surface+"/"+metadata, func(t *testing.T) {
				makePayload, route := payload, testRoute
				var policy gateway.AccessPolicy = storetest.Policy("A", "T", "shared", "C")
				if surface == "dm" {
					makePayload, route = dmPayload, dmRoute(t)
					policy = gateway.ConfiguredPolicy{Route: route, PrincipalID: "shared", Directory: dmAccessDirectory{}}
				}
				m, reason := normalize(makePayload(func(_, e map[string]any) {
					e["subtype"] = "file_share"
					if metadata == "empty" {
						e["files"] = []any{}
					} else if metadata == "null" {
						e["files"] = nil
					}
				}), route, "UBOT")
				if reason != "" || !m.HasAttachments || !reflect.DeepEqual(m.Files, []gateway.SlackFile{{}}) || strings.TrimSpace(m.Text) == "" {
					t.Fatalf("file_share lost its attachment intent: %+v reason=%s", m, reason)
				}
				s := testStore(t)
				admission, err := (gateway.Intake{Store: s, Route: route}).Accept(t.Context(), m)
				storetest.Must(t, err)
				if !admission.Accepted {
					t.Fatal("missing metadata did not reach durable intake for feedback")
				}
				backend := &dmAccessBackend{}
				worked, err := (gateway.Worker{Store: s, Policy: policy, Clients: backend, AgentID: "test"}).Step(t.Context())
				storetest.Must(t, err)
				if !worked || backend.creates != 0 || backend.queries != 0 {
					t.Fatal("missing attachment metadata caused a backend request")
				}
				notice, err := s.ClaimDelivery(t.Context())
				storetest.Must(t, err)
				if notice == nil || notice.Text != gateway.AttachmentNotice("attachment_metadata_missing") {
					t.Fatalf("missing file metadata did not produce its durable user notice: %+v", notice)
				}
			})
		}
	}
}

func TestFileSharePreservesExistingEventFilters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(map[string]any, map[string]any)
	}{
		{"bot", func(_, e map[string]any) { e["bot_id"] = "BOTHER" }},
		{"self", func(_, e map[string]any) { e["user"] = "UBOT" }},
		{"edit", func(_, e map[string]any) { e["edited"] = map[string]any{"ts": "2"} }},
		{"deleted", func(_, e map[string]any) { e["subtype"] = "message_deleted" }},
		{"changed", func(_, e map[string]any) { e["subtype"] = "message_changed" }},
		{"unknown_subtype", func(_, e map[string]any) { e["subtype"] = "future" }},
		{"app", func(c, _ map[string]any) { c["api_app_id"] = "OTHER" }},
		{"workspace", func(c, _ map[string]any) { c["team_id"] = "OTHER" }},
		{"channel", func(_, e map[string]any) { e["channel"] = "OTHER" }},
		{"external", func(c, _ map[string]any) { c["is_ext_shared_channel"] = true }},
		{"missing_security_metadata", func(c, _ map[string]any) { delete(c, "is_ext_shared_channel") }},
		{"missing_mention", func(_, e map[string]any) { e["text"] = "what is in this picture?" }},
		{"escaped_mention", func(_, e map[string]any) { e["text"] = "&lt;@UBOT&gt; what is in this picture?" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := payload(func(c, e map[string]any) {
				e["subtype"] = "file_share"
				e["files"] = []any{map[string]any{"id": "F1"}}
				tc.change(c, e)
			})
			if _, reason := normalize(data, testRoute, "UBOT"); reason == "" {
				t.Fatal("file_share bypassed an existing event filter")
			}
		})
	}
	if _, reason := normalize(dmPayload(func(_, e map[string]any) {
		e["subtype"] = "file_share"
		e["files"] = []any{map[string]any{"id": "F1"}}
	}), testRoute, "UBOT"); reason == "" {
		t.Fatal("file_share enabled a disabled DM route")
	}
}

func TestFileShareSourceAcceptsBeforeACKWithoutDownloading(t *testing.T) {
	accepted, acks, calls := false, 0, 0
	source := Source{
		session: &fakeSession{ack: func(string) error {
			if !accepted {
				t.Fatal("file_share acknowledged before intake accepted it")
			}
			acks++
			return nil
		}},
		route: dmRoute(t), botUserID: "UBOT", log: quietLog(),
		files: sdk.New("xoxb-file-canary", sdk.OptionHTTPClient(&http.Client{Transport: diagnosticsTransport034(func(*http.Request) (*http.Response, error) {
			calls++
			t.Fatal("file network operation was attempted during intake")
			return nil, nil
		})})),
	}
	data := dmPayload(func(_, e map[string]any) {
		e["subtype"], e["text"] = "file_share", "what is in this picture?"
		e["files"] = []any{map[string]any{"id": "F1", "name": "cat.jpeg"}}
	})
	err := source.handle(t.Context(), socketmode.Request{Type: "events_api", EnvelopeID: "file-envelope", Payload: data}, sinkFunc(func(_ context.Context, m gateway.Message) (gateway.AcceptResult, error) {
		if !m.HasAttachments || len(m.Files) != 1 || m.Files[0].ID != "F1" {
			t.Fatal("file_share did not reach durable intake")
		}
		accepted = true
		return gateway.AcceptResult{Accepted: true}, nil
	}))
	if err != nil || acks != 1 || calls != 0 {
		t.Fatalf("file intake or ACK failed: acks=%d calls=%d err=%v", acks, calls, err)
	}
}

func TestNativeSocketFileShareReachesSourceAndIsACKed(t *testing.T) {
	for _, surface := range []string{"dm", "channel"} {
		t.Run(surface, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			acked := make(chan string, 1)
			var accepted atomic.Bool
			makePayload, route := payload, testRoute
			if surface == "dm" {
				makePayload, route = dmPayload, dmRoute(t)
			}
			data := makePayload(func(_, e map[string]any) {
				e["subtype"] = "file_share"
				e["files"] = []any{map[string]any{"id": "F1", "name": "cat.jpeg", "mimetype": "image/jpeg", "size": 3}}
			})
			upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "https://api.slack.com" }}
			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/apps.connections.open" {
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(server.URL, "http") + "/socket"})
					return
				}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				_ = conn.WriteJSON(map[string]any{"type": "hello", "connection_info": map[string]any{"app_id": "A"}})
				_ = conn.WriteJSON(map[string]any{"type": "events_api", "envelope_id": "file-share-native", "payload": json.RawMessage(data)})
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				var ack struct {
					EnvelopeID string `json:"envelope_id"`
				}
				if conn.ReadJSON(&ack) == nil {
					acked <- ack.EnvelopeID
				}
				<-ctx.Done()
			}))
			defer server.Close()
			defer cancel()
			client := sdk.New("xoxb-native-file-test", sdk.OptionAppLevelToken("xapp-native-file-test"), sdk.OptionAPIURL(server.URL+"/"), sdk.OptionDebug(false))
			source := Source{session: sdkSession{socketmode.New(client, socketmode.OptionDebug(false))}, route: route, botUserID: "UBOT", log: quietLog()}
			done := make(chan error, 1)
			go func() {
				done <- source.Run(ctx, sinkFunc(func(_ context.Context, m gateway.Message) (gateway.AcceptResult, error) {
					if !m.HasAttachments || len(m.Files) != 1 || m.Files[0].ID != "F1" {
						t.Error("pinned SDK lost a native file_share payload")
					}
					accepted.Store(true)
					return gateway.AcceptResult{Accepted: true}, nil
				}), func() {})
			}()
			select {
			case id := <-acked:
				if id != "file-share-native" || !accepted.Load() {
					t.Fatal("native file_share ACK preceded intake")
				}
			case <-ctx.Done():
				t.Fatal("native file_share did not reach intake and wire ACK")
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
